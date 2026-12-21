package logreplica

import (
	"bufio"
	"bytes"
	"context"
	"encoding/binary"
	"encoding/json"
	"errors"
	"io"
	"os"
	"os/exec"
	"runtime"
	"testing"
	"time"
)

type pipes struct {
	io.ReadCloser
	io.WriteCloser
}

func (p pipes) Close() error { return errors.Join(p.WriteCloser.Close(), p.ReadCloser.Close()) }

// A fresh process opens the same durable state for each connection. The first
// run sees a snapshot and a concurrent commit. The second sees only new commits.
const childEnv = "LOGREPLICA_TEST_REPLICA_FILE"

func TestRestartFromDurableCursor(t *testing.T) {
	if path := os.Getenv(childEnv); path != "" {
		runReplica(t, path)
		return
	}
	switch runtime.GOOS {
	case "js", "wasip1", "ios", "android":
		t.Skip("process execution unavailable")
	}
	ctx, cancel := context.WithTimeout(t.Context(), 20*time.Second)
	defer cancel()
	dir := t.TempDir()
	root, err := os.OpenRoot(dir)
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = root.Close() }()
	log := NewLog(BytesCodec{}, LogConfig{Last: 3, Epoch: 1})
	snapshots := 0
	src := NewSource(log, func(_ context.Context, w io.Writer) (Position, error) {
		snapshots++
		snap := state{Position{3, 1}, "initial"}
		if err := log.Append(Record[[]byte]{LSN: 4, Epoch: 1, Rows: [][]byte{[]byte("-four")}}); err != nil {
			return Position{}, err
		}
		return snap.Position, json.NewEncoder(w).Encode(snap)
	}, SourceConfig[string]{})
	for _, step := range []struct {
		from, last uint64
		value      string
	}{{0, 4, "initial-four"}, {5, 5, "initial-four-five"}} {
		if step.from != 0 {
			if err := log.Append(Record[[]byte]{LSN: 5, Epoch: 1, Rows: [][]byte{[]byte("-five")}}); err != nil {
				t.Fatal(err)
			}
		}
		runConnection(ctx, t, src, dir, step.from, step.last)
		b, err := root.ReadFile("replica.json")
		if err != nil {
			t.Fatal(err)
		}
		var replica state
		if err = json.Unmarshal(b, &replica); err != nil || replica.LSN != step.last || replica.Value != step.value {
			t.Fatal(replica, err)
		}
	}
	if snapshots != 1 {
		t.Fatal("snapshot count", snapshots)
	}
}
func runReplica(t *testing.T, dir string) {
	t.Helper()
	root, err := os.OpenRoot(dir)
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = root.Close() }()
	s := new(testSink)
	if b, readErr := root.ReadFile("replica.json"); readErr == nil {
		if decodeErr := json.Unmarshal(b, &s.state); decodeErr != nil {
			t.Fatal(decodeErr)
		}
	} else if !errors.Is(readErr, os.ErrNotExist) {
		t.Fatal(readErr)
	}
	s.save = func(next state) error {
		b, marshalErr := json.Marshal(next)
		if marshalErr != nil {
			return marshalErr
		}
		if writeErr := root.WriteFile("next.json", b, 0600); writeErr != nil {
			return writeErr
		}
		return root.Rename("next.json", "replica.json")
	}
	ctx, cancel := context.WithCancel(t.Context())
	defer cancel()
	f := NewFollower(s, BytesCodec{}, FollowerConfig{OnStatus: func(_ Status, err error) {
		if err != nil {
			cancel()
		}
	}})
	epoch, err := f.Run(ctx, func(_ context.Context, after *Position) (io.ReadWriteCloser, error) {
		var req [3]uint64
		if after != nil {
			req = [3]uint64{1, after.LSN, after.Epoch}
		}
		if writeErr := binary.Write(os.Stdout, binary.BigEndian, req); writeErr != nil {
			return nil, writeErr
		}
		return pipes{io.NopCloser(bufio.NewReader(os.Stdin)), os.Stdout}, nil
	})
	if !errors.Is(err, context.Canceled) || epoch != 0 {
		t.Fatal(epoch, err)
	}
}

func runConnection(ctx context.Context, t *testing.T, src *Source[string, []byte], dir string, wantFrom, barrier uint64) {
	t.Helper()
	program, err := os.Executable()
	if err != nil {
		t.Fatal(err)
	}
	cmd := exec.CommandContext(ctx, program, "-test.run=^TestRestartFromDurableCursor$", "-test.timeout=10s")
	cmd.Env = append(os.Environ(), childEnv+"="+dir)
	in, err := cmd.StdinPipe()
	if err != nil {
		t.Fatal(err)
	}
	out, err := cmd.StdoutPipe()
	if err != nil {
		t.Fatal(err)
	}
	var stderr bytes.Buffer
	cmd.Stderr = &stderr
	if err = cmd.Start(); err != nil {
		t.Fatal(err)
	}
	// Wait is called on every path. CommandContext bounds the child if the
	// transport handshake or the parent test fails.
	defer func() {
		_ = in.Close()
		_ = out.Close()
		if waitErr := cmd.Wait(); waitErr != nil {
			t.Errorf("replica: %v, %s", waitErr, &stderr)
		}
	}()
	after := readResume(t, out, wantFrom)
	ready := make(chan struct{})
	served := make(chan error, 1)
	go func() {
		served <- src.Serve(ctx, "replica", Subscription{ReadWriteCloser: pipes{out, in}, After: after, Ready: func() error { close(ready); return nil }})
	}()
	select {
	case <-ready:
	case <-ctx.Done():
		t.Fatal(ctx.Err())
	}
	result, err := src.Handover(ctx, "replica", Handover{LSN: barrier, Epoch: 2, Timeout: time.Second, Token: Token{byte(barrier & 0xff)}})
	if err != nil || result.Outcome != OutcomeRejected {
		t.Errorf("result %+v: %v", result, err)
	}
	// The refusal confirms the barrier without promoting the replica.
	_ = in.Close()
	if serveErr := <-served; !errors.Is(serveErr, io.EOF) {
		t.Error(serveErr)
	}
}

func readResume(t *testing.T, out io.Reader, wantFrom uint64) *Position {
	t.Helper()
	var resume, want [3]uint64
	var after *Position
	if wantFrom > 0 {
		want = [3]uint64{1, wantFrom - 1, 1}
	}
	if readErr := binary.Read(out, binary.BigEndian, &resume); readErr != nil || resume != want {
		t.Fatalf("resume %v, want %v: %v", resume, want, readErr)
	}
	if resume[0] != 0 {
		after = &Position{LSN: resume[1], Epoch: resume[2]}
	}
	return after
}
