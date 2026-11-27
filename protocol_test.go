package logreplica

import (
	"bufio"
	"bytes"
	"context"
	"crypto/sha256"
	"encoding/binary"
	"encoding/json"
	"errors"
	"io"
	"slices"
	"testing"
	"time"
)

type state struct {
	Position `json:"position"`
	Value    string `json:"value"`
}
type testSink struct {
	state
	save func(state) error
}

func (s *testSink) Position() Position { return s.state.Position }
func (s *testSink) commit(next state) error {
	if s.save != nil {
		if err := s.save(next); err != nil {
			return err
		}
	}
	s.state = next
	return nil
}
func (s *testSink) Restore(_ context.Context, r io.Reader, verify func(Position) error) error {
	b, err := io.ReadAll(r)
	if err != nil {
		return err
	}
	var next state
	if err = json.Unmarshal(b, &next); err != nil {
		return err
	}
	if err = verify(next.Position); err != nil {
		return err
	}
	return s.commit(next)
}
func (s *testSink) Apply(_ context.Context, recs []Record[[]byte]) error {
	next := s.state
	for _, rec := range recs {
		if rec.LSN != next.LSN+1 {
			return ErrOrder
		}
		next.Position = Position{rec.LSN, rec.Epoch}
		for _, row := range rec.Rows {
			next.Value += string(row)
		}
	}
	return s.commit(next)
}

type script struct {
	io.Reader
	io.Writer
	closed bool
}

func (s *script) Close() error { s.closed = true; return nil }
func input(t *testing.T, f *Follower[[]byte], data []byte) ([]byte, error) {
	t.Helper()
	var replies bytes.Buffer
	st := &script{Reader: bytes.NewReader(data), Writer: &replies}
	_, err := f.once(t.Context(), func(context.Context, uint64) (io.ReadWriteCloser, error) { return st, nil }, false)
	if !st.closed {
		t.Fatal("stream leaked")
	}
	return replies.Bytes(), err
}
func frame(t *testing.T, k byte, b []byte) []byte {
	t.Helper()
	var w bytes.Buffer
	if err := writeFrame(&w, k, b); err != nil {
		t.Fatal(err)
	}
	return w.Bytes()
}
func TestSnapshotVerification(t *testing.T) {
	img := state{Position{12, 2}, "replacement"}
	data, err := json.Marshal(img)
	if err != nil {
		t.Fatal(err)
	}
	sum := sha256.Sum256(data)
	start := append(frame(t, snapHead, []byte{0}), frame(t, snapData, data)...)
	for _, tc := range []struct {
		name  string
		end   []byte
		valid bool
	}{
		{"verified", frame(t, snapEnd, numbers(sum[:], 12, 2, uint64(len(data)))), true},
		{"interrupted", nil, false}, {"size", frame(t, snapEnd, numbers(sum[:], 12, 2, 0)), false}, {"digest", frame(t, snapEnd, numbers(make([]byte, 32), 12, 2, uint64(len(data)))), false}, {"cursor", frame(t, snapEnd, numbers(sum[:], 11, 2, uint64(len(data)))), false}, {"epoch", frame(t, snapEnd, numbers(sum[:], 12, 1, uint64(len(data)))), false}, {"interleaved", frame(t, heartbeat, []byte{0, 0}), false},
	} {
		t.Run(tc.name, func(t *testing.T) {
			old := state{Position{3, 1}, "original"}
			s := &testSink{state: old}
			f := NewFollower(s, BytesCodec{}, FollowerConfig{})
			reply, err := input(t, f, slices.Concat(start, tc.end))
			if tc.valid {
				if s.state != img || !errors.Is(err, io.EOF) || !bytes.Equal(reply, frame(t, ackFrame, []byte{12})) {
					t.Fatal(s.state, err, reply)
				}
			} else if s.state != old || len(reply) != 0 || err == nil {
				t.Fatal(s.state, err, reply)
			}
		})
	}
}
func TestPartialRecords(t *testing.T) {
	row := bytes.Repeat([]byte{42}, frameMax/2)
	rec := Record[[]byte]{LSN: 1, Epoch: 2, Rows: [][]byte{row, row}}
	var full bytes.Buffer
	if err := writeRecord(&full, rec, BytesCodec{}, 2*frameMax); err != nil {
		t.Fatal(err)
	}
	rd := bufio.NewReader(bytes.NewReader(full.Bytes()))
	_, part, err := readFrame(rd)
	if err != nil {
		t.Fatal(err)
	}
	_, last, err := readFrame(rd)
	if err != nil {
		t.Fatal(err)
	}
	changed := bytes.Clone(last)
	changed[1]++
	for _, tc := range []struct {
		name  string
		data  []byte
		limit int64
		valid bool
	}{
		{"complete", full.Bytes(), 0, true}, {"cut", frame(t, recordFrame, part), 0, false}, {"metadata", slices.Concat(frame(t, recordFrame, part), frame(t, recordFrame, changed)), 0, false}, {"budget", full.Bytes(), int64(len(row)) + 6, false}, {"interleaved", slices.Concat(frame(t, recordFrame, part), frame(t, heartbeat, []byte{1, 0})), 0, false},
	} {
		t.Run(tc.name, func(t *testing.T) {
			s := new(testSink)
			f := NewFollower(s, BytesCodec{}, FollowerConfig{MaxRecordBytes: tc.limit})
			reply, err := input(t, f, tc.data)
			if tc.valid {
				if s.LSN != 1 || len(s.Value) != 2*len(row) || len(reply) == 0 {
					t.Fatal(s.LSN, len(reply), err)
				}
			} else if s.LSN != 0 || len(reply) != 0 || err == nil {
				t.Fatal(s.LSN, reply, err)
			}
		})
	}
}
func TestFrameBounds(t *testing.T) {
	for _, v := range [][]byte{{0}, binary.AppendUvarint(nil, frameMax+1), bytes.Repeat([]byte{0x80}, 11), {3, 1}} {
		if _, _, err := readFrame(bufio.NewReader(bytes.NewReader(v))); err == nil {
			t.Fatal(v)
		}
	}
	for _, b := range [][]byte{{1}, {0, 0, 0, 0, 0, 0}, {1, 0, 0, 0, 2, 0}, {1, 0, 0, 0, 1, 0}, {1, 0, 0, 0, 0, 0, 1}, {1, 0, 0, 0, 0, 3}} {
		var rec Record[[]byte]
		var size int64
		if _, err := decodePart(b, 0, BytesCodec{}, &rec, &size, 100); err == nil {
			t.Fatal(b)
		}
	}
	var w bytes.Buffer
	if err := writeFrame(&w, 1, make([]byte, frameMax)); !errors.Is(err, ErrTooLarge) || w.Len() != 0 {
		t.Fatal(err)
	}
}
func TestFailedTransactionHasNoAck(t *testing.T) {
	s := &testSink{save: func(state) error { return io.ErrClosedPipe }}
	var w bytes.Buffer
	if err := writeRecord(&w, Record[[]byte]{LSN: 1}, BytesCodec{}, 128); err != nil {
		t.Fatal(err)
	}
	reply, err := input(t, NewFollower(s, BytesCodec{}, FollowerConfig{}), w.Bytes())
	if !errors.Is(err, io.ErrClosedPipe) || len(reply) != 0 || s.LSN != 0 {
		t.Fatal(err, reply, s.LSN)
	}
}
func TestLagMarks(t *testing.T) {
	s := new(subscription)
	start := time.Unix(1000, 0)
	for i := 1; i <= 100000; i++ {
		s.sent.sent(uint64(i), start.Add(time.Duration(i)*time.Millisecond))
	}
	if len(s.sent.marks) > 101 {
		t.Fatal(len(s.sent.marks))
	}
	s.sent.acked(50000)
	if lag := s.lag(start.Add(100 * time.Second)); lag < 49*time.Second || lag > 51*time.Second {
		t.Fatal(lag)
	}
	s.sent.acked(100000)
	if s.lag(start) != 0 {
		t.Fatal("caught up")
	}
}

func TestImageProgress(t *testing.T) {
	data := bytes.Repeat([]byte{42}, 2*snapChunk+3)
	var w bytes.Buffer
	output := &imageWriter{w: &w, h: sha256.New()}
	if _, err := output.Write(data); err != nil {
		t.Fatal(err)
	}
	if len(output.buf) != 3 || w.Len() == 0 {
		t.Fatal("snapshot retained an entire image")
	}
	if err := output.flush(); err != nil {
		t.Fatal(err)
	}
	if err := writeFrame(&w, snapEnd, numbers(output.h.Sum(nil), 2, 1, output.n)); err != nil {
		t.Fatal(err)
	}
	frames := 0
	input := imageReader{r: bufio.NewReader(&w), h: sha256.New(), seen: func() { frames++ }}
	got, err := io.ReadAll(&input)
	if err != nil || frames != 4 || !bytes.Equal(data, got) {
		t.Fatal(frames, err)
	}
	if err := input.verify(Position{2, 1}); err != nil {
		t.Fatal(err)
	}
}
