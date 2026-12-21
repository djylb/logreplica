package logreplica

import (
	"bufio"
	"bytes"
	"context"
	"encoding/binary"
	"encoding/json"
	"errors"
	"io"
	"net"
	"slices"
	"testing"
	"testing/synctest"
	"time"

	"github.com/djylb/timeshim"
)

const initialValue = "old"

func TestReplaceRevokeAndStop(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		src := NewSource(NewLog(BytesCodec{}, LogConfig{Last: 3, Budget: 0}), nil, SourceConfig[string]{})
		start := func(check func() error) (net.Conn, <-chan error) {
			a, b := net.Pipe()
			done := make(chan error, 1)
			go func() {
				done <- src.Serve(t.Context(), "peer", Subscription{ReadWriteCloser: a, After: &Position{LSN: 3}, Check: check})
			}()
			synctest.Wait()
			return b, done
		}
		first, done1 := start(nil)
		defer func() { _ = first.Close() }()
		revoked := false
		second, done2 := start(func() error {
			if revoked {
				return ErrClosed
			}
			return nil
		})
		defer func() { _ = second.Close() }()
		if !errors.Is(<-done1, ErrDisconnected) || len(src.Status()) != 1 {
			t.Fatal("replacement")
		}
		revoked = true
		src.Recheck()
		synctest.Wait()
		if !errors.Is(<-done2, ErrClosed) || len(src.Status()) != 0 {
			t.Fatal("revocation")
		}
		src.Stop()
		third, done3 := start(nil)
		defer func() { _ = third.Close() }()
		if !errors.Is(<-done3, ErrClosed) {
			t.Fatal("closed source admitted a stream")
		}
	})
}
func TestSourceAckAndLag(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		log := NewLog(BytesCodec{}, LogConfig{Last: 0, Budget: 0})
		appendRow(t, log, 1, []byte("x"))
		changes := make(chan bool, 2)
		src := NewSource(log, nil, SourceConfig[string]{Heartbeat: time.Second, MaxLag: func() time.Duration { return time.Millisecond }, OnLag: func(_ string, _ time.Duration, b bool) { changes <- b }})
		a, b := net.Pipe()
		defer func() { _ = b.Close() }()
		done := make(chan error, 1)
		go func() {
			done <- src.Serve(t.Context(), "p", Subscription{ReadWriteCloser: a, After: &Position{LSN: 0}})
		}()
		r := bufio.NewReader(b)
		k, _, err := readFrame(r)
		if err != nil || k != recordFrame {
			t.Fatal(k, err)
		}
		k, _, err = readFrame(r)
		if err != nil || k != heartbeat || !<-changes {
			t.Fatal(k, err)
		}
		if st := src.Status()[0]; st.Acked != 0 || st.Lag < time.Second {
			t.Fatal(st)
		}
		if err := writeFrame(b, ackFrame, []byte{1}); err != nil {
			t.Fatal(err)
		}
		if <-changes || src.Status()[0].Acked != 1 {
			t.Fatal("ack")
		}
		if err := writeFrame(b, ackFrame, []byte{2}); err != nil {
			t.Fatal(err)
		}
		if !errors.Is(<-done, ErrOrder) {
			t.Fatal("future ACK")
		}
	})
}
func TestSnapshotAckAndStall(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		src := NewSource(NewLog(BytesCodec{}, LogConfig{Last: 4, Epoch: 1}), func(_ context.Context, w io.Writer) (Position, error) {
			_, err := io.WriteString(w, "image")
			return Position{4, 1}, err
		}, SourceConfig[int]{WriteTimeout: time.Second})
		a, b := net.Pipe()
		reset := make(chan struct{})
		defer func() { _ = b.Close() }()
		done := make(chan error, 1)
		go func() {
			done <- src.Serve(t.Context(), 1, Subscription{ReadWriteCloser: a, OnWriteStalled: func() { close(reset) }})
		}()
		r := bufio.NewReader(b)
		for _, want := range []byte{snapHead, snapData, snapEnd} {
			k, _, err := readFrame(r)
			if err != nil || k != want {
				t.Fatal(k, err)
			}
		}
		if st := src.Status()[0]; st.Acked != 0 {
			t.Fatal(st)
		}
		if err := writeFrame(b, ackFrame, []byte{4}); err != nil {
			t.Fatal(err)
		}
		synctest.Wait()
		if src.Status()[0].Acked != 4 {
			t.Fatal("snapshot ACK")
		}
		// Leave the next heartbeat unread. Its write deadline must end Serve.
		if err := <-done; !errors.Is(err, context.DeadlineExceeded) {
			t.Fatal(err)
		}
		<-reset
	})
}
func TestHandoverBarrier(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		log := NewLog(BytesCodec{}, LogConfig{Last: 0, Budget: 0})
		src := NewSource(log, nil, SourceConfig[int]{})
		a, b := net.Pipe()
		defer func() { _ = b.Close() }()
		done := make(chan error, 1)
		go func() { done <- src.Serve(t.Context(), 7, Subscription{ReadWriteCloser: a, After: &Position{LSN: 0}}) }()
		synctest.Wait()
		h := Handover{LSN: 1, Epoch: 2, Timeout: time.Second, Token: Token{42}}
		type outcome struct {
			Result
			err error
		}
		result := make(chan outcome, 1)
		go func() { r, err := src.Handover(t.Context(), 7, h); result <- outcome{r, err} }()
		synctest.Wait()
		if _, err := src.AbortHandover(t.Context(), 7, h.Token); !errors.Is(err, ErrBusy) {
			t.Fatal(err)
		}
		// A result before the barrier (even with the requested token) is ignored.
		answer := Result{Token: h.Token, NewEpoch: 3} // the host may require a higher epoch
		if err := writeFrame(b, resultFrame, answer.Append(nil)); err != nil {
			t.Fatal(err)
		}
		synctest.Wait()
		select {
		case <-result:
			t.Fatal("early result")
		default:
		}
		appendRow(t, log, 1, nil)
		r := bufio.NewReader(b)
		for _, want := range []byte{recordFrame, handoverFrame} {
			k, _, err := readFrame(r)
			if k != want || err != nil {
				t.Fatal(k, err)
			}
		}
		if err := writeFrame(b, resultFrame, answer.Append(nil)); err != nil {
			t.Fatal(err)
		}
		_ = b.Close()
		got := <-result
		if got.err != nil || got.Result != answer {
			t.Fatal(got)
		}
		if err := <-done; err == nil {
			t.Fatal("expected stream closure")
		}
		if _, err := src.AbortHandover(t.Context(), 7, h.Token); !errors.Is(err, ErrDisconnected) {
			t.Fatal(err)
		}
	})
}

type retryTestRand struct {
	draws int
}

func (r *retryTestRand) Int64N(n int64) int64 {
	r.draws++
	switch r.draws {
	case 1:
		return n - 1
	case 2:
		return 0
	default:
		return n / 2
	}
}

func TestFollowerRetry(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		f := NewFollower(new(testSink), BytesCodec{}, FollowerConfig{RetryMin: time.Second, RetryMax: 2 * time.Second, SchemaRetry: time.Minute, Rand: &retryTestRand{}})
		ctx, cancel := context.WithCancel(t.Context())
		defer cancel()
		tries := make(chan time.Time, 5)
		done := make(chan error, 1)
		go func() {
			i := 0
			_, err := f.Run(ctx, func(context.Context, *Position) (io.ReadWriteCloser, error) {
				tries <- time.Now()
				i++
				switch i {
				case 4:
					return &script{Reader: bytes.NewReader(nil), Writer: io.Discard}, nil
				case 5, 6:
					return nil, ErrSchema
				}
				return nil, io.EOF
			})
			done <- err
		}()
		last := <-tries
		for _, wait := range []time.Duration{1200 * time.Millisecond, 1600 * time.Millisecond, 2 * time.Second, time.Second} {
			at := <-tries
			if d := at.Sub(last); d != wait {
				t.Fatal(d, wait)
			}
			last = at
		}
		synctest.Wait()
		if f.Status().State != StatePausedSchema {
			t.Fatal(f.Status())
		}
		if _, err := f.Run(ctx, nil); !errors.Is(err, ErrBusy) {
			t.Fatal(err)
		}
		at := <-tries
		if d := at.Sub(last); d != time.Minute {
			t.Fatalf("schema retry after %s", d)
		}
		last = at
		synctest.Wait()
		f.Kick()
		if at := <-tries; at != last {
			t.Fatal("kick delayed")
		}
		cancel()
		if !errors.Is(<-done, context.Canceled) || f.Status().State != StateStopped {
			t.Fatal(f.Status())
		}
	})
}
func TestLostPromotionResult(t *testing.T) {
	token := Token{3}
	h := Handover{LSN: 0, Epoch: 7, Timeout: time.Second, Token: token}
	calls := 0
	f := NewFollower(new(testSink), BytesCodec{}, FollowerConfig{Promote: func(context.Context, Handover) (uint64, error) { calls++; return 7, nil }})
	data := frame(t, handoverFrame, h.Append(nil))
	open := func(context.Context, *Position) (io.ReadWriteCloser, error) {
		return &script{Reader: bytes.NewReader(data), Writer: errorWriter{}}, nil
	}
	for range 2 {
		epoch, err := f.Run(t.Context(), open)
		if epoch != 7 || err != nil || calls != 1 {
			t.Fatal(epoch, err, calls)
		}
	}
}

type errorWriter struct{}

func (errorWriter) Write(_ []byte) (int, error) { return 0, io.ErrClosedPipe }
func TestAbortAcrossReconnect(t *testing.T) {
	token := Token{5}
	h := Handover{LSN: 0, Epoch: 7, Timeout: time.Second, Token: token}
	f := NewFollower(new(testSink), BytesCodec{}, FollowerConfig{Promote: func(context.Context, Handover) (uint64, error) { t.Fatal("void token promoted"); return 0, nil }})
	for _, tc := range []struct {
		b    []byte
		code Outcome
		k    byte
	}{{token[:], 4, abortFrame}, {h.Append(nil), 1, handoverFrame}} {
		reply, err := input(t, f, frame(t, tc.k, tc.b))
		replyKind := resultFrame
		if tc.k == abortFrame {
			replyKind = abortResultFrame
		}
		if !errors.Is(err, io.EOF) || !bytes.Equal(reply, frame(t, replyKind, Result{Token: token, Outcome: tc.code}.Append(nil))) {
			t.Fatal(reply, err)
		}
	}
}
func TestOversizedRowUsesSnapshot(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		log := NewLog(BytesCodec{}, LogConfig{Last: 1, Budget: 0})
		appendRow(t, log, 2, []byte("large"))
		src := NewSource(log, func(_ context.Context, w io.Writer) (Position, error) {
			p := Position{2, 0}
			return p, json.NewEncoder(w).Encode(state{p, "large"})
		}, SourceConfig[string]{MaxRecordBytes: 1})
		s := &testSink{state: state{Position{1, 0}, initialValue}}
		a, b := net.Pipe()
		done := make(chan error, 1)
		go func() {
			done <- src.Serve(t.Context(), "p", Subscription{ReadWriteCloser: a, After: &Position{LSN: 1}})
		}()
		f := NewFollower(s, BytesCodec{}, FollowerConfig{})
		fDone := make(chan error, 1)
		go func() {
			_, err := f.once(t.Context(), func(context.Context, *Position) (io.ReadWriteCloser, error) { return b, nil })
			fDone <- err
		}()
		synctest.Wait()
		if s.LSN != 2 || s.Value != "large" || src.Status()[0].Acked != 2 {
			t.Fatal(s.state, src.Status())
		}
		src.Stop()
		if err := <-done; err == nil {
			t.Fatal("expected stream closure")
		}
		if err := <-fDone; err == nil {
			t.Fatal("expected disconnect")
		}
	})
}

func TestAckCoalescing(t *testing.T) {
	clk := timeshim.NewFake(time.Unix(1, 0))
	var w bytes.Buffer
	a := &acknowledgements{clock: clk, interval: time.Second, writer: &w, interrupt: func() { t.Error("write failed") }}
	for n := uint64(1); n <= 3; n++ {
		if err := a.update(n, false); err != nil {
			t.Fatal(err)
		}
	}
	if !bytes.Equal(w.Bytes(), frame(t, ackFrame, []byte{1})) {
		t.Fatal(w.Bytes())
	}
	// Advance virtual time through precisely one delayed ACK.
	clk.Advance(time.Second)
	if !bytes.Equal(w.Bytes(), append(frame(t, ackFrame, []byte{1}), frame(t, ackFrame, []byte{3})...)) {
		t.Fatal(w.Bytes())
	}
	if err := a.update(4, false); err != nil {
		t.Fatal(err)
	}
	a.close()
	clk.Advance(time.Second)
	if bytes.HasSuffix(w.Bytes(), frame(t, ackFrame, []byte{4})) {
		t.Fatal("ACK after close")
	}
}

func TestRetryUnrepresentableRecordWithSnapshot(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		var record bytes.Buffer
		if err := writeRecord(&record, Record[[]byte]{LSN: 4, Rows: [][]byte{[]byte("too big")}}, BytesCodec{}); err != nil {
			t.Fatal(err)
		}
		f := NewFollower(&testSink{state: state{Position{3, 1}, initialValue}}, BytesCodec{}, FollowerConfig{MaxRecordBytes: 1})
		ctx, cancel := context.WithCancel(t.Context())
		defer cancel()
		var from []uint64
		_, err := f.Run(ctx, func(_ context.Context, after *Position) (io.ReadWriteCloser, error) {
			var n uint64
			if after != nil {
				n = after.LSN + 1
			}
			from = append(from, n)
			if len(from) == 2 {
				cancel()
				return nil, context.Canceled
			}
			return &script{Reader: &record, Writer: io.Discard}, nil
		})
		if !errors.Is(err, context.Canceled) || !slices.Equal(from, []uint64{4, 0}) {
			t.Fatal(from, err)
		}
	})
}

func TestPinLossAbortsStreamingImport(t *testing.T) {
	log := NewLog(BytesCodec{}, LogConfig{Last: 1, Budget: 33})
	src := NewSource(log, func(_ context.Context, w io.Writer) (Position, error) {
		if _, err := w.Write(make([]byte, 2*snapChunk)); err != nil {
			return Position{}, err
		}
		for n := uint64(2); n <= 4; n++ {
			if err := log.Append(Record[[]byte]{LSN: n, Rows: [][]byte{nil}}); err != nil {
				return Position{}, err
			}
		}
		return Position{1, 1}, nil
	}, SourceConfig[int]{})
	a, b := net.Pipe()
	ctx, cancel := context.WithTimeout(t.Context(), 5*time.Second)
	defer cancel()
	done := make(chan error, 1)
	go func() { done <- src.Serve(ctx, 1, Subscription{ReadWriteCloser: a}) }()
	sink := &testSink{state: state{Position{1, 1}, initialValue}}
	f := NewFollower(sink, BytesCodec{}, FollowerConfig{})
	f.snapshotNeeded = true
	_, err := f.once(ctx, func(context.Context, *Position) (io.ReadWriteCloser, error) { return b, nil })
	if !errors.Is(err, io.ErrUnexpectedEOF) || !errors.Is(<-done, ErrHistory) || sink.Value != initialValue {
		t.Fatal(sink.state, err)
	}
}

func TestBadFrameLengthDoesNotWaitForBody(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		a, b := net.Pipe()
		defer func() { _ = a.Close(); _ = b.Close() }()
		done := make(chan error, 1)
		go func() { _, _, err := readFrame(bufio.NewReader(a)); done <- err }()
		if _, err := b.Write(bytes.Repeat([]byte{0x80}, binary.MaxVarintLen64)); err != nil {
			t.Fatal(err)
		}
		if err := <-done; !errors.Is(err, ErrMalformed) {
			t.Fatal(err)
		}
	})
}

func TestDurableTokenClaim(t *testing.T) {
	var claimed bool
	cfg := FollowerConfig{ClaimToken: func(context.Context, Token) (bool, error) { fresh := !claimed; claimed = true; return fresh, nil }, Promote: func(context.Context, Handover) (uint64, error) { t.Fatal("reused token"); return 0, nil }}
	h := Handover{Epoch: 2, Timeout: time.Second, Token: Token{5}}
	one := NewFollower(new(testSink), BytesCodec{}, cfg)
	reply, err := input(t, one, frame(t, abortFrame, h.Token[:]))
	if !errors.Is(err, io.EOF) || len(reply) == 0 {
		t.Fatal(err)
	}
	// A newly constructed follower uses the same durable claim.
	two := NewFollower(new(testSink), BytesCodec{}, cfg)
	reply, err = input(t, two, frame(t, handoverFrame, h.Append(nil)))
	if !errors.Is(err, io.EOF) || !bytes.Equal(reply, frame(t, resultFrame, Result{Token: h.Token, Outcome: OutcomeRejected}.Append(nil))) {
		t.Fatal(reply, err)
	}
	cfg.ClaimToken = func(context.Context, Token) (bool, error) { return false, io.ErrClosedPipe }
	three := NewFollower(new(testSink), BytesCodec{}, cfg)
	reply, err = input(t, three, frame(t, abortFrame, h.Token[:]))
	if !errors.Is(err, io.ErrClosedPipe) || len(reply) != 0 {
		t.Fatal("undurable cancellation acknowledged", reply, err)
	}
}

func TestFollowerDurableDecision(t *testing.T) {
	h := Handover{Token: Token{42}, LSN: 1, Epoch: 7, Timeout: time.Second}
	clk := timeshim.NewFake(time.Unix(1, 0))
	for _, tc := range []struct {
		name     string
		requests []byte
		want     Result
	}{
		{"committed", []byte{handoverFrame, handoverFrame, abortFrame}, Result{Token: h.Token, Outcome: OutcomeCommitted, NewEpoch: 8}},
		{"cancelled", []byte{abortFrame, abortFrame, handoverFrame}, Result{Token: h.Token, Outcome: OutcomeCancelled}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			sink := new(testSink)
			var stored *Result // The caller's decision survives follower reconstruction.
			for i, kind := range tc.requests {
				// Replay the same request after the sink has moved past the barrier.
				wantPos := Position{LSN: 2, Epoch: 4}
				if i == 0 {
					wantPos = Position{LSN: h.LSN, Epoch: 3}
				}
				req := HandoverRequest{Handover: h}
				body := h.Append(nil)
				if kind == abortFrame {
					req = HandoverRequest{Abort: true, Token: h.Token}
					body = h.Token[:]
				}
				calls := 0
				f := NewFollower(sink, BytesCodec{}, FollowerConfig{
					Clock:          clk,
					ClaimToken:     unexpectedClaim(t),
					Promote:        unexpectedPromote(t),
					DecideHandover: storedDecision(t, clk, sink, req, wantPos, &stored, &calls),
				})
				data, wantReply := durableDecisionInput(t, sink, wantPos, kind, body, tc.want)
				wantErr := io.EOF
				if tc.want.Outcome == OutcomeCommitted {
					wantErr = nil
				}
				reply, err := input(t, f, data)
				if calls != 1 || !errors.Is(err, wantErr) || !bytes.Equal(reply, wantReply) || f.promoted != tc.want.NewEpoch {
					t.Fatalf("request %d: calls %d, reply %x, epoch %d, err %v", i, calls, reply, f.promoted, err)
				}
			}
		})
	}
}

func unexpectedClaim(t *testing.T) func(context.Context, Token) (bool, error) {
	t.Helper()
	return func(context.Context, Token) (bool, error) {
		t.Fatal("unexpected claim")
		return false, nil
	}
}

func unexpectedPromote(t *testing.T) func(context.Context, Handover) (uint64, error) {
	t.Helper()
	return func(context.Context, Handover) (uint64, error) {
		t.Fatal("unexpected promotion callback")
		return 0, nil
	}
}

// storedDecision checks each decision request and answers with the first
// decision it recorded in *stored, as a durable store would.
func storedDecision(t *testing.T, clk *timeshim.Fake, sink *testSink, req HandoverRequest, wantPos Position, stored **Result, calls *int) func(context.Context, HandoverRequest, Position) (Result, error) {
	t.Helper()
	return func(ctx context.Context, got HandoverRequest, pos Position) (Result, error) {
		*calls++
		if got != req || pos != wantPos || pos != sink.Position() {
			t.Fatalf("request %v, position %v, sink %v", got, pos, sink.Position())
		}
		if got.Abort {
			if ctx != t.Context() {
				t.Fatal("abort lost the run context")
			}
		} else if deadline, ok := ctx.Deadline(); !ok || !deadline.Equal(clk.Now().Add(req.Timeout)) {
			t.Fatalf("handover deadline %v", deadline)
		}
		if *stored == nil {
			*stored = &Result{Token: got.Token, Outcome: OutcomeCancelled}
			if !got.Abort {
				(*stored).Outcome, (*stored).NewEpoch = OutcomeCommitted, got.Epoch+1
			}
		}
		return **stored, nil
	}
}

// durableDecisionInput is the stream that moves the sink to wantPos and
// then sends one decision request, with the reply it must produce.
func durableDecisionInput(t *testing.T, sink *testSink, wantPos Position, kind byte, body []byte, want Result) ([]byte, []byte) {
	t.Helper()
	var data bytes.Buffer
	var wantReply []byte
	if sink.Position() != wantPos {
		if err := writeRecord(&data, Record[[]byte]{LSN: wantPos.LSN, Epoch: wantPos.Epoch}, BytesCodec{}); err != nil {
			t.Fatal(err)
		}
		wantReply = frame(t, ackFrame, numbers(nil, wantPos.LSN))
	}
	data.Write(frame(t, kind, body))
	replyKind := resultFrame
	if kind == abortFrame {
		replyKind = abortResultFrame
	}
	return data.Bytes(), append(wantReply, frame(t, replyKind, want.Append(nil))...)
}

var errDecisionUnavailable = errors.New("decision unavailable")

func TestFollowerDecisionError(t *testing.T) {
	h := Handover{Token: Token{7}, Timeout: time.Second}
	for _, tc := range []struct {
		name   string
		result Result
		err    error
		want   error
	}{
		{"storage", Result{Token: h.Token, Outcome: OutcomeCancelled}, errDecisionUnavailable, errDecisionUnavailable},
		{"wrong token", Result{Token: Token{8}, Outcome: OutcomeCommitted, NewEpoch: 1}, nil, ErrInvalid},
		{"unknown outcome", Result{Token: h.Token, Outcome: 99}, nil, ErrInvalid},
		{"missing epoch", Result{Token: h.Token, Outcome: OutcomeCommitted}, nil, ErrInvalid},
		{"unexpected epoch", Result{Token: h.Token, Outcome: OutcomeCancelled, NewEpoch: 1}, nil, ErrInvalid},
	} {
		t.Run(tc.name, func(t *testing.T) {
			f := NewFollower(new(testSink), BytesCodec{}, FollowerConfig{
				DecideHandover: func(context.Context, HandoverRequest, Position) (Result, error) {
					return tc.result, tc.err
				},
			})
			for _, data := range [][]byte{frame(t, handoverFrame, h.Append(nil)), frame(t, abortFrame, h.Token[:])} {
				reply, err := input(t, f, data)
				if !errors.Is(err, tc.want) || len(reply) != 0 || f.promoted != 0 {
					t.Fatal(reply, err, f.promoted)
				}
			}
		})
	}
}
