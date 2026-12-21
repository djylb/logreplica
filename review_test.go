package logreplica

import (
	"bufio"
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"io"
	"maps"
	"net"
	"slices"
	"testing"
	"testing/synctest"
	"time"
)

func TestLateHandoverReplyDuringAbort(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		log := NewLog(BytesCodec{}, LogConfig{})
		src := NewSource(log, nil, SourceConfig[int]{})
		a, b := net.Pipe()
		defer func() { _ = b.Close() }()
		defer src.Stop()
		go func() { _ = src.Serve(t.Context(), 1, Subscription{ReadWriteCloser: a, After: &Position{LSN: 0}}) }()
		synctest.Wait()
		h := Handover{Token: Token{4}, Timeout: time.Second}
		ctx, cancel := context.WithCancel(t.Context())
		defer cancel()
		done := make(chan error, 1)
		go func() { _, err := src.Handover(ctx, 1, h); done <- err }()
		rd := bufio.NewReader(b)
		if kind, _, err := readFrame(rd); err != nil || kind != handoverFrame {
			t.Fatal(kind, err)
		}
		cancel()
		if err := <-done; !errors.Is(err, context.Canceled) {
			t.Fatal(err)
		}
		go func() {
			res, err := src.AbortHandover(t.Context(), 1, h.Token)
			if err == nil {
				err = res.Outcome.Err()
			}
			done <- err
		}()
		if kind, _, err := readFrame(rd); err != nil || kind != abortFrame {
			t.Fatal(kind, err)
		}
		// The first decision was delayed until the second command was on the wire.
		f := NewFollower(new(testSink), BytesCodec{}, FollowerConfig{})
		reply, err := input(t, f, slices.Concat(frame(t, handoverFrame, h.Append(nil)), frame(t, abortFrame, h.Token[:])))
		if !errors.Is(err, io.EOF) {
			t.Fatal(err)
		}
		if _, err = b.Write(reply); err != nil {
			t.Fatal(err)
		}
		if err = <-done; !errors.Is(err, ErrCancelled) {
			t.Fatal(err)
		}
	})
}

func TestSnapshotRetryAfterInterruptedImage(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		var data bytes.Buffer
		if err := writeRecord(&data, Record[[]byte]{LSN: 4, Rows: [][]byte{[]byte("big")}}, BytesCodec{}); err != nil {
			t.Fatal(err)
		}
		f := NewFollower(&testSink{state: state{Position{3, 1}, initialValue}}, BytesCodec{}, FollowerConfig{MaxRecordBytes: 1})
		ctx, cancel := context.WithCancel(t.Context())
		defer cancel()
		var starts []uint64
		_, err := f.Run(ctx, func(_ context.Context, after *Position) (io.ReadWriteCloser, error) {
			var from uint64
			if after != nil {
				from = after.LSN + 1
			}
			starts = append(starts, from)
			switch len(starts) {
			case 1:
				return &script{Reader: &data, Writer: io.Discard}, nil
			case 2:
				return &script{Reader: bytes.NewReader(frame(t, snapHead, []byte{0})), Writer: io.Discard}, nil
			default:
				cancel()
				return nil, context.Canceled
			}
		})
		if !errors.Is(err, context.Canceled) || !slices.Equal(starts, []uint64{4, 0, 0}) {
			t.Fatal(starts, err)
		}
	})
}

func TestAckBeforeIdleGap(t *testing.T) {
	var s subscription
	start := time.Unix(1, 0)
	s.sent.sent(1, start)
	s.sent.sent(2, start.Add(time.Hour))
	s.sent.acked(0)
	s.sent.acked(1)
	if lag := s.lag(start.Add(time.Hour)); lag != 0 {
		t.Fatal(lag)
	}
}

func TestAckBeforeSnapshotJump(t *testing.T) {
	var s subscription
	start := time.Unix(1, 0)
	s.sent.sent(1, start)
	s.sent.sent(100, start.Add(time.Hour))
	s.sent.acked(1)
	if lag := s.lag(start.Add(time.Hour)); lag != 0 {
		t.Fatal(lag)
	}
}

func TestInterruptedFrameBody(t *testing.T) {
	_, _, err := readFrame(bufio.NewReader(bytes.NewReader([]byte{1})))
	if !errors.Is(err, io.ErrUnexpectedEOF) {
		t.Fatal(err)
	}
}

type cancelReader struct {
	io.Reader
	cancel context.CancelFunc
}

func (r cancelReader) Read(p []byte) (int, error) {
	n, err := r.Reader.Read(p)
	r.cancel()
	return n, err
}
func TestCancelDuringHandoverRead(t *testing.T) {
	ctx, cancel := context.WithCancel(t.Context())
	defer cancel()
	h := Handover{Timeout: time.Second}
	f := NewFollower(new(testSink), BytesCodec{}, FollowerConfig{Promote: unexpectedPromote(t)})
	_, err := f.once(ctx, func(context.Context, *Position) (io.ReadWriteCloser, error) {
		return &script{Reader: cancelReader{bytes.NewReader(frame(t, handoverFrame, h.Append(nil))), cancel}, Writer: io.Discard}, nil
	})
	if !errors.Is(err, context.Canceled) {
		t.Fatal(err)
	}
}

func BenchmarkRecentTail(b *testing.B) {
	l := NewLog(BytesCodec{}, LogConfig{})
	for i := uint64(1); i <= 10000; i++ {
		if err := l.Append(Record[[]byte]{LSN: i}); err != nil {
			b.Fatal(err)
		}
	}
	b.ReportAllocs()
	for b.Loop() {
		l.Tail(9990)
	}
}

func BenchmarkRecordWrite(b *testing.B) {
	rec := Record[[]byte]{LSN: 1, Rows: [][]byte{make([]byte, 64<<10)}}
	b.ReportAllocs()
	for b.Loop() {
		if err := checkRecord(rec, 0, BytesCodec{}, defaultBudget); err != nil {
			b.Fatal(err)
		}
		if err := writeRecord(io.Discard, rec, BytesCodec{}); err != nil {
			b.Fatal(err)
		}
	}
}

type partialWriter struct{ calls int }

func (w *partialWriter) Write(b []byte) (int, error) { w.calls++; return len(b) / 2, ErrTooLarge }

func TestTransportErrorStopsTransfer(t *testing.T) {
	l := NewLog(BytesCodec{}, LogConfig{})
	appendRow(t, l, 1, nil)
	src := NewSource(l, func(context.Context, io.Writer) (Position, error) {
		t.Fatal("unexpected export")
		return Position{}, nil
	}, SourceConfig[int]{})
	sub := new(subscription)
	cur, sent := src.resume(&Position{}, sub)
	w := new(partialWriter)
	if err := src.transfer(t.Context(), w, 1, sub, cur, sent); !errors.Is(err, ErrTooLarge) || w.calls != 1 {
		t.Fatal(err, w.calls)
	}
}

func FuzzRecordRoundTrip(f *testing.F) {
	for _, n := range []int{0, 1, 120, 127, 128, 16383, 16384} {
		f.Add(bytes.Repeat([]byte{1}, n), uint8(2), uint64(7))
	}
	f.Add([]byte{}, uint8(0), uint64(0))
	f.Fuzz(func(t *testing.T, row []byte, count uint8, epoch uint64) {
		rows := make([][]byte, count%8)
		for i := range rows {
			rows[i] = row
		}
		rec := Record[[]byte]{LSN: 1, Epoch: epoch, Rev: 3, Schema: 7, Rows: rows}
		if err := checkRecord(rec, rec.Schema, BytesCodec{}, defaultBudget); err != nil {
			if !errors.Is(err, ErrTooLarge) {
				t.Fatal(err)
			}
			return
		}
		var wire bytes.Buffer
		if err := writeRecord(&wire, rec, BytesCodec{}); err != nil {
			t.Fatal(err)
		}
		sink := &recordSink{}
		replies, err := input(t, NewFollower(sink, BytesCodec{}, FollowerConfig{Schema: rec.Schema}), wire.Bytes())
		if !errors.Is(err, io.EOF) || !bytes.Equal(replies, frame(t, ackFrame, []byte{1})) {
			t.Fatal(err, replies)
		}
		got := sink.rec
		if got.LSN != rec.LSN || got.Epoch != rec.Epoch || got.Schema != rec.Schema || got.Rev != rec.Rev || !slices.EqualFunc(got.Rows, rows, bytes.Equal) {
			t.Fatal("record changed")
		}
	})
}

type recordSink struct {
	testSink
	rec Record[[]byte]
}

func (s *recordSink) Apply(_ context.Context, records []Record[[]byte]) error {
	if len(records) != 1 || records[0].LSN != s.LSN+1 {
		return ErrOrder
	}
	s.rec = records[0]
	s.state.Position = Position{s.rec.LSN, s.rec.Epoch}
	return nil
}

// rowSink applies full after-images. Replaying just the live key over an
// unrelated history would leave an extra row even at the correct LSN.
type rowImage struct {
	Position Position          `json:"position"`
	Rows     map[string]string `json:"rows"`
}
type rowSink struct{ image rowImage }

func (s *rowSink) Position() Position { return s.image.Position }
func (s *rowSink) Restore(_ context.Context, r io.Reader, verify func(Position) error) error {
	var next rowImage
	if err := json.NewDecoder(r).Decode(&next); err != nil {
		return err
	}
	if err := verify(next.Position); err != nil {
		return err
	}
	s.image = next
	return nil
}
func (s *rowSink) Apply(_ context.Context, records []Record[[]byte]) error {
	next := rowImage{s.image.Position, maps.Clone(s.image.Rows)}
	for _, rec := range records {
		if rec.LSN != next.Position.LSN+1 {
			return ErrOrder
		}
		for _, row := range rec.Rows {
			if err := json.Unmarshal(row, &next.Rows); err != nil {
				return err
			}
		}
		next.Position = Position{rec.LSN, rec.Epoch}
	}
	s.image = next
	return nil
}

type reconnectCase struct {
	name            string
	source, replica uint64
	reset           bool
	exports         int
}

func TestReconnectAcrossReset(t *testing.T) {
	for _, tc := range []reconnectCase{
		{"continuous_epoch_change", 1, 1, false, 0},
		{"reset", 1, 1, true, 1},
		{"new_primary", 2, 1, false, 1},
		{"restarted", 2, 2, false, 0},
	} {
		t.Run(tc.name, func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				testReconnect(t, tc)
			})
		})
	}
}

func testReconnect(t *testing.T, tc reconnectCase) {
	t.Helper()
	l := NewLog(BytesCodec{}, LogConfig{Last: 3, Epoch: tc.source})
	if tc.reset {
		if err := l.Reset(Position{3, 2}); err != nil {
			t.Fatal(err)
		}
		if _, err := l.Subscribe(Position{3, 1}); !errors.Is(err, ErrHistory) {
			t.Fatal("reused LSN accepted", err)
		}
	}
	next := rowImage{Position{4, 2}, map[string]string{"live": "new"}}
	if err := l.Append(Record[[]byte]{LSN: 4, Epoch: 2, Rows: [][]byte{[]byte(`{"live":"new"}`)}}); err != nil {
		t.Fatal(err)
	}
	exports := 0
	src := NewSource(l, func(_ context.Context, w io.Writer) (Position, error) {
		exports++
		return next.Position, json.NewEncoder(w).Encode(next)
	}, SourceConfig[int]{})
	defer src.Stop()
	sink := &rowSink{rowImage{Position{3, tc.replica}, map[string]string{"live": initialValue}}}
	if tc.exports != 0 {
		sink.image.Rows["stale"] = "other history"
	}
	f := NewFollower(sink, BytesCodec{}, FollowerConfig{})
	go func() {
		_, _ = f.once(t.Context(), func(ctx context.Context, after *Position) (io.ReadWriteCloser, error) {
			if after == nil || *after != sink.Position() {
				t.Error("wrong predecessor", after)
			}
			a, b := net.Pipe()
			go func() { _ = src.Serve(ctx, 1, Subscription{ReadWriteCloser: a, After: after}) }()
			return b, nil
		})
	}()
	synctest.Wait()
	if sink.Position() != next.Position || !maps.Equal(sink.image.Rows, next.Rows) || exports != tc.exports {
		t.Fatal(sink.image, exports)
	}
}

func TestResumePredecessorEpoch(t *testing.T) {
	l := NewLog(BytesCodec{}, LogConfig{Last: 3, Epoch: 1, Budget: 32})
	matches := func(lsn, epoch uint64) bool { _, err := l.Subscribe(Position{lsn, epoch}); return err == nil }
	for i := uint64(4); i < 7; i++ {
		if err := l.Append(Record[[]byte]{LSN: i, Epoch: i - 2}); err != nil {
			t.Fatal(err)
		}
		if !matches(i-1, i-3) || matches(i-1, i-2) || !matches(i, i-2) || matches(i, i-3) {
			t.Fatal(i)
		}
	}
	if err := l.Append(Record[[]byte]{LSN: 7, Epoch: 5, Rows: [][]byte{nil}}); err != nil {
		t.Fatal(err)
	}
	if !matches(7, 5) || matches(7, 4) || matches(6, 4) {
		t.Fatal("oversized record")
	}
}

func TestReplayAcrossSchemaChange(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		l := NewLog(BytesCodec{}, LogConfig{Last: 1})
		appendRow(t, l, 2, []byte("previous format"))
		snap := state{Position{2, 0}, "current format"}
		src := NewSource(l, func(_ context.Context, w io.Writer) (Position, error) {
			return snap.Position, json.NewEncoder(w).Encode(snap)
		}, SourceConfig[string]{Schema: 1})
		reader, done := startAttach(t.Context(), t, src, Subscription{After: &Position{LSN: 1}})
		defer src.Stop()
		kind, _, err := readFrame(bufio.NewReader(reader))
		if err != nil || kind != snapHead {
			t.Fatal(kind, err)
		}
		src.Stop()
		if err = <-done; !errors.Is(err, ErrClosed) {
			t.Fatal(err)
		}
	})
}

func TestFollowerReloadsPosition(t *testing.T) {
	for _, pos := range []Position{{2, 2}, {}, {0, 3}} {
		s := &testSink{state: state{Position{1, 1}, initialValue}}
		f := NewFollower(s, BytesCodec{}, FollowerConfig{})
		s.state.Position = pos
		ctx, cancel := context.WithCancel(t.Context())
		_, err := f.Run(ctx, func(_ context.Context, after *Position) (io.ReadWriteCloser, error) {
			cancel()
			if (pos.LSN == 0) != (after == nil) || after != nil && *after != pos {
				t.Errorf("unexpected request %v", after)
			}
			return nil, context.Canceled
		})
		cancel()
		if st := f.Status(); !errors.Is(err, context.Canceled) || st.AppliedLSN != pos.LSN || st.Epoch != pos.Epoch {
			t.Errorf("loaded %v, reported %v, err %v", pos, st, err)
		}
	}
}

func TestExplicitZeroLSN(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		l := NewLog(BytesCodec{}, LogConfig{Epoch: 3})
		if err := l.Append(Record[[]byte]{LSN: 1, Epoch: 3}); err != nil {
			t.Fatal(err)
		}
		src := NewSource(l, nil, SourceConfig[string]{})
		defer src.Stop()
		reader, _ := startAttach(t.Context(), t, src, Subscription{After: &Position{Epoch: 3}})
		if k, _, err := readFrame(bufio.NewReader(reader)); k != recordFrame || err != nil {
			t.Fatal(k, err)
		}
	})
}

func TestEpochOrder(t *testing.T) {
	l := NewLog(BytesCodec{}, LogConfig{Epoch: 3})
	if err := l.Append(Record[[]byte]{LSN: 1, Epoch: 2}); !errors.Is(err, ErrOrder) || l.Last() != 0 {
		t.Error("regressed epoch", err, l.Last())
	}
	for _, epoch := range []uint64{2, 3} {
		if err := l.Reset(Position{LSN: 9, Epoch: epoch}); !errors.Is(err, ErrOrder) {
			t.Error(err)
		}
	}
	if l.Last() != 0 {
		t.Error("reused epoch", l.Last())
	}
	l.Close()
	if err := l.Reset(Position{LSN: 10, Epoch: 4}); !errors.Is(err, ErrClosed) {
		t.Error(err)
	}
	if l.Last() != 0 {
		t.Error("closed log changed", l.Last())
	}
}

func TestSnapshotFromDifferentEpoch(t *testing.T) {
	l := NewLog(BytesCodec{}, LogConfig{Last: 2, Epoch: 3})
	_, cur, err := l.Snapshot(t.Context(), io.Discard, func(context.Context, io.Writer) (Position, error) { return Position{2, 2}, nil })
	if cur != nil || !errors.Is(err, ErrHistory) {
		t.Fatal("stale export accepted", err)
	}
}

func BenchmarkAppendAndRead(b *testing.B) {
	l := NewLog(BytesCodec{}, LogConfig{Budget: 64 << 10})
	defer l.Close()
	cur, err := l.Subscribe(Position{})
	if err != nil {
		b.Fatal(err)
	}
	rec := Record[[]byte]{Rows: [][]byte{make([]byte, 128)}}
	b.ReportAllocs()
	b.SetBytes(128)
	for b.Loop() {
		rec.LSN++
		if err = l.Append(rec); err != nil {
			b.Fatal(err)
		}
		if _, err = cur.Next(b.Context()); err != nil {
			b.Fatal(err)
		}
	}
}

func BenchmarkResume(b *testing.B) {
	l := NewLog(BytesCodec{}, LogConfig{Last: 1})
	defer l.Close()
	src := NewSource(l, nil, SourceConfig[string]{})
	sub := new(subscription)
	after := Position{LSN: 1}
	b.ReportAllocs()
	for b.Loop() {
		if cur, sent := src.resume(&after, sub); cur == nil || sent != 1 {
			b.Fatal("resume failed")
		}
	}
}
