package logreplica

import (
	"bytes"
	"context"
	"errors"
	"io"
	"math"
	"strconv"
	"testing"
)

func appendRow(t *testing.T, l *Log[[]byte], n uint64, row []byte) {
	t.Helper()
	if err := l.Append(Record[[]byte]{LSN: n, Rows: [][]byte{row}}); err != nil {
		t.Fatal(err)
	}
}
func TestSnapshotPin(t *testing.T) {
	for _, count := range []int{1, 2, 3} {
		t.Run(strconv.Itoa(count), func(t *testing.T) {
			// One empty encoded row costs one byte plus the transaction header.
			l := NewLog(BytesCodec{}, LogConfig{Last: 10, Budget: 33})
			p, c, err := l.Snapshot(t.Context(), io.Discard, func(context.Context, io.Writer) (Position, error) {
				for i := range count {
					appendRow(t, l, 11+uint64(i), nil)
				}
				return Position{LSN: 10}, nil
			})
			if count > 2 {
				if !errors.Is(err, ErrHistory) || c != nil {
					t.Fatal(p, c, err)
				}
				return
			}
			if err != nil {
				t.Fatal(err)
			}
			for i := range count {
				r, err := c.Next(t.Context())
				if err != nil || r.LSN != 11+uint64(i) {
					t.Fatal(r, err)
				}
			}
		})
	}
}
func TestLogLifecycle(t *testing.T) {
	l := NewLog(BytesCodec{}, LogConfig{Last: 7, Budget: 64})
	c, err := l.Subscribe(Position{LSN: 7})
	if err != nil {
		t.Fatal(err)
	}
	if err = l.Append(Record[[]byte]{LSN: 9}); !errors.Is(err, ErrOrder) {
		t.Fatal(err)
	}
	ctx, cancel := context.WithCancel(t.Context())
	cancel()
	if _, err = c.Next(ctx); !errors.Is(err, context.Canceled) {
		t.Fatal(err)
	}
	appendRow(t, l, 8, make([]byte, 100))
	if _, err = c.Next(t.Context()); !errors.Is(err, ErrHistory) {
		t.Fatal(err)
	}
	appendRow(t, l, 9, nil)
	rs, last := l.Tail(0)
	if len(rs) != 1 || rs[0].LSN != 9 || last != 9 {
		t.Fatal(rs, last)
	}
	c, err = l.Subscribe(Position{LSN: 9})
	if err != nil {
		t.Fatal(err)
	}
	if err = l.Reset(Position{LSN: 9, Epoch: 1}); err != nil {
		t.Fatal(err)
	}
	if _, err = c.Next(t.Context()); !errors.Is(err, ErrHistory) {
		t.Fatal(err)
	}
	c, err = l.Subscribe(Position{LSN: 9, Epoch: 1})
	if err != nil {
		t.Fatal(err)
	}
	done := make(chan error, 1)
	go func() { _, nextErr := c.Next(t.Context()); done <- nextErr }()
	l.Close()
	l.Close()
	if !errors.Is(<-done, ErrClosed) || !errors.Is(l.Append(Record[[]byte]{LSN: 10}), ErrClosed) {
		t.Fatal("close")
	}
}

func TestExhaustedLog(t *testing.T) {
	l := NewLog(BytesCodec{}, LogConfig{Last: math.MaxUint64, Budget: 0})
	c, err := l.Subscribe(Position{LSN: math.MaxUint64})
	if err != nil {
		t.Fatal(err)
	}
	if _, err = c.Next(t.Context()); !errors.Is(err, ErrOrder) {
		t.Fatal(err)
	}
}
func TestSnapshotFailureReleasesPin(t *testing.T) {
	l := NewLog(BytesCodec{}, LogConfig{Last: 0, Budget: 33})
	_, c, err := l.Snapshot(t.Context(), io.Discard, func(context.Context, io.Writer) (Position, error) { return Position{}, io.ErrShortWrite })
	if c != nil || !errors.Is(err, io.ErrShortWrite) {
		t.Fatal(c, err)
	}
	appendRow(t, l, 1, nil)
	appendRow(t, l, 2, nil)
	if _, err = l.Subscribe(Position{LSN: 0}); !errors.Is(err, ErrHistory) {
		t.Fatal(err)
	}
}
func TestBytesCodec(t *testing.T) {
	codec := BytesCodec{}
	for _, n := range []int{0, 1, 127, 128, 16383, 16384} {
		row := bytes.Repeat([]byte{3}, n)
		b := codec.Append(nil, row)
		if len(b) != codec.Size(row) {
			t.Fatal(n, len(b))
		}
		back, err := codec.Read(bytes.NewReader(b))
		if err != nil || !bytes.Equal(back, row) {
			t.Fatal(n, err)
		}
	}
	if _, err := (BytesCodec{}).Read(bytes.NewReader([]byte{2, 0})); !errors.Is(err, ErrMalformed) {
		t.Fatal(err)
	}
}

func TestLogSkip(t *testing.T) {
	l := NewLog(BytesCodec{}, LogConfig{Last: 7, Epoch: 1})
	behind, err := l.Subscribe(l.Position())
	if err != nil {
		t.Fatal(err)
	}
	if err = l.Append(Record[[]byte]{LSN: 8, Epoch: 2}); err != nil {
		t.Fatal(err)
	}
	if p := l.Position(); p != (Position{8, 2}) {
		t.Fatal(p)
	}
	for _, p := range []Position{{8, 2}, {9, 1}} {
		if err = l.Skip(p); !errors.Is(err, ErrOrder) {
			t.Fatal(p, err)
		}
	}
	if err = l.Skip(Position{10, 2}); err != nil {
		t.Fatal(err)
	}
	if _, err = behind.Next(t.Context()); !errors.Is(err, ErrHistory) {
		t.Fatal(err)
	}
	if p := l.Position(); p != (Position{10, 2}) {
		t.Fatal(p)
	}
	at, err := l.Subscribe(Position{10, 2})
	if err != nil {
		t.Fatal(err)
	}
	if err = l.Append(Record[[]byte]{LSN: 11, Epoch: 2}); err != nil {
		t.Fatal(err)
	}
	if rec, errNext := at.Next(t.Context()); errNext != nil || rec.LSN != 11 {
		t.Fatal(rec, errNext)
	}
	l.Close()
	if err = l.Skip(Position{12, 2}); !errors.Is(err, ErrClosed) {
		t.Fatal(err)
	}
}
