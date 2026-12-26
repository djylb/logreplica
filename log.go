// Package logreplica streams atomic snapshots and committed transactions over a
// reliable, ordered, full-duplex connection.
package logreplica

import (
	"bytes"
	"context"
	"errors"
	"io"
	"math"
	"sync"
)

// Errors returned by log access, stream validation and handover operations.
var (
	ErrHistory      = errors.New("logreplica: history unavailable")
	ErrClosed       = errors.New("logreplica: closed")
	ErrOrder        = errors.New("logreplica: nonconsecutive LSN")
	ErrSchema       = errors.New("logreplica: incompatible schema")
	ErrMalformed    = errors.New("logreplica: malformed stream")
	ErrTooLarge     = errors.New("logreplica: size limit exceeded")
	ErrBusy         = errors.New("logreplica: operation in progress")
	ErrDisconnected = errors.New("logreplica: peer disconnected, outcome unknown")
	ErrInvalid      = errors.New("logreplica: invalid argument")
)

// Position identifies a committed view within one dataset. Persist the
// monotonically increasing epoch with the LSN. Zero is a valid initial epoch.
type Position struct {
	LSN   uint64 `json:"lsn"`
	Epoch uint64 `json:"epoch"`
}

// Record contains all after-images and the durable cursor update of one commit.
// Published records and everything reachable through Rows must remain immutable.
type Record[T any] struct {
	LSN    uint64 // commit sequence number, consecutive and nonzero
	Epoch  uint64 // cluster epoch the commit belongs to
	Rev    uint64 // host-defined revision carried with the commit
	Schema uint64 // row schema version
	Rows   []T
}

// Codec encodes one self-delimiting row. Size returns its encoded length.
// Read must consume exactly one row. Each row must occupy at least one byte.
type Codec[T any] interface {
	Append(dst []byte, row T) []byte
	Read(r *bytes.Reader) (T, error)
	Size(row T) int
}

// Export writes one consistent read transaction and returns its position.
type Export func(context.Context, io.Writer) (Position, error)

// Log holds the recent immutable records. Append follows durable commit order.
// A pinned snapshot may temporarily use twice the configured byte budget.
type Log[T any] struct {
	immediate          chan struct{}
	mu                 sync.Mutex
	codec              Codec[T]
	entries            []entry[T]
	last, bytes, limit uint64
	baseEpoch          uint64 // epoch immediately before the retained suffix
	pins               map[*pin]struct{}
	notify             chan struct{}
	generation         uint64
	closed             bool
}
type entry[T any] struct {
	rec  Record[T]
	size uint64
}
type pin struct {
	from   uint64
	broken bool
}

// LogConfig configures a Log.
type LogConfig struct {
	// Last is the newest durable LSN; the first Append must be Last+1. Set
	// Last and Epoch from storage on every start.
	Last uint64
	// Epoch is the epoch at Last. Use a distinct epoch for each lineage.
	Epoch uint64
	// Budget is the retained history in encoded bytes (default 64 MiB for
	// zero or negative).
	Budget int64
}

// NewLog starts after c.Last.
func NewLog[T any](codec Codec[T], c LogConfig) *Log[T] {
	last, budget := c.Last, c.Budget
	if budget <= 0 {
		budget = defaultBudget
	}
	ready := make(chan struct{})
	close(ready)
	return &Log[T]{immediate: ready, last: last, baseEpoch: c.Epoch, limit: uint64(budget), codec: codec, notify: make(chan struct{}), pins: make(map[*pin]struct{})}
}
func (l *Log[T]) wake() { close(l.notify); l.notify = make(chan struct{}) }
func (l *Log[T]) makeRoom(size uint64) {
	for l.bytes > l.limit-size {
		e := l.entries[0]
		for p := range l.pins {
			if !p.broken && e.rec.LSN > p.from {
				if l.bytes <= 2*l.limit-size {
					return
				}
				p.broken = true
			}
		}
		l.baseEpoch = e.rec.Epoch
		l.bytes -= e.size
		l.entries[0] = entry[T]{}
		l.entries = l.entries[1:]
	}
}

// epochAt returns the epoch after n retained entries with l.mu held.
func (l *Log[T]) epochAt(n uint64) uint64 {
	if n == 0 {
		return l.baseEpoch
	}
	return l.entries[n-1].rec.Epoch
}

// Append publishes one commit in the same or a later epoch. An oversized commit advances the log and
// invalidates lagging cursors, forcing them to start from a fresh snapshot.
func (l *Log[T]) Append(rec Record[T]) error {
	const recordOverhead = 32
	size := uint64(recordOverhead)
	for _, row := range rec.Rows {
		n := l.codec.Size(row)
		if n <= 0 {
			return ErrMalformed
		}
		if uint64(n) > l.limit || size > l.limit-uint64(n) {
			size = l.limit + 1
			break
		}
		size += uint64(n)
	}
	l.mu.Lock()
	defer l.mu.Unlock()
	if l.closed {
		return ErrClosed
	}
	if rec.LSN == 0 || rec.LSN != l.last+1 || rec.Epoch < l.epochAt(uint64(len(l.entries))) {
		return ErrOrder
	}
	l.last = rec.LSN
	if size > l.limit {
		l.forget(Position{rec.LSN, rec.Epoch})
	} else {
		l.makeRoom(size)
		l.entries = append(l.entries, entry[T]{rec, size})
		l.bytes += size
	}
	l.wake()
	return nil
}

// Reset discards history and invalidates existing cursors after a change of lineage.
// The replacement must have a strictly newer durable epoch.
func (l *Log[T]) Reset(pos Position) error {
	l.mu.Lock()
	defer l.mu.Unlock()
	if l.closed {
		return ErrClosed
	}
	if pos.Epoch <= l.epochAt(uint64(len(l.entries))) {
		return ErrOrder
	}
	l.forget(pos)
	l.generation++
	l.wake()
	return nil
}

// Skip advances the log past commits of the same lineage that it was not
// given. Lagging cursors must start from a fresh snapshot.
func (l *Log[T]) Skip(pos Position) error {
	l.mu.Lock()
	defer l.mu.Unlock()
	if l.closed {
		return ErrClosed
	}
	if pos.LSN <= l.last || pos.Epoch < l.epochAt(uint64(len(l.entries))) {
		return ErrOrder
	}
	l.forget(pos)
	l.wake()
	return nil
}

// forget drops the retained suffix with l.mu held; the log ends at pos.
func (l *Log[T]) forget(pos Position) {
	l.entries, l.bytes = nil, 0
	l.last, l.baseEpoch = pos.LSN, pos.Epoch
	for p := range l.pins {
		p.broken = true
	}
}

// Close wakes subscribers and permanently stops new operations.
func (l *Log[T]) Close() {
	l.mu.Lock()
	defer l.mu.Unlock()
	if !l.closed {
		l.closed = true
		l.entries = nil
		l.bytes = 0
		l.wake()
	}
}

// Position returns the newest published position.
func (l *Log[T]) Position() Position {
	l.mu.Lock()
	defer l.mu.Unlock()
	return Position{l.last, l.epochAt(uint64(len(l.entries)))}
}

// Last returns the newest published LSN.
func (l *Log[T]) Last() uint64 { l.mu.Lock(); defer l.mu.Unlock(); return l.last }

// Tail returns retained records newer than the supplied LSN and the current high-water mark.
func (l *Log[T]) Tail(after uint64) ([]Record[T], uint64) {
	l.mu.Lock()
	defer l.mu.Unlock()
	if after >= l.last || len(l.entries) == 0 {
		return nil, l.last
	}
	n := min(l.last-after, uint64(len(l.entries)))
	recs := make([]Record[T], n)
	for i, e := range l.entries[len(l.entries)-len(recs):] {
		recs[i] = e.rec
	}
	return recs, l.last
}

// Cursor follows a single generation of a log.
type Cursor[T any] struct {
	log               *Log[T]
	after, generation uint64
}

// Subscribe starts strictly after the supplied durable position. Missing
// history or a mismatched epoch at that LSN returns ErrHistory.
func (l *Log[T]) Subscribe(after Position) (*Cursor[T], error) {
	l.mu.Lock()
	defer l.mu.Unlock()
	return l.subscribe(after)
}

// Check the predecessor and capture the generation under the same lock.
func (l *Log[T]) subscribe(after Position) (*Cursor[T], error) {
	if l.closed {
		return nil, ErrClosed
	}
	if after.LSN > l.last || l.last-after.LSN > uint64(len(l.entries)) {
		return nil, ErrHistory
	}
	n := uint64(len(l.entries)) - (l.last - after.LSN)
	if l.epochAt(n) != after.Epoch {
		return nil, ErrHistory
	}
	return &Cursor[T]{l, after.LSN, l.generation}, nil
}

// Snapshot pins recent commits during export, then subscribes at the image cursor.
// On error the destination may contain a partial image and must discard it.
func (l *Log[T]) Snapshot(ctx context.Context, w io.Writer, export Export) (Position, *Cursor[T], error) {
	if err := ctx.Err(); err != nil {
		return Position{}, nil, err
	}
	l.mu.Lock()
	if l.closed {
		l.mu.Unlock()
		return Position{}, nil, ErrClosed
	}
	p := &pin{from: l.last}
	l.pins[p] = struct{}{}
	l.mu.Unlock()
	defer func() { l.mu.Lock(); delete(l.pins, p); l.mu.Unlock() }()
	pos, err := export(ctx, w)
	if err != nil {
		return pos, nil, err
	}
	if ctxErr := ctx.Err(); ctxErr != nil {
		return pos, nil, ctxErr
	}
	l.mu.Lock()
	defer l.mu.Unlock()
	if p.broken {
		return pos, nil, ErrHistory
	}
	c, err := l.subscribe(pos)
	return pos, c, err
}

// ready allows an idle stream to wait for commits alongside its control frames.
func (c *Cursor[T]) ready() <-chan struct{} {
	l := c.log
	l.mu.Lock()
	defer l.mu.Unlock()
	if l.closed || c.generation != l.generation || c.after != l.last || c.after == math.MaxUint64 {
		return l.immediate
	}
	return l.notify
}

// Next waits for the next commit, eviction, cancellation, reset or closure.
func (c *Cursor[T]) Next(ctx context.Context) (Record[T], error) {
	l := c.log
	for {
		var zero Record[T]
		if err := ctx.Err(); err != nil {
			return zero, err
		}
		l.mu.Lock()
		switch {
		case l.closed:
			l.mu.Unlock()
			return zero, ErrClosed
		case c.generation != l.generation || l.last-c.after > uint64(len(l.entries)):
			l.mu.Unlock()
			return zero, ErrHistory
		case c.after < l.last:
			rec := l.entries[uint64(len(l.entries))-(l.last-c.after)].rec
			c.after++
			l.mu.Unlock()
			return rec, nil
		case c.after == math.MaxUint64:
			l.mu.Unlock()
			return zero, ErrOrder
		}
		wake := l.notify
		l.mu.Unlock()
		select {
		case <-wake:
		case <-ctx.Done():
			return zero, ctx.Err()
		}
	}
}
