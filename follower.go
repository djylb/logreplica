package logreplica

import (
	"bufio"
	"context"
	"crypto/sha256"
	"errors"
	"io"
	"math"
	"math/rand/v2"
	"sync"
	"sync/atomic"
	"time"

	"github.com/djylb/timeshim"
)

// Sink owns durable data and its cursor. Restore must call verify with the
// decoded image position before committing; a read or validation error rolls
// back the entire image. Apply must check the predecessor inside its transaction
// and commit the records and final position together.
type Sink[T any] interface {
	Position() Position
	Restore(ctx context.Context, image io.Reader, verify func(Position) error) error
	Apply(ctx context.Context, records []Record[T]) error
}

// Open negotiates from (the next needed LSN, zero for a snapshot). Return
// ErrSchema for an incompatible peer. The stream's Close must interrupt I/O.
type Open func(ctx context.Context, from uint64) (io.ReadWriteCloser, error)

// State reports the current phase of Run.
type State string

// Follower states.
const (
	Idle         State = "idle"
	Snapshot     State = "snapshot"
	Streaming    State = "streaming"
	PausedSchema State = "paused_schema"
	Stopped      State = "stopped"
)

// Status is an observation of the follower. LastSeen is Unix seconds, LagMS milliseconds.
type Status struct {
	State      State  `json:"state"`
	AppliedLSN uint64 `json:"applied_lsn"`
	PrimaryLSN uint64 `json:"primary_lsn"`
	LagMS      int64  `json:"lag_ms"`
	LastSeen   int64  `json:"last_seen"`
	Epoch      uint64 `json:"epoch"`
}

// ResultCodes selects the nonzero outcomes written on the transport.
// Zero fields select 1 (rejected), 2 (behind), 3 (failed), 4 (cancelled).
type ResultCodes struct{ Rejected, Behind, Failed, Cancelled uint32 }

// FollowerConfig controls retry and replay. Positive limits override defaults.
// Observe receives status on heartbeat, retry and stop; err explains a failed attempt.
// Promote returns only after a durable decision and never stops the transport.
type FollowerConfig struct {
	// ClaimToken consumes an attempt before processing HANDOVER or ABORT. It
	// returns true only on first use. To survive process restarts, store the
	// claim durably before returning. An error ends the stream without a result.
	// The default remembers tokens for this Follower's lifetime.
	ClaimToken                      func(ctx context.Context, token [16]byte) (bool, error)
	AckInterval                     time.Duration // minimum spacing between record ACKs (default 200 ms)
	Schema                          uint64
	Clock                           timeshim.Clock
	MaxRecordBytes                  int64
	WriteTimeout                    time.Duration // maximum duration of an ACK or result write (default 30 s)
	Batch                           int
	RetryMin, RetryMax, SchemaRetry time.Duration
	Jitter                          func(int64) int64 // uniform in [0,n); defaults to process randomness
	Observe                         func(Status, error)
	Promote                         func(context.Context, Handover) (uint64, error)
	Codes                           ResultCodes
}

// Follower owns one replica session and its retry schedule.
type Follower[T any] struct {
	sink     Sink[T]
	codec    Codec[T]
	c        FollowerConfig
	mu       sync.Mutex
	st       Status
	kick     chan struct{}
	running  atomic.Bool
	promoted uint64
}

// NewFollower starts with the durable position supplied by sink.
func NewFollower[T any](sink Sink[T], codec Codec[T], c FollowerConfig) *Follower[T] {
	const defaultAckInterval = 200 * time.Millisecond
	if c.AckInterval <= 0 {
		c.AckInterval = defaultAckInterval
	}
	c.Clock = timeshim.Or(c.Clock)
	if c.WriteTimeout <= 0 {
		c.WriteTimeout = defaultWriteTimeout
	}
	if c.MaxRecordBytes <= 0 {
		c.MaxRecordBytes = defaultBudget
	}
	if c.Batch <= 0 {
		c.Batch = 100
	}
	if c.RetryMin <= 0 {
		c.RetryMin = time.Second
	}
	if c.RetryMax <= 0 {
		c.RetryMax = time.Minute
	}
	c.RetryMax = max(c.RetryMax, c.RetryMin)
	if c.SchemaRetry <= 0 {
		c.SchemaRetry = defaultSchemaRetry
	}
	if c.Jitter == nil {
		c.Jitter = rand.Int64N
	}
	codes := &c.Codes
	if codes.Rejected == 0 {
		codes.Rejected = 1
	}
	if codes.Behind == 0 {
		codes.Behind = 2
	}
	if codes.Failed == 0 {
		codes.Failed = 3
	}
	if codes.Cancelled == 0 {
		codes.Cancelled = 4
	}
	if c.ClaimToken == nil {
		used := make(map[[16]byte]struct{})
		c.ClaimToken = func(_ context.Context, t [16]byte) (bool, error) {
			_, seen := used[t]
			used[t] = struct{}{}
			return !seen, nil
		}
	}
	p := sink.Position()
	return &Follower[T]{sink: sink, codec: codec, c: c, st: Status{State: Idle, AppliedLSN: p.LSN, Epoch: p.Epoch}, kick: make(chan struct{}, 1)}
}

// Kick wakes a pending retry when connectivity changes.
func (f *Follower[T]) Kick() {
	select {
	case f.kick <- struct{}{}:
	default:
	}
}

// Status returns the latest replication observation.
func (f *Follower[T]) Status() Status       { f.mu.Lock(); defer f.mu.Unlock(); return f.st }
func (f *Follower[T]) set(fn func(*Status)) { f.mu.Lock(); fn(&f.st); f.mu.Unlock() }
func (f *Follower[T]) observe(err error) {
	if f.c.Observe != nil {
		f.c.Observe(f.Status(), err)
	}
}

// Run resumes from durable storage after each disconnect. It returns a committed
// promotion epoch even if writing its result failed. Concurrent runs return ErrBusy.
func (f *Follower[T]) Run(ctx context.Context, open Open) (uint64, error) {
	if !f.running.CompareAndSwap(false, true) {
		return 0, ErrBusy
	}
	defer f.running.Store(false)
	defer func() { f.set(func(s *Status) { s.State = Stopped }); f.observe(nil) }()
	snapshotNeeded := false
	delay := f.c.RetryMin
	for f.promoted == 0 && ctx.Err() == nil {
		got, err := f.once(ctx, open, snapshotNeeded)
		if ctx.Err() != nil || f.promoted != 0 {
			break
		}
		if got {
			snapshotNeeded = errors.Is(err, ErrTooLarge)
			delay = f.c.RetryMin
		}
		wait := delay
		if errors.Is(err, ErrSchema) {
			wait = f.c.SchemaRetry
			f.set(func(s *Status) { s.State = PausedSchema })
		} else {
			span := int64(delay / jitterDivisor)
			if span > 0 {
				delta := time.Duration(f.c.Jitter(2*span+1) - span)
				if delta < 0 || delay <= math.MaxInt64-delta {
					wait += delta
				}
			}
			delay += min(delay, f.c.RetryMax-delay)
			f.set(func(s *Status) { s.State = Idle })
		}
		f.observe(err)
		tm := timeshim.NewTimer(f.c.Clock, wait)
		select {
		case <-ctx.Done():
		case <-tm.C:
		case <-f.kick:
		}
		tm.Stop()
	}
	if f.promoted != 0 {
		return f.promoted, nil
	}
	return 0, ctx.Err()
}
func (f *Follower[T]) once(ctx context.Context, open Open, snapshotNeeded bool) (bool, error) {
	pos := f.sink.Position()
	from := uint64(0)
	if pos.LSN != 0 && !snapshotNeeded {
		if pos.LSN == math.MaxUint64 {
			return false, ErrOrder
		}
		from = pos.LSN + 1
	}
	st, err := open(ctx, from)
	if err != nil {
		return false, err
	}
	closeStream := sync.OnceFunc(func() { _ = st.Close() })
	defer closeStream()
	stop := context.AfterFunc(ctx, closeStream)
	defer stop()
	f.set(func(s *Status) { s.State = Streaming; s.LastSeen = f.c.Clock.Now().Unix() })
	rd := bufio.NewReader(st)
	out := checkedWriter{w: st, before: ctx.Err, timer: func() timeshim.Timer { return f.c.Clock.AfterFunc(f.c.WriteTimeout, closeStream) }}
	acks := &acknowledgements{clock: f.c.Clock, interval: f.c.AckInterval, writer: out, interrupt: closeStream}
	defer func() { closeStream(); acks.close() }()
	replay := replay[T]{f: f, rd: rd, out: acks, pos: pos}
	return true, replay.read(ctx)
}

// replay owns the uncommitted batch and unfinished record of one connection.
type replay[T any] struct {
	f     *Follower[T]
	rd    *bufio.Reader
	out   *acknowledgements
	pos   Position
	part  Record[T]
	size  int64
	batch []Record[T]
}

func (r *replay[T]) ack() error { return r.out.update(r.pos.LSN, true) }
func (r *replay[T]) flush(ctx context.Context) error {
	if len(r.batch) == 0 {
		return nil
	}
	if err := r.f.sink.Apply(ctx, r.batch); err != nil {
		return err
	}
	last := r.batch[len(r.batch)-1]
	r.pos = Position{last.LSN, last.Epoch}
	clear(r.batch)
	r.batch = r.batch[:0]
	r.f.set(func(s *Status) { s.AppliedLSN, s.Epoch = r.pos.LSN, r.pos.Epoch })
	return r.out.update(r.pos.LSN, false)
}
func (r *replay[T]) seen() { r.f.set(func(s *Status) { s.LastSeen = r.f.c.Clock.Now().Unix() }) }
func (r *replay[T]) read(ctx context.Context) error {
	for {
		k, b, err := readFrame(r.rd)
		if err != nil {
			return err
		}
		r.seen()
		if k != recordFrame {
			if r.part.LSN != 0 {
				return ErrMalformed
			}
			if err := r.flush(ctx); err != nil {
				return err
			}
		}
		switch k {
		case snapHead:
			if err := r.snapshot(ctx, b); err != nil {
				return err
			}
		case snapData, snapEnd:
			return ErrMalformed
		case recordFrame:
			if err := r.record(ctx, b); err != nil {
				return err
			}
		case heartbeat:
			var high, ms uint64
			if err := fields(b, &high, &ms); err != nil || ms > math.MaxInt64 {
				return ErrMalformed
			}
			lag := int64(ms)
			r.f.set(func(s *Status) { s.PrimaryLSN, s.LagMS = high, lag })
			r.f.observe(nil)
			if err := r.ack(); err != nil {
				return err
			}
		case handoverFrame, abortFrame:
			if err := r.f.handover(ctx, r.out, k, b, r.pos); err != nil || r.f.promoted != 0 {
				return err
			}
		}
	}
}
func (r *replay[T]) snapshot(ctx context.Context, b []byte) error {
	var schema uint64
	if err := fields(b, &schema); err != nil {
		return err
	}
	if schema != r.f.c.Schema {
		return ErrSchema
	}
	r.f.set(func(s *Status) { s.State = Snapshot })
	image := &imageReader{r: r.rd, h: sha256.New(), seen: r.seen}
	if err := r.f.sink.Restore(ctx, image, image.verify); err != nil {
		return err
	}
	if !image.verified {
		return ErrMalformed
	}
	r.pos = image.pos
	r.f.set(func(s *Status) { s.State = Streaming; s.AppliedLSN, s.Epoch = r.pos.LSN, r.pos.Epoch })
	return r.ack()
}
func (r *replay[T]) record(ctx context.Context, b []byte) error {
	more, err := decodePart(b, r.f.c.Schema, r.f.codec, &r.part, &r.size, r.f.c.MaxRecordBytes)
	if err != nil {
		return err
	}
	if r.pos.LSN == math.MaxUint64 || r.part.LSN != r.pos.LSN+uint64(len(r.batch))+1 {
		return ErrOrder
	}
	if !more {
		r.batch = append(r.batch, r.part)
		r.part = Record[T]{}
		r.size = 0
	}
	if len(r.batch) >= r.f.c.Batch || !bufferedFrame(r.rd) {
		if err := r.flush(ctx); err != nil {
			return err
		}
	}
	return nil
}
func (f *Follower[T]) handover(ctx context.Context, st io.Writer, k byte, b []byte, pos Position) error {
	var h Handover
	if k == abortFrame {
		if len(b) != len(h.Token) {
			return ErrMalformed
		}
		h.Token = [16]byte(b)
	} else {
		var err error
		h, err = parseHandover(b)
		if err != nil {
			return err
		}
	}
	fresh, err := f.c.ClaimToken(ctx, h.Token)
	if err != nil {
		return err
	}
	res := Result{Token: h.Token}
	switch {
	case k == abortFrame:
		res.Code = f.c.Codes.Cancelled
	case !fresh:
		res.Code = f.c.Codes.Rejected
	default:
		res.Code, res.NewEpoch = f.promote(ctx, h, pos)
	}
	return writeFrame(st, resultFrame, res.Append(nil))
}

func (f *Follower[T]) promote(ctx context.Context, h Handover, pos Position) (uint32, uint64) {
	switch {
	case f.c.Promote == nil:
		return f.c.Codes.Rejected, 0
	case pos.LSN != h.LSN:
		return f.c.Codes.Behind, 0
	default:
		pctx, cancel := timeshim.WithTimeout(ctx, f.c.Clock, h.Deadline)
		epoch, err := f.c.Promote(pctx, h)
		cancel()
		if err != nil || epoch == 0 {
			return f.c.Codes.Failed, 0
		}
		f.promoted = epoch
		return 0, epoch
	}
}
