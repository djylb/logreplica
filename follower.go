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

	"github.com/djylb/lifecycle/backoff"
	"github.com/djylb/timeshim"
)

// Sink owns durable data and its cursor. Restore must call verify with the
// decoded image position before committing; a read or validation error rolls
// back the entire image. verify also checks the length and the SHA-256 checksum
// of what was read. Restore itself must refuse an image of another dataset.
// Apply must check the predecessor inside its transaction and commit the records
// and final position together.
type Sink[T any] interface {
	Position() Position
	Restore(ctx context.Context, image io.Reader, verify func(Position) error) error
	Apply(ctx context.Context, records []Record[T]) error
}

// Open conveys the durable position unchanged to Subscription.After.
// Nil requests an image, including when the sink's LSN is zero.
// Return ErrSchema for an incompatible peer. Close must interrupt I/O.
type Open func(ctx context.Context, after *Position) (io.ReadWriteCloser, error)

// State reports the current phase of Run.
type State string

// Follower states.
const (
	StateIdle         State = "idle"
	StateSnapshot     State = "snapshot"
	StateStreaming    State = "streaming"
	StatePausedSchema State = "paused_schema"
	StateStopped      State = "stopped"
)

// Status is an observation of the follower.
type Status struct {
	// State is the current phase of Run.
	State State
	// AppliedLSN and Epoch are the durable position of the sink.
	AppliedLSN uint64
	Epoch      uint64
	// PrimaryLSN is the newest LSN the source reported in its last heartbeat.
	PrimaryLSN uint64
	// Lag is the source's age of the oldest unacknowledged write, as of the
	// last heartbeat.
	Lag time.Duration
	// LastSeen is when the source was last heard from; zero means never.
	LastSeen time.Time
}

// HandoverRequest is one decoded HANDOVER or ABORT. For ABORT, only Token is
// present on the wire and the other Handover fields are zero.
type HandoverRequest struct {
	Handover
	Abort bool
}

// FollowerConfig controls retry and replay. Zero or negative durations and
// limits select the documented defaults.
type FollowerConfig struct {
	// Clock drives timers and timestamps; nil selects the system clock.
	Clock timeshim.Clock
	// Rand supplies randomness for reconnect jitter. Nil uses the default
	// process-wide random source from math/rand/v2.
	Rand backoff.Source
	// DecideHandover, when set, replaces ClaimToken and Promote. It is called
	// once per valid request after flushing preceding records. pos is the
	// resulting durable position. HANDOVER bounds ctx by the request Timeout.
	// ABORT uses the Run context.
	//
	// Resolve prior decisions first. For a new promotion, check pos.LSN
	// against the request LSN and atomically persist the decision with the
	// role change. Return OutcomeCancelled only after a durable cancellation.
	// The result must echo the token, with a nonzero NewEpoch exactly for
	// OutcomeCommitted. A commit from either request makes Run return that
	// epoch even if its reply is lost. Other outcomes continue the stream.
	// An error (including uncertain storage) ends the stream without a
	// result. An invalid result does the same with ErrInvalid.
	DecideHandover func(ctx context.Context, req HandoverRequest, pos Position) (Result, error)
	// ClaimToken consumes an attempt before processing HANDOVER or ABORT. It
	// returns true only on first use. To survive process restarts, store the
	// claim durably before returning. An error ends the stream without a result.
	// The default remembers tokens for this Follower's lifetime.
	ClaimToken func(ctx context.Context, token Token) (bool, error)
	// Promote commits a promotion at the handover LSN and returns the new
	// epoch (nonzero). It returns only after a durable decision and must not
	// stop the transport. Nil rejects every handover.
	Promote func(ctx context.Context, h Handover) (uint64, error)
	// OnStatus receives the status on heartbeat, retry and stop; err explains
	// a failed attempt and is nil otherwise.
	OnStatus func(st Status, err error)
	// Schema must equal the source's schema; otherwise Run pauses for
	// SchemaRetry between attempts.
	Schema uint64
	// AckInterval is the minimum spacing between record ACKs (default 200 ms).
	AckInterval time.Duration
	// WriteTimeout bounds a single ACK or result write (default 30 s).
	WriteTimeout time.Duration
	// RetryMin is the first reconnect delay (default 1 s). It doubles after
	// each failed attempt and resets after a successful connection.
	RetryMin time.Duration
	// RetryMax caps the delay before applying ±20% jitter (default 1 min, at least RetryMin).
	RetryMax time.Duration
	// SchemaRetry is the delay after a schema mismatch (default 5 min).
	SchemaRetry time.Duration
	// MaxRecordBytes limits the encoded rows of one transaction in bytes
	// (default 64 MiB).
	MaxRecordBytes int64
	// Batch is the maximum number of transactions per Sink.Apply call
	// (default 100).
	Batch int
}

// Follower owns one replica session and its retry schedule.
type Follower[T any] struct {
	sink           Sink[T]
	codec          Codec[T]
	kick           chan struct{}
	st             Status
	c              FollowerConfig
	mu             sync.Mutex
	running        atomic.Bool
	snapshotNeeded bool
	promoted       uint64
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
	if c.Rand == nil {
		c.Rand = retryRand{}
	}
	if c.DecideHandover == nil && c.ClaimToken == nil {
		used := make(map[Token]struct{})
		c.ClaimToken = func(_ context.Context, t Token) (bool, error) {
			_, seen := used[t]
			used[t] = struct{}{}
			return !seen, nil
		}
	}
	p := sink.Position()
	return &Follower[T]{sink: sink, codec: codec, c: c, st: Status{State: StateIdle, AppliedLSN: p.LSN, Epoch: p.Epoch}, kick: make(chan struct{}, 1)}
}

type retryRand struct{}

func (retryRand) Int64N(n int64) int64 {
	return rand.Int64N(n) //nolint:gosec // Reconnect jitter only spreads retries.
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
	if f.c.OnStatus != nil {
		f.c.OnStatus(f.Status(), err)
	}
}

// Run resumes from durable storage after each disconnect. It returns a committed
// promotion epoch even if writing its result failed. Concurrent runs return ErrBusy.
// The host must not run a promoted store as a follower again.
func (f *Follower[T]) Run(ctx context.Context, open Open) (uint64, error) {
	if !f.running.CompareAndSwap(false, true) {
		return 0, ErrBusy
	}
	defer f.running.Store(false)
	defer func() { f.set(func(s *Status) { s.State = StateStopped }); f.observe(nil) }()
	retry := backoff.New(backoff.Config{Initial: f.c.RetryMin, Max: f.c.RetryMax}, f.c.Rand)
	for f.promoted == 0 && ctx.Err() == nil {
		got, err := f.once(ctx, open)
		if ctx.Err() != nil || f.promoted != 0 {
			break
		}
		if got {
			if errors.Is(err, ErrTooLarge) {
				f.snapshotNeeded = true
			}
			retry.Reset()
		}
		var wait time.Duration
		if errors.Is(err, ErrSchema) {
			wait = f.c.SchemaRetry
			f.set(func(s *Status) { s.State = StatePausedSchema })
		} else {
			wait = retry.Next()
			f.set(func(s *Status) { s.State = StateIdle })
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
func (f *Follower[T]) once(ctx context.Context, open Open) (bool, error) {
	pos := f.sink.Position()
	f.set(func(s *Status) { s.AppliedLSN, s.Epoch = pos.LSN, pos.Epoch })
	var after *Position
	if pos.LSN != 0 && !f.snapshotNeeded {
		if pos.LSN == math.MaxUint64 {
			return false, ErrOrder
		}
		request := pos
		after = &request
	}
	st, err := open(ctx, after)
	if err != nil {
		return false, err
	}
	closeStream := sync.OnceFunc(func() { _ = st.Close() })
	defer closeStream()
	stop := context.AfterFunc(ctx, closeStream)
	defer stop()
	f.set(func(s *Status) { s.State = StateStreaming; s.LastSeen = f.c.Clock.Now() })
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
func (r *replay[T]) seen() { r.f.set(func(s *Status) { s.LastSeen = r.f.c.Clock.Now() }) }
func (r *replay[T]) read(ctx context.Context) error {
	for {
		k, b, err := readFrame(r.rd)
		if err != nil {
			return err
		}
		if err := ctx.Err(); err != nil {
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
			if err := r.heartbeat(b); err != nil {
				return err
			}
		case handoverFrame, abortFrame:
			if err := r.f.handover(ctx, r.out, k, b, r.pos); err != nil || r.f.promoted != 0 {
				return err
			}
		}
	}
}
func (r *replay[T]) heartbeat(b []byte) error {
	var high, ms uint64
	if err := fields(b, &high, &ms); err != nil {
		return ErrMalformed
	}
	if ms > uint64(math.MaxInt64/time.Millisecond) {
		return ErrMalformed
	}
	lag := time.Duration(ms) * time.Millisecond
	r.f.set(func(s *Status) { s.PrimaryLSN, s.Lag = high, lag })
	r.f.observe(nil)
	return r.ack()
}
func (r *replay[T]) snapshot(ctx context.Context, b []byte) error {
	var schema uint64
	if err := fields(b, &schema); err != nil {
		return err
	}
	if schema != r.f.c.Schema {
		return ErrSchema
	}
	r.f.set(func(s *Status) { s.State = StateSnapshot })
	image := &imageReader{r: r.rd, h: sha256.New(), seen: r.seen}
	if err := r.f.sink.Restore(ctx, image, image.verify); err != nil {
		return err
	}
	if !image.verified {
		return ErrMalformed
	}
	r.f.snapshotNeeded = false
	r.pos = image.pos
	r.f.set(func(s *Status) { s.State = StateStreaming; s.AppliedLSN, s.Epoch = r.pos.LSN, r.pos.Epoch })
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
		h.Token = Token(b)
	} else {
		var err error
		h, err = ParseHandover(b)
		if err != nil {
			return err
		}
	}
	res, err := f.decideHandover(ctx, HandoverRequest{Handover: h, Abort: k == abortFrame}, pos)
	if err != nil {
		return err
	}
	if res.Token != h.Token || res.Outcome > OutcomeCancelled || (res.Outcome == OutcomeCommitted) != (res.NewEpoch != 0) {
		return ErrInvalid
	}
	if res.Outcome == OutcomeCommitted {
		f.promoted = res.NewEpoch
	}
	if k == abortFrame {
		return writeFrame(st, abortResultFrame, res.Append(nil))
	}
	return writeFrame(st, resultFrame, res.Append(nil))
}

func (f *Follower[T]) decideHandover(ctx context.Context, req HandoverRequest, pos Position) (Result, error) {
	if f.c.DecideHandover != nil {
		if !req.Abort {
			var cancel context.CancelFunc
			ctx, cancel = timeshim.WithTimeout(ctx, f.c.Clock, req.Timeout)
			defer cancel()
		}
		return f.c.DecideHandover(ctx, req, pos)
	}
	h := req.Handover
	fresh, err := f.c.ClaimToken(ctx, h.Token)
	if err != nil {
		return Result{}, err
	}
	if err := ctx.Err(); err != nil {
		return Result{}, err
	}
	res := Result{Token: h.Token}
	switch {
	case req.Abort:
		res.Outcome = OutcomeCancelled
	case !fresh:
		res.Outcome = OutcomeRejected
	default:
		res.Outcome, res.NewEpoch = f.promote(ctx, h, pos)
	}
	return res, nil
}

func (f *Follower[T]) promote(ctx context.Context, h Handover, pos Position) (Outcome, uint64) {
	switch {
	case f.c.Promote == nil:
		return OutcomeRejected, 0
	case pos.LSN != h.LSN:
		return OutcomeBehind, 0
	default:
		pctx, cancel := timeshim.WithTimeout(ctx, f.c.Clock, h.Timeout)
		epoch, err := f.c.Promote(pctx, h)
		cancel()
		if err != nil || epoch == 0 {
			return OutcomeFailed, 0
		}
		return OutcomeCommitted, epoch
	}
}
