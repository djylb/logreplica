package logreplica

import (
	"bufio"
	"context"
	"crypto/sha256"
	"errors"
	"fmt"
	"io"
	"sync"
	"time"

	"github.com/djylb/timeshim"
)

// Subscription is an authenticated stream and its negotiated start LSN (zero
// requests an image). Ready optionally acknowledges admission. Check optionally
// rechecks write permission. Close must interrupt concurrent reads and writes.
type Subscription struct {
	io.ReadWriteCloser
	From         uint64
	Ready        func() error
	Reject       func(error) // optionally reports admission failure before Close
	WriteStalled func()      // optionally resets a transport write before Close
	Check        func() error
}

// SourceConfig controls transfer limits and timing. Zero selects a 5 s
// heartbeat, a 30 s write timeout and a 64 MiB encoded transaction limit.
type SourceConfig[P comparable] struct {
	Schema                  uint64
	Clock                   timeshim.Clock
	Heartbeat, WriteTimeout time.Duration
	MaxRecordBytes          int64
	MaxLag                  func() time.Duration
	LagChanged              func(peer P, lag time.Duration, lagging bool)
}

// Source serves multiple independent peers over a common commit log.
type Source[P comparable, T any] struct {
	log     *Log[T]
	export  Export
	c       SourceConfig[P]
	mu      sync.Mutex
	subs    map[P]*subscription
	stopped bool
}
type subscription struct {
	cancel   context.CancelCauseFunc
	check    func() error
	done     chan struct{}
	commands chan *command
	mu       sync.Mutex
	pending  *command
	acked    uint64
	lastAck  time.Time
	sent     sendTimes
	lagging  bool
	armed    bool
}
type command struct {
	h       Handover
	abort   bool
	expired func() error
	result  chan Result
}

func newSubscription(cancel context.CancelCauseFunc, check func() error) *subscription {
	return &subscription{cancel: cancel, check: check, done: make(chan struct{}), commands: make(chan *command, 1)}
}

// NewSource connects bounded history to its consistent image exporter.
func NewSource[P comparable, T any](log *Log[T], export Export, c SourceConfig[P]) *Source[P, T] {
	c.Clock = timeshim.Or(c.Clock)
	if c.Heartbeat <= 0 {
		c.Heartbeat = defaultHeartbeat
	}
	if c.WriteTimeout <= 0 {
		c.WriteTimeout = defaultWriteTimeout
	}
	if c.MaxRecordBytes <= 0 {
		c.MaxRecordBytes = defaultBudget
	}
	return &Source[P, T]{log: log, export: export, c: c, subs: make(map[P]*subscription)}
}

// Stop cancels all active streams and permanently closes admission.
func (r *Source[P, T]) Stop() {
	r.mu.Lock()
	defer r.mu.Unlock()
	r.stopped = true
	for _, s := range r.subs {
		s.cancel(ErrClosed)
	}
	r.subs = nil
}

// Recheck revokes active subscriptions whose Check now fails.
func (r *Source[P, T]) Recheck() {
	r.mu.Lock()
	subs := make([]*subscription, 0, len(r.subs))
	for _, s := range r.subs {
		subs = append(subs, s)
	}
	r.mu.Unlock()
	for _, s := range subs {
		if s.check != nil {
			if err := s.check(); err != nil {
				s.cancel(err)
			}
		}
	}
}

// PeerStatus is the last confirmed cursor and age of the oldest outstanding write.
type PeerStatus[P comparable] struct {
	Peer    P
	Acked   uint64
	Lag     time.Duration
	LastAck time.Time
}

func (s *subscription) lag(now time.Time) time.Duration {
	if len(s.sent.marks) == 0 {
		return 0
	}
	return max(0, now.Sub(s.sent.marks[0].at))
}

// Status lists the active peers and their last acknowledgements.
func (r *Source[P, T]) Status() []PeerStatus[P] {
	r.mu.Lock()
	defer r.mu.Unlock()
	out := make([]PeerStatus[P], 0, len(r.subs))
	for p, s := range r.subs {
		s.mu.Lock()
		out = append(out, PeerStatus[P]{p, s.acked, s.lag(r.c.Clock.Now()), s.lastAck})
		s.mu.Unlock()
	}
	return out
}

type sendMark struct {
	lsn uint64
	at  time.Time
}
type sendTimes struct {
	marks []sendMark
	last  uint64
}

func (s *sendTimes) sent(lsn uint64, now time.Time) {
	s.last = lsn
	if n := len(s.marks); n > 0 && now.Sub(s.marks[n-1].at) < time.Second {
		return
	}
	s.marks = append(s.marks, sendMark{lsn, now})
}
func (s *sendTimes) acked(lsn uint64) {
	if lsn >= s.last {
		s.marks = nil
		return
	}
	for len(s.marks) > 1 && s.marks[1].lsn <= lsn+1 {
		s.marks = s.marks[1:]
	}
}
func (r *Source[P, T]) checkLag(p P, s *subscription) time.Duration {
	maxLag := defaultLag
	if r.c.MaxLag != nil {
		if d := r.c.MaxLag(); d > 0 {
			maxLag = d
		}
	}
	s.mu.Lock()
	lag := s.lag(r.c.Clock.Now())
	old := s.lagging
	flag := lag > maxLag
	s.lagging = flag
	s.mu.Unlock()
	if flag != old && r.c.LagChanged != nil {
		r.c.LagChanged(p, lag, flag)
	}
	return lag
}

// Keep transport write timeouts distinguishable from caller deadlines.
var errWriteStalled = fmt.Errorf("logreplica: write stalled: %w", context.DeadlineExceeded)

type checkedWriter struct {
	w      io.Writer
	before func() error
	timer  func() timeshim.Timer
}

func (w checkedWriter) Write(b []byte) (int, error) {
	if err := w.before(); err != nil {
		return 0, err
	}
	t := w.timer()
	defer t.Stop()
	return w.w.Write(b)
}

// Serve owns stream until return. A new stream for a peer cancels and joins its predecessor.
func (r *Source[P, T]) Serve(ctx context.Context, peer P, stream Subscription) error {
	ctx, cancel := context.WithCancelCause(ctx)
	defer cancel(nil)
	closeStream := stream.closer(ctx)
	defer closeStream()
	stop := context.AfterFunc(ctx, closeStream)
	defer stop()
	sub := newSubscription(cancel, stream.Check)
	defer close(sub.done)
	timer := func() timeshim.Timer {
		return r.c.Clock.AfterFunc(r.c.WriteTimeout, func() { cancel(errWriteStalled) })
	}
	check := func() error {
		if err := context.Cause(ctx); err != nil {
			return err
		}
		if stream.Check != nil {
			return stream.Check()
		}
		return nil
	}
	if err := r.attach(peer, sub, check); err != nil {
		return stream.reject(err, timer)
	}
	defer r.detach(peer, sub)
	if err := check(); err != nil {
		return stream.reject(err, timer)
	}
	if stream.Ready != nil {
		t := timer()
		err := stream.Ready()
		t.Stop()
		if err != nil {
			return err
		}
	}
	var wg sync.WaitGroup
	defer func() { cancel(nil); closeStream(); wg.Wait() }()
	w := checkedWriter{stream, check, timer}
	cur, sent := r.resume(stream.From, sub)
	wg.Go(func() { cancel(r.receive(stream, peer, sub)) })
	err := r.transfer(ctx, w, peer, sub, cur, sent)
	if cause := context.Cause(ctx); cause != nil {
		return cause
	}
	return err
}
func (r *Source[P, T]) detach(peer P, sub *subscription) {
	r.mu.Lock()
	defer r.mu.Unlock()
	if r.subs[peer] == sub {
		delete(r.subs, peer)
	}
}
func (r *Source[P, T]) resume(from uint64, sub *subscription) (*Cursor[T], uint64) {
	var cur *Cursor[T]
	var sent uint64
	if from > 0 {
		cur, _ = r.log.Subscribe(from - 1)
		if cur != nil {
			sent = from - 1
		}
	}
	sub.mu.Lock()
	sub.acked = sent
	sub.sent.last = sent
	if from > 0 && cur != nil {
		sub.lastAck = r.c.Clock.Now()
	}
	sub.mu.Unlock()
	return cur, sent
}
func (s Subscription) closer(ctx context.Context) func() {
	return sync.OnceFunc(func() {
		if errors.Is(context.Cause(ctx), errWriteStalled) && s.WriteStalled != nil {
			s.WriteStalled()
		}
		_ = s.Close()
	})
}
func (s Subscription) reject(err error, timer func() timeshim.Timer) error {
	if s.Reject != nil {
		t := timer()
		defer t.Stop()
		s.Reject(err)
	}
	return err
}
func (r *Source[P, T]) attach(peer P, sub *subscription, check func() error) error {
	if err := check(); err != nil {
		return err
	}
	r.mu.Lock()
	if r.stopped {
		r.mu.Unlock()
		return ErrClosed
	}
	old := r.subs[peer]
	r.subs[peer] = sub
	r.mu.Unlock()
	if old != nil {
		old.cancel(ErrDisconnected)
		<-old.done
	}
	return nil
}
func (r *Source[P, T]) snapshot(ctx context.Context, w io.Writer, sub *subscription) (*Cursor[T], uint64, error) {
	if r.export == nil {
		return nil, 0, ErrHistory
	}
	if err := writeFrame(w, snapHead, numbers(nil, r.c.Schema)); err != nil {
		return nil, 0, err
	}
	image := &imageWriter{w: w, h: sha256.New()}
	pos, next, err := r.log.Snapshot(ctx, image, r.export)
	if err != nil {
		return nil, 0, err
	}
	if err = image.flush(); err != nil {
		return nil, 0, err
	}
	sub.mu.Lock()
	sub.sent.sent(pos.LSN, r.c.Clock.Now())
	sub.mu.Unlock()
	return next, pos.LSN, writeFrame(w, snapEnd, numbers(image.h.Sum(nil), pos.LSN, pos.Epoch, image.n))
}
func (r *Source[P, T]) transfer(ctx context.Context, w io.Writer, peer P, sub *subscription, cur *Cursor[T], sent uint64) error {
	if cur == nil {
		var err error
		cur, sent, err = r.snapshot(ctx, w, sub)
		if err != nil {
			return err
		}
	}
	timer := timeshim.NewTimer(r.c.Clock, r.c.Heartbeat)
	defer timer.Stop()
	var pending *command
	for {
		if pending != nil && (pending.abort || sent >= pending.h.LSN) {
			if err := sub.sendCommand(w, pending); err != nil {
				return err
			}
			pending = nil
		}
		select {
		case <-ctx.Done():
			return context.Cause(ctx)
		case c := <-sub.commands:
			pending = c
		case <-cur.ready():
			rec, err := cur.Next(ctx)
			if err != nil {
				return err
			}
			sub.mu.Lock()
			sub.sent.sent(rec.LSN, r.c.Clock.Now())
			sub.mu.Unlock()
			err = writeRecord(w, rec, r.log.codec, r.c.MaxRecordBytes)
			if errors.Is(err, ErrTooLarge) {
				cur, sent, err = r.snapshot(ctx, w, sub)
			} else {
				sent = rec.LSN
			}
			if err != nil {
				return err
			}
		case <-timer.C:
			lag := r.checkLag(peer, sub)
			if err := writeFrame(w, heartbeat, numbers(nil, r.log.Last(), uint64(max(0, lag.Milliseconds())))); err != nil {
				return err
			}
			timer.Reset(r.c.Heartbeat)
		}
	}
}
func (s *subscription) sendCommand(w io.Writer, c *command) error {
	s.mu.Lock()
	active := s.pending == c && c.expired() == nil
	if active {
		s.armed = true
	}
	s.mu.Unlock()
	if !active {
		return nil
	}
	if c.abort {
		return writeFrame(w, abortFrame, c.h.Token[:])
	}
	return writeFrame(w, handoverFrame, c.h.Append(nil))
}
func (r *Source[P, T]) receive(st io.Reader, peer P, s *subscription) error {
	rd := bufio.NewReader(st)
	for {
		k, b, err := readFrame(rd)
		if err != nil {
			return err
		}
		switch k {
		case ackFrame:
			var l uint64
			if err := fields(b, &l); err != nil {
				return err
			}
			s.mu.Lock()
			if l > s.sent.last || l < s.acked {
				s.mu.Unlock()
				return ErrOrder
			}
			s.acked = l
			s.sent.acked(l)
			s.lastAck = r.c.Clock.Now()
			s.mu.Unlock()
			r.checkLag(peer, s)
		case resultFrame:
			res, err := ParseResult(b)
			if err != nil {
				return err
			}
			s.mu.Lock()
			if c := s.pending; c != nil && s.armed && c.h.Token == res.Token {
				if res.Code == 0 && res.NewEpoch == 0 {
					s.mu.Unlock()
					return ErrMalformed
				}
				select {
				case c.result <- res:
				default:
				}
			}
			s.mu.Unlock()
		}
	}
}

// Handover waits until the barrier was sent and returns the matching outcome.
func (r *Source[P, T]) Handover(ctx context.Context, peer P, h Handover) (Result, error) {
	if h.Deadline < time.Millisecond {
		return Result{}, ErrMalformed
	}
	return r.command(ctx, peer, h, false)
}

// AbortHandover asks the current peer to void token. Disconnection leaves its outcome unknown.
func (r *Source[P, T]) AbortHandover(ctx context.Context, peer P, token [16]byte) (Result, error) {
	return r.command(ctx, peer, Handover{Token: token}, true)
}
func (r *Source[P, T]) command(ctx context.Context, peer P, h Handover, abort bool) (Result, error) {
	if err := ctx.Err(); err != nil {
		return Result{}, err
	}
	r.mu.Lock()
	s := r.subs[peer]
	r.mu.Unlock()
	if s == nil {
		return Result{}, ErrDisconnected
	}
	c := command{h: h, expired: ctx.Err, abort: abort, result: make(chan Result, 1)}
	s.mu.Lock()
	if s.pending != nil {
		s.mu.Unlock()
		return Result{}, ErrBusy
	}
	s.armed = false
	s.pending = &c
	s.mu.Unlock()
	defer func() { s.mu.Lock(); s.pending = nil; s.mu.Unlock() }()
	select {
	case s.commands <- &c:
	case <-s.done:
		return Result{}, ErrDisconnected
	case <-ctx.Done():
		return Result{}, ctx.Err()
	}
	select {
	case res := <-c.result:
		return res, nil
	case <-s.done:
		select {
		case res := <-c.result:
			return res, nil
		default:
			return Result{}, ErrDisconnected
		}
	case <-ctx.Done():
		return Result{}, ctx.Err()
	}
}
