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

// Subscription is an authenticated stream and its negotiated durable position.
// Close must interrupt concurrent reads and writes.
type Subscription struct {
	io.ReadWriteCloser
	// After requests commits strictly after this position, including LSN zero.
	// Nil requests an image. Keep the position immutable during Serve.
	After *Position
	// Ready optionally acknowledges admission before the transfer starts.
	Ready func() error
	// Check optionally rechecks write permission before each write and on
	// Source.Recheck; an error ends the stream with it.
	Check func() error
	// OnReject optionally reports an admission failure before Close.
	OnReject func(err error)
	// OnWriteStalled optionally resets the transport after a write exceeded
	// WriteTimeout, before Close.
	OnWriteStalled func()
}

// SourceConfig controls transfer limits and timing. Zero or negative values
// select the documented defaults.
type SourceConfig[P comparable] struct {
	// Clock drives timers and timestamps; nil selects the system clock.
	Clock timeshim.Clock
	// Schema is announced with every snapshot and record. Replaying a
	// record of another schema requires a fresh image.
	Schema uint64
	// Heartbeat is the interval between heartbeats (default 5 s).
	Heartbeat time.Duration
	// WriteTimeout bounds a single transport write (default 30 s).
	WriteTimeout time.Duration
	// MaxRecordBytes limits the encoded rows of one transaction in bytes
	// (default 64 MiB). A larger transaction makes the peer resnapshot.
	MaxRecordBytes int64
	// MaxLag returns the lag above which a peer counts as lagging; nil or
	// a nonpositive result selects 30 s. It is read on every check.
	MaxLag func() time.Duration
	// OnLag reports a peer entering (lagging true) or leaving the lagging state.
	OnLag func(peer P, lag time.Duration, lagging bool)
}

// Source serves multiple independent peers over a common commit log.
type Source[P comparable, T any] struct {
	log    *Log[T]
	export Export
	c      SourceConfig[P]
	mu     sync.Mutex
	subs   map[P]*subscription
}
type subscription struct {
	expired  func() error
	cancel   context.CancelCauseFunc
	check    func() error
	done     chan struct{}
	next     *subscription // Sole replacement waiting for done, protected by Source.mu.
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

func newSubscription(ctx context.Context, cancel context.CancelCauseFunc, check func() error) *subscription {
	return &subscription{
		expired: ctx.Err, cancel: cancel, check: check,
		done: make(chan struct{}), commands: make(chan *command, 1),
	}
}

func (s *subscription) active() bool {
	return s != nil && s.expired() == nil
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
func (src *Source[P, T]) Stop() {
	src.mu.Lock()
	defer src.mu.Unlock()
	for _, s := range src.subs {
		s.cancel(ErrClosed)
		if s.next != nil {
			s.next.cancel(ErrClosed)
		}
	}
	src.subs = nil
}

// Recheck revokes active subscriptions whose Check now fails.
func (src *Source[P, T]) Recheck() {
	src.mu.Lock()
	subs := make([]*subscription, 0, len(src.subs))
	for _, s := range src.subs {
		if s.active() {
			subs = append(subs, s)
		}
	}
	src.mu.Unlock()
	for _, s := range subs {
		if s.check != nil {
			if err := s.check(); err != nil {
				s.cancel(err)
			}
		}
	}
}

// PeerStatus is the last confirmed cursor and age of the oldest outstanding write,
// to about a second.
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
func (src *Source[P, T]) Status() []PeerStatus[P] {
	src.mu.Lock()
	defer src.mu.Unlock()
	out := make([]PeerStatus[P], 0, len(src.subs))
	for p, s := range src.subs {
		if !s.active() {
			continue
		}
		s.mu.Lock()
		out = append(out, PeerStatus[P]{p, s.acked, s.lag(src.c.Clock.Now()), s.lastAck})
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
		s.marks[n-1].lsn = lsn
		return
	}
	s.marks = append(s.marks, sendMark{lsn, now})
}
func (s *sendTimes) acked(lsn uint64) {
	if lsn >= s.last {
		s.marks = nil
		return
	}
	for len(s.marks) > 1 && s.marks[0].lsn <= lsn {
		s.marks = s.marks[1:]
	}
}
func (src *Source[P, T]) checkLag(p P, s *subscription) time.Duration {
	maxLag := defaultLag
	if src.c.MaxLag != nil {
		if d := src.c.MaxLag(); d > 0 {
			maxLag = d
		}
	}
	s.mu.Lock()
	lag := s.lag(src.c.Clock.Now())
	old := s.lagging
	flag := lag > maxLag
	s.lagging = flag
	s.mu.Unlock()
	if flag != old && src.c.OnLag != nil {
		src.c.OnLag(p, lag, flag)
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
func (src *Source[P, T]) Serve(ctx context.Context, peer P, stream Subscription) error {
	ctx, cancel := context.WithCancelCause(ctx)
	defer cancel(nil)
	sub := newSubscription(ctx, cancel, stream.Check)
	defer src.detach(peer, sub)
	closeStream := stream.closer(ctx)
	defer closeStream()
	stop := context.AfterFunc(ctx, closeStream)
	defer stop()
	timer := func() timeshim.Timer {
		return src.c.Clock.AfterFunc(src.c.WriteTimeout, func() { cancel(errWriteStalled) })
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
	if err := src.attach(ctx, peer, sub, check); err != nil {
		return stream.reject(err, timer)
	}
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
	cur, sent := src.resume(stream.After, sub)
	wg.Go(func() { cancel(src.receive(stream, peer, sub)) })
	err := src.transfer(ctx, w, peer, sub, cur, sent)
	if cause := context.Cause(ctx); cause != nil {
		return cause
	}
	return err
}
func (src *Source[P, T]) detach(peer P, sub *subscription) {
	src.mu.Lock()
	defer src.mu.Unlock()
	close(sub.done)
	current := src.subs[peer]
	switch {
	case current != nil && current.next == sub:
		current.next = nil
	case current == sub && sub.next.active():
		src.subs[peer] = sub.next
	case current == sub:
		delete(src.subs, peer)
	}
}
func (src *Source[P, T]) resume(after *Position, sub *subscription) (*Cursor[T], uint64) {
	var cur *Cursor[T]
	var sent uint64
	if after != nil {
		cur, _ = src.log.Subscribe(*after)
		if cur != nil {
			sent = after.LSN
		}
	}
	sub.mu.Lock()
	sub.acked = sent
	sub.sent.last = sent
	if cur != nil {
		sub.lastAck = src.c.Clock.Now()
	}
	sub.mu.Unlock()
	return cur, sent
}
func (s Subscription) closer(ctx context.Context) func() {
	return sync.OnceFunc(func() {
		if errors.Is(context.Cause(ctx), errWriteStalled) && s.OnWriteStalled != nil {
			s.OnWriteStalled()
		}
		_ = s.Close()
	})
}
func (s Subscription) reject(err error, timer func() timeshim.Timer) error {
	if s.OnReject != nil {
		t := timer()
		defer t.Stop()
		s.OnReject(err)
	}
	return err
}
func (src *Source[P, T]) attach(ctx context.Context, peer P, sub *subscription, check func() error) error {
	if err := check(); err != nil {
		return err
	}
	src.mu.Lock()
	if src.subs == nil {
		src.mu.Unlock()
		return ErrClosed
	}
	if err := context.Cause(ctx); err != nil {
		src.mu.Unlock()
		return err
	}
	old := src.subs[peer]
	if old == nil {
		src.subs[peer] = sub
		src.mu.Unlock()
		return nil
	}
	// Keep the original owner until detach closes done. Superseding a
	// waiter must never let the next stream bypass that owner's cleanup.
	old.cancel(ErrDisconnected)
	if old.next != nil {
		old.next.cancel(ErrDisconnected)
	}
	old.next = sub
	src.mu.Unlock()
	select {
	case <-ctx.Done():
	case <-old.done:
	}
	return context.Cause(ctx)
}
func (src *Source[P, T]) snapshot(ctx context.Context, w io.Writer, sub *subscription) (*Cursor[T], uint64, error) {
	if src.export == nil {
		return nil, 0, ErrHistory
	}
	if err := writeFrame(w, snapHead, numbers(nil, src.c.Schema)); err != nil {
		return nil, 0, err
	}
	image := &imageWriter{w: w, h: sha256.New()}
	pos, next, err := src.log.Snapshot(ctx, image, src.export)
	if err != nil {
		return nil, 0, err
	}
	if err = image.flush(); err != nil {
		return nil, 0, err
	}
	sub.mu.Lock()
	sub.sent.sent(pos.LSN, src.c.Clock.Now())
	sub.mu.Unlock()
	return next, pos.LSN, writeFrame(w, snapEnd, numbers(image.h.Sum(nil), pos.LSN, pos.Epoch, image.n))
}
func (src *Source[P, T]) transfer(ctx context.Context, w io.Writer, peer P, sub *subscription, cur *Cursor[T], sent uint64) error {
	if cur == nil {
		var err error
		cur, sent, err = src.snapshot(ctx, w, sub)
		if err != nil {
			return err
		}
	}
	timer := timeshim.NewTimer(src.c.Clock, src.c.Heartbeat)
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
			err = checkRecord(rec, src.c.Schema, src.log.codec, src.c.MaxRecordBytes)
			if errors.Is(err, ErrTooLarge) || errors.Is(err, ErrSchema) {
				cur, sent, err = src.snapshot(ctx, w, sub)
			} else if err == nil {
				sub.mu.Lock()
				sub.sent.sent(rec.LSN, src.c.Clock.Now())
				sub.mu.Unlock()
				err = writeRecord(w, rec, src.log.codec)
				sent = rec.LSN
			}
			if err != nil {
				return err
			}
		case <-timer.C:
			lag := src.checkLag(peer, sub)
			if err := writeFrame(w, heartbeat, numbers(nil, src.log.Last(), uint64(max(0, lag.Milliseconds())))); err != nil {
				return err
			}
			timer.Reset(src.c.Heartbeat)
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
func (src *Source[P, T]) receive(st io.Reader, peer P, s *subscription) error {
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
			s.lastAck = src.c.Clock.Now()
			s.mu.Unlock()
			src.checkLag(peer, s)
		case resultFrame, abortResultFrame:
			res, err := ParseResult(b)
			if err != nil {
				return err
			}
			s.mu.Lock()
			if c := s.pending; c != nil && s.armed && c.abort == (k == abortResultFrame) && c.h.Token == res.Token {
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
// Stop writes in the application before reading the LSN for h. After an error the
// peer may have been promoted: keep writes stopped until AbortHandover or the
// peer's own storage tells the outcome.
func (src *Source[P, T]) Handover(ctx context.Context, peer P, h Handover) (Result, error) {
	if h.Timeout < time.Millisecond {
		return Result{}, ErrInvalid
	}
	return src.command(ctx, peer, h, false)
}

// AbortHandover asks the current peer to void token. Disconnection leaves its outcome unknown.
func (src *Source[P, T]) AbortHandover(ctx context.Context, peer P, token Token) (Result, error) {
	return src.command(ctx, peer, Handover{Token: token}, true)
}
func (src *Source[P, T]) command(ctx context.Context, peer P, h Handover, abort bool) (Result, error) {
	if err := ctx.Err(); err != nil {
		return Result{}, err
	}
	src.mu.Lock()
	s := src.subs[peer]
	src.mu.Unlock()
	if !s.active() {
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
