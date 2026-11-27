package logreplica

import (
	"io"
	"sync"
	"time"

	"github.com/djylb/timeshim"
)

// acknowledgements coalesces consecutive durable positions. Every transport
// write, including a handover result, is serialized with the delayed ACK.
type acknowledgements struct {
	mu         sync.Mutex
	clock      timeshim.Clock
	interval   time.Duration
	writer     io.Writer
	interrupt  func()
	last       time.Time
	cursor     uint64
	timer      timeshim.Timer
	closed     bool
	generation uint64
}

func (a *acknowledgements) Write(p []byte) (int, error) {
	a.mu.Lock()
	defer a.mu.Unlock()
	return a.writer.Write(p)
}
func (a *acknowledgements) sendLocked() error {
	a.last = a.clock.Now()
	return writeFrame(a.writer, ackFrame, numbers(nil, a.cursor))
}
func (a *acknowledgements) update(lsn uint64, immediate bool) error {
	a.mu.Lock()
	defer a.mu.Unlock()
	a.cursor = lsn
	remaining := a.interval - a.clock.Now().Sub(a.last)
	if immediate || a.last.IsZero() || remaining <= 0 {
		if a.timer != nil {
			a.timer.Stop()
			a.generation++
			a.timer = nil
		}
		return a.sendLocked()
	}
	if a.timer == nil {
		generation := a.generation
		a.timer = a.clock.AfterFunc(remaining, func() {
			a.mu.Lock()
			defer a.mu.Unlock()
			// A heartbeat may already have sent this cursor while the timer waited.
			if a.closed || a.generation != generation || a.timer == nil {
				return
			}
			a.timer = nil
			if err := a.sendLocked(); err != nil {
				a.interrupt()
			}
		})
	}
	return nil
}
func (a *acknowledgements) close() {
	a.mu.Lock()
	defer a.mu.Unlock()
	a.closed = true
	if a.timer != nil {
		a.timer.Stop()
	}
}
