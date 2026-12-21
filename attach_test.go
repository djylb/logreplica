package logreplica

import (
	"bufio"
	"context"
	"errors"
	"io"
	"net"
	"testing"
	"testing/synctest"
)

func startAttach(ctx context.Context, t *testing.T, src *Source[string, []byte], sub Subscription) (net.Conn, <-chan error) {
	t.Helper()
	a, b := net.Pipe()
	t.Cleanup(func() { _ = b.Close() })
	sub.ReadWriteCloser = a
	done := make(chan error, 1)
	go func() { done <- src.Serve(ctx, "peer", sub) }()
	synctest.Wait()
	return b, done
}

// Hold the exporter in cleanup even after the old stream has been canceled.
func holdPredecessor(t *testing.T) (*Source[string, []byte], func()) {
	t.Helper()
	release := make(chan struct{})
	draining := false
	src := NewSource(NewLog(BytesCodec{}, LogConfig{Last: 3}), func(ctx context.Context, _ io.Writer) (Position, error) {
		<-ctx.Done()
		draining = true
		<-release
		return Position{}, context.Cause(ctx)
	}, SourceConfig[string]{})
	t.Cleanup(src.Stop)
	old, done := startAttach(t.Context(), t, src, Subscription{})
	if k, _, err := readFrame(bufio.NewReader(old)); err != nil || k != snapHead {
		t.Fatal(k, err)
	}
	synctest.Wait()
	return src, func() {
		if !draining {
			t.Error("replacement did not cancel predecessor")
		}
		close(release)
		synctest.Wait()
		if err := <-done; !errors.Is(err, ErrDisconnected) {
			t.Fatal(err)
		}
	}
}

func TestAttachWaitingForPredecessor(t *testing.T) {
	for _, action := range []string{"cancel", "stop"} {
		t.Run(action, func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				src, release := holdPredecessor(t)
				ctx, cancel := context.WithCancelCause(t.Context())
				defer cancel(nil)
				checks := 0
				_, done := startAttach(ctx, t, src, Subscription{
					After: &Position{LSN: 3},
					Check: func() error { checks++; return nil },
					Ready: func() error { t.Error("abandoned stream admitted"); return nil },
				})
				if st := src.Status(); len(st) != 0 {
					t.Errorf("subscription visible during replacement: %v", st)
				}
				src.Recheck()
				if checks != 1 {
					t.Errorf("waiting stream received %d checks", checks)
				}
				checkDisconnected(t, src)

				want := io.ErrClosedPipe
				if action == "stop" {
					want = ErrClosed
					src.Stop()
				} else {
					cancel(want)
				}
				synctest.Wait()
				select {
				case err := <-done:
					if !errors.Is(err, want) {
						t.Errorf("Serve returned %v, want %v", err, want)
					}
				default:
					t.Errorf("Serve still blocked after %s", action)
				}
				release()
				if st := src.Status(); len(st) != 0 {
					t.Fatal("abandoned stream published after predecessor exited", st)
				}
			})
		})
	}
}

func TestAttachConcurrentReplacement(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		src, release := holdPredecessor(t)
		// Delay cleanup of the superseded waiter until the winner is serving.
		cleanup := make(chan struct{})
		var rejected error
		_, loser := startAttach(t.Context(), t, src, Subscription{
			After:    &Position{LSN: 3},
			Ready:    func() error { t.Error("superseded stream admitted"); return nil },
			OnReject: func(err error) { rejected = err; <-cleanup },
		})
		ready := false
		_, winner := startAttach(t.Context(), t, src, Subscription{
			After: &Position{LSN: 3}, Ready: func() error { ready = true; return nil },
		})
		if !errors.Is(rejected, ErrDisconnected) || ready {
			t.Errorf("before predecessor exit: rejection %v, ready %v", rejected, ready)
		}
		release()
		if !ready {
			t.Error("latest stream not admitted after predecessor exited")
		}
		close(cleanup)
		synctest.Wait()
		if err := <-loser; !errors.Is(err, ErrDisconnected) {
			t.Fatal(err)
		}
		if st := src.Status(); len(st) != 1 || st[0].Acked != 3 {
			t.Fatal("latest replacement lost", st)
		}
		src.Stop()
		if err := <-winner; !errors.Is(err, ErrClosed) {
			t.Fatal(err)
		}
	})
}

func checkDisconnected(t *testing.T, src *Source[string, []byte]) {
	t.Helper()
	ctx, cancel := context.WithCancel(t.Context())
	done := make(chan error, 1)
	go func() {
		_, err := src.AbortHandover(ctx, "peer", Token{1})
		done <- err
	}()
	synctest.Wait()
	cancel()
	if err := <-done; !errors.Is(err, ErrDisconnected) {
		t.Errorf("command during replacement returned %v", err)
	}
}
