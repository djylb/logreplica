package logreplica_test

import (
	"context"
	"encoding/binary"
	"errors"
	"fmt"
	"io"
	"net"
	"time"

	"github.com/djylb/logreplica"
)

func ExampleLog() {
	log := logreplica.NewLog(logreplica.BytesCodec{}, logreplica.LogConfig{Budget: 4096})
	defer log.Close()
	if err := log.Append(logreplica.Record[[]byte]{LSN: 1, Rows: [][]byte{[]byte("blue")}}); err != nil {
		panic(err)
	}
	cursor, err := log.Subscribe(logreplica.Position{})
	if err != nil {
		panic(err)
	}
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	rec, err := cursor.Next(ctx)
	if err != nil {
		panic(err)
	}
	fmt.Printf("%d %s\n", rec.LSN, rec.Rows[0])
	// Output: 1 blue
}

// counter stores the value and its cursor together. Only the follower accesses it.
type counter struct{ lsn, value uint64 }

func (c *counter) Position() logreplica.Position { return logreplica.Position{LSN: c.lsn} }
func (c *counter) Restore(_ context.Context, image io.Reader, verify func(logreplica.Position) error) error {
	var next [2]uint64
	if err := binary.Read(image, binary.BigEndian, &next); err != nil {
		return err
	}
	if err := verify(logreplica.Position{LSN: next[0]}); err != nil {
		return err
	}
	*c = counter{next[0], next[1]}
	return nil
}
func (c *counter) Apply(_ context.Context, recs []logreplica.Record[[]byte]) error {
	next := *c
	for _, rec := range recs {
		if rec.LSN != next.lsn+1 {
			return logreplica.ErrOrder
		}
		for _, row := range rec.Rows {
			if len(row) != 1 {
				return logreplica.ErrMalformed
			}
			next.value += uint64(row[0])
		}
		next.lsn = rec.LSN
	}
	*c = next
	return nil
}

func Example() {
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	log := logreplica.NewLog(logreplica.BytesCodec{}, logreplica.LogConfig{Last: 1})
	defer log.Close()
	source := logreplica.NewSource(log, func(_ context.Context, w io.Writer) (logreplica.Position, error) {
		return logreplica.Position{LSN: 1}, binary.Write(w, binary.BigEndian, [2]uint64{1, 40})
	}, logreplica.SourceConfig[string]{})
	replica := new(counter)
	follower := logreplica.NewFollower(replica, logreplica.BytesCodec{}, logreplica.FollowerConfig{
		Promote: func(_ context.Context, h logreplica.Handover) (uint64, error) { return h.Epoch, nil },
	})
	ready := make(chan struct{})
	finished := make(chan error, 1)
	served := make(chan error, 1)
	go func() {
		_, err := follower.Run(ctx, func(ctx context.Context, after *logreplica.Position) (io.ReadWriteCloser, error) {
			a, b := net.Pipe()
			go func() {
				served <- source.Serve(ctx, "backup", logreplica.Subscription{ReadWriteCloser: a, After: after, Ready: func() error { close(ready); return nil }})
			}()
			return b, nil
		})
		finished <- err
	}()
	<-ready
	if err := log.Append(logreplica.Record[[]byte]{LSN: 2, Rows: [][]byte{{2}}}); err != nil {
		panic(err)
	}
	_, err := source.Handover(ctx, "backup", logreplica.Handover{LSN: 2, Epoch: 1, Timeout: time.Second, Token: logreplica.Token{1}})
	if err != nil {
		panic(err)
	}
	if err := <-finished; err != nil {
		panic(err)
	}
	if serveErr := <-served; !errors.Is(serveErr, io.EOF) {
		panic(serveErr)
	}
	fmt.Printf("replicated %d at LSN %d\n", replica.value, replica.lsn)
	// Output: replicated 42 at LSN 2
}
