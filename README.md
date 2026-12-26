# logreplica

**Keep a hot standby of a service that has its own store: copy a snapshot, then
follow every commit, and hand over without losing one.**

Suppose your service keeps its state in an embedded database or in memory and
runs as one process. If that machine is gone, so is the service. With this
library, a second process holds the same data and can take over.

Use it when

- the state lives in a store that cannot replicate itself;
- the standby must continue where it stopped after a short outage, instead of
  copying everything again;
- you want to move the service to another machine with a planned switch.

It is not a consensus system. There is one writer, and it does not decide by
itself that the primary is dead: that and keeping the old primary from writing
are up to you. If your database has replication built in, use that.

Compared with copying the database file now and then:

- **Whole transactions, in order.** Each one is applied together with its
  position, so a crash of the standby leaves no gap and no half commit.
- **Snapshot and log fit together.** Commits made during the snapshot are kept
  and sent after it. A checksum covers the image.
- **Bounded memory.** The primary keeps the last 64 MiB of commits. A standby
  that fell further behind gets a new snapshot by itself.
- **A switch with a definite answer.** The standby is promoted only when it has
  the exact last commit.
- **Your transport and your storage.** Any ordered two-way stream will do, for
  example TLS over TCP.

```sh
go get github.com/djylb/logreplica
```

Requires Go 1.27.

## Example

You supply three things: `export` writes a snapshot of the store, `sink` stores
what arrives, and `open` connects to the primary and tells it the position the
standby has.

```go
type primary struct {
	log    *logreplica.Log[[]byte]
	source *logreplica.Source[string, []byte]
}

// newPrimary starts at the last position in the database.
func newPrimary(last logreplica.Position, export logreplica.Export) *primary {
	log := logreplica.NewLog(logreplica.BytesCodec{}, logreplica.LogConfig{Last: last.LSN, Epoch: last.Epoch})
	return &primary{log, logreplica.NewSource(log, export, logreplica.SourceConfig[string]{})}
}

// committed publishes the changed rows of a transaction right after its commit.
func (p *primary) committed(pos logreplica.Position, rows [][]byte) error {
	return p.log.Append(logreplica.Record[[]byte]{LSN: pos.LSN, Epoch: pos.Epoch, Rows: rows})
}

// serve feeds one standby until its connection ends.
func (p *primary) serve(ctx context.Context, name string, conn io.ReadWriteCloser, after *logreplica.Position) error {
	return p.source.Serve(ctx, name, logreplica.Subscription{ReadWriteCloser: conn, After: after})
}

// standby keeps sink up to date and connects again after every failure.
func standby(ctx context.Context, sink logreplica.Sink[[]byte], open logreplica.Open) error {
	follower := logreplica.NewFollower(sink, logreplica.BytesCodec{}, logreplica.FollowerConfig{})
	_, err := follower.Run(ctx, open)
	return err
}
```

An LSN is the number of a commit, counted without gaps. The
[runnable example](example_test.go) has a small store with `export` and `sink`,
and a handover.

## Good to know

- Store the position in the same transaction as the data, on both sides.
- Send rows as they are after the commit, not the statements that made them, and
  do not change them once published.
- The epoch counts changes of the primary. Raise it with every promotion, so
  that a standby notices a different history.
- Before a handover, stop writes and pass the last LSN. If the connection breaks
  meanwhile, the outcome is unknown: keep writes stopped until you know it.
- The stream is neither encrypted nor authenticated by the library.

See the [API reference](https://pkg.go.dev/github.com/djylb/logreplica) for the
rest.

## License

[Apache-2.0](LICENSE)
