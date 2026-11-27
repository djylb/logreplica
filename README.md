# logreplica

Replicate a transactional service over an ordered, full-duplex stream. A source publishes committed row after-images into a bounded in-memory log. A follower starts from a consistent snapshot, applies complete transactions in order, and reconnects using its durable cursor. The transport and storage engine are application supplied.

## Minimal example

Once a transaction has committed, publish its immutable rows and cursor.

```go
log := logreplica.NewLog(logreplica.BytesCodec{}, logreplica.LogConfig{})
defer log.Close()

err := log.Append(logreplica.Record[[]byte]{
    LSN: 1, Rows: [][]byte{[]byte("blue")},
})
if err != nil {
    return err
}
cursor, err := log.Subscribe(0)
if err != nil {
    return err
}
record, err := cursor.Next(ctx)
if err != nil {
    return err
}
fmt.Println(record.LSN, string(record.Rows[0])) // 1 blue
```

For replication, connect the same log to an exporter and the replica to a transactional sink. The runnable [counter example](example_test.go) includes both storage methods, an in-memory transport, snapshot-to-log transfer, and a promotion barrier.

```go
source := logreplica.NewSource(log, export, logreplica.SourceConfig[string]{})
// On admission of an authenticated connection, on the source:
err := source.Serve(ctx, peer, logreplica.Subscription{
    ReadWriteCloser: conn, From: requestedLSN,
})

// On the other service:
follower := logreplica.NewFollower(sink, logreplica.BytesCodec{}, logreplica.FollowerConfig{})
epoch, err := follower.Run(ctx, open)
```

## Storage and transport contracts

- **Commit log.** Construct the log with the last durable LSN. Publish the next consecutive LSN after each commit. Published rows, including nested byte slices, are immutable. A cursor reads strictly *after* the position passed to `Subscribe`. The default budget is 64 MiB of encoded rows and per-transaction overhead. Oversized commits advance the cursor and evict history. Use `Reset` on a change of lineage and `Close` on shutdown.
- **Snapshot.** `Export` writes bytes and obtains their LSN and epoch within one consistent read transaction. `Log.Snapshot` pins the intervening commits up to twice the byte budget. Eviction invalidates the transfer. The source sends a streaming SHA-256 checksum, byte count, LSN and epoch. The sink decodes into a private write transaction, calls `verify(decodedPosition)`, and commits only on success. On any error, roll back. Verification checks the trailer and reconciles the position embedded in the image. The application also checks its dataset identity before commit.
- **Replay.** Supply a self-delimiting row codec or use `BytesCodec`. Each batch contains whole, consecutive transactions. In `Apply`, check the predecessor against storage, then commit all row changes and the new position atomically. `Position` reads that durable position on every connection attempt. An interrupted fragment is discarded. A transaction that exceeds the transfer limit falls back to a snapshot. A single row too large for a frame takes the same path.
- **Connection.** `Open(ctx, from)` establishes a stream and conveys `from` to the source as part of the application handshake. Zero requests an image. Otherwise `from` is the next required LSN. Return `ErrSchema` when negotiation finds incompatible row encodings. `Subscription.Ready` and `OnReject` can complete a request/reply handshake. `Check` is optional and can run concurrently with an application-triggered `Recheck`. Closing the stream must unblock reads and writes. Callbacks must honor cancellation.
- **Progress.** `Source.Status` reports confirmed LSN, last ACK time, and the age of the earliest unacknowledged transmission (one-second resolution). `OnLag` reports threshold crossings. `Follower.Status` reports durable progress and the last heartbeat. `OnStatus` receives heartbeat, retry and stop notifications. Each peer has one active source stream. Replacement joins the old stream before admitting the next.
- **Handover.** Fence writes in the source application and capture the final committed LSN. Call `Handover` with that barrier, a unique attempt token, target epoch and a `Timeout` of at least one millisecond for `Promote`. The result carries a fixed `Outcome`; `Outcome.Err` maps refusals to `ErrRejected`, `ErrBehind`, `ErrFailed` or `ErrCancelled` for `errors.Is`. The follower flushes transactions, checks the barrier, and asks `Promote` for a durable decision. A successful callback returns the committed epoch. Even if the result write fails, `Run` returns that epoch and the follower stops. A source disconnect or timeout leaves the outcome unknown. The application must keep its fence until it resolves the outcome. `AbortHandover` on a reconnected follower voids the token and returns its outcome. Set `ClaimToken` to an atomic, durable first-use operation to preserve token decisions across process restarts. The default tracks claims in memory. A failed claim ends the stream with an unknown outcome. Persist fencing and role changes in the host, and prevent a promoted service from reopening as a follower.

## Configuration

| Setting | Default |
| --- | --- |
| Row schema identifier | 0 |
| Maximum frame length including kind | 1 MiB |
| Snapshot chunk | 256 KiB |
| Encoded transaction limit | 64 MiB |
| Maximum replay batch | 100 transactions |
| Heartbeat / lag threshold | 5 s / 30 s |
| Write timeout | 30 s |
| Record ACK interval | 200 ms, with immediate snapshot and heartbeat ACKs |
| Reconnect delay | 1 s, doubling to 1 min, with ±20% jitter |
| Incompatible schema retry | 5 min |

The frame format is portable across operating systems and machine byte orders. Source and follower configs accept an injected clock. The follower accepts a jitter function for retry delays. Handover outcome codes are fixed by the protocol; map them to host reasons in the application. Methods returning sentinel errors support `errors.Is`; invalid arguments return `ErrInvalid`. The process restart test exercises a persisted replica over ordinary pipes.
