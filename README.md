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
cursor, err := log.Subscribe(logreplica.Position{})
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
    ReadWriteCloser: conn, After: requestedPosition,
})

// On the other service:
follower := logreplica.NewFollower(sink, logreplica.BytesCodec{}, logreplica.FollowerConfig{})
epoch, err := follower.Run(ctx, open)
```

## Storage and transport contracts

- **Commit log.** Restore both the durable LSN and its epoch in `LogConfig.Last` and `LogConfig.Epoch` on every restart. Zero is a valid initial epoch. Publish the next consecutive LSN after each commit. Published rows, including nested byte slices, are immutable. A cursor reads strictly *after* the position passed to `Subscribe`. The default budget is 64 MiB of encoded rows and per-transaction overhead. Oversized commits advance the cursor and evict history. Use `log.Reset(logreplica.Position{LSN: last, Epoch: epoch})` on a change of lineage and check its error. A reset requires a strictly greater epoch. Use `Append` for a continuous history with a nondecreasing epoch. Use `Skip` when commits of the same lineage cannot be appended; lagging followers then receive a snapshot. `Position` returns the newest published position. Use `Close` on shutdown.
- **Snapshot.** `Export` writes bytes and obtains their LSN and epoch within one consistent read transaction. `Log.Snapshot` pins the intervening commits up to twice the byte budget. A broken pin or a mismatch between the image epoch and the log at its LSN invalidates the transfer. The source sends a streaming SHA-256 checksum, byte count, LSN and epoch. The sink decodes into a private write transaction, calls `verify(decodedPosition)`, and commits only on success. On any error, roll back. Verification checks the trailer and reconciles the position embedded in the image. The application also checks its dataset identity before commit.
- **Replay.** Supply a self-delimiting row codec or use `BytesCodec`. Each batch contains whole, consecutive transactions. In `Apply`, check the predecessor against storage, then commit all row changes and the new position atomically. `Position` reads that durable position on every connection attempt. An interrupted fragment is discarded. A transaction that exceeds the transfer limit falls back to a snapshot. A single row too large for a frame and historical records with a different schema take the same path. Set Record.Schema to the schema used when encoding that record.
- **Connection.** `Open(ctx, after *Position)` conveys the entire durable position unchanged to `Subscription.After` in the application handshake. A nil pointer requests an image. A position requests commits strictly after its LSN. Direct subscribers can use an explicit zero LSN for a known empty history. The built-in follower requests an image for LSN zero because the store may be uninitialized. The source checks the epoch at the requested LSN, allowing continuous replay across later epoch changes. Missing history or a mismatched predecessor epoch forces a snapshot. An interrupted image requested after an oversized record is retried until restore succeeds. Return `ErrSchema` when negotiation finds incompatible row encodings. `Subscription.Ready` and `OnReject` can complete a request/reply handshake. `Check` is optional and can run concurrently with an application-triggered `Recheck`. Closing the stream must unblock reads and writes. Callbacks must honor cancellation.
- **Progress.** `Source.Status` reports confirmed LSN, last ACK time, and the age of the earliest unacknowledged transmission (one-second resolution). `OnLag` reports threshold crossings. `Follower.Status` reports durable progress and the last heartbeat. `OnStatus` receives heartbeat, retry and stop notifications. Each peer has one active source stream. Replacement joins the old stream before admitting the next.
- **Handover.** Fence writes in the source application and capture the final committed LSN. Call `Handover` with that barrier, a unique attempt token, target epoch and a `Timeout` of at least one millisecond. By default the follower flushes transactions, claims the token, then checks the barrier before calling `Promote` on a fresh HANDOVER. ABORT claims the token and answers `OutcomeCancelled` on any successful claim call, including repeated use. The default remembers claims in memory. A custom `ClaimToken` can persist first use. A claim error ends the stream. The result carries a fixed `Outcome`. Its `Err` method maps refusals to `ErrRejected`, `ErrBehind`, `ErrFailed` or `ErrCancelled` for `errors.Is`.
- **Durable handover decisions.** Set `FollowerConfig.DecideHandover` to resolve HANDOVER and ABORT in application storage. Use the token and application identity to look up the original attempt. ABORT carries only the token. Its reply uses frame kind 18, distinct from the HANDOVER reply (17), so a delayed HANDOVER reply cannot answer ABORT. Check the stored facts before making a new decision, so a repeated HANDOVER or a late ABORT can return the original committed epoch. For a new HANDOVER, check the durable position against the barrier and persist the role change and decision atomically. For ABORT, return cancellation only once the attempt is durably void. Return an error if storage leaves the decision uncertain. The source must keep its fence while the outcome is unknown. On a committed result, `Run` stops and returns the epoch even if writing the reply fails. The host owns fencing and prevents a promoted service from reopening as a follower.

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
