# #10 — multi-stream batch append: design (for review)

Tracked in [ReactiveDomain/StreamStore#23](https://github.com/ReactiveDomain/StreamStore/issues/23).
Companion to [append-throughput-plan.md](append-throughput-plan.md), which established the baseline
and left the lever choice on one question: **is the bulk loader sequential or concurrent?**

## The workload is sequential (confirmed in PowerModels.Accounting)

The seed / import loader is single-threaded and sequential — no `Parallel`, `Task.WhenAll`, or
`Task.Run` anywhere in the path:

- `BusinessLoader` drives everything with synchronous `bus.Send(cmd)` in plain `foreach` loops.
- Journal entries (the volume — "5k+ via `--scale`") are chunked 500 per `ImportJournalEntries`
  command. That is an **app-level** batch: the handler
  (`BusinessServer/Services/JournalAggregatesService.Handle(UpdateJournalEntries)`) fans the chunk
  into `foreach (var cmd in command.Commands)`, and each `AddImportedJournalEntry` does
  `_repository.Save(newJournalEntry)` plus a save of the journal reference — **one `AppendToStream`
  at a time, blocking on each**. The handler comment is explicit: *"the single-writer service is the
  sole creator of entries."*

So a 500-entry chunk is ~1000 sequential single-stream appends = ~1000 transactions + gRPC hops, each
paying the 0.61 ms/append tax. This is exactly the sequential case the baseline flagged.

**Consequence (from the baseline analysis):** group-commit is the wrong lever — a sequential
single-writer never has more than one append in flight, so StreamStore's capacity-1 writer channel
has nothing to coalesce. **The lever is a multi-stream batch append**: write the events of many
streams in one transaction and one round-trip. And there is a ready, well-shaped consumer — the
`UpdateJournalEntries` handler already holds a homogeneous, pre-validated, all-or-nothing batch.

## What already exists (so the change is smaller than it looks)

- **The engine execution is already multi-stream.** `AppendBatchPlan` carries per-row `StreamIds` /
  `Positions` lists, because one single-stream append already writes to three streams (the user
  stream + its `$et-` and `$ce-` index streams) in one plan, one transaction
  (`Streams.AppendBatch.cs` → `IStorageEngine.ExecuteAppendBatch`). Extending a plan to span *many
  user streams* is the same shape with more rows.
- **The write already threads a shared `position` and commits once.** `AppendToStreamInternal` →
  `BuildAppendBatchPlan(writer, command, streamName, streamIdInternal, revision, position, events)` →
  `ExecuteAppendBatch`, then `position = plan.FinalPosition`. Looping the per-stream builder within
  one transaction, threading `position` across streams, is the natural extension.
- **All maintenance/writes already serialize through `PartitionWriter`** (capacity-1 channel, serial
  `RunLoop`), with per-stream header cache + rollback scope. A batch is one `WriteMessage`.

The existing proto `rpc BatchAppend (stream BatchAppendReq)` is **not** this: it is EventStore's
*single-stream* chunked append (one `stream_identifier`, `is_final` framing) and is currently
unimplemented in the host. Multi-stream needs its own contract.

## Design

### Phase 1 — StreamStore: multi-stream append (the core)

A new server operation that appends to N distinct streams in **one transaction**, all-or-nothing.

- **Contract.** A StreamStore-specific gRPC method (working name `MultiStreamAppend`) whose request is
  `repeated { StreamIdentifier stream; expected_stream_position; repeated ProposedMessage events }`
  plus a correlation id, returning a per-stream result (revision + `$all` position) or a single
  failure identifying the offending stream. Kept separate from the ESDB `Append`/`BatchAppend`
  surface — this is a StreamStore extension, like the `streamstore-partition` header.
- **Execution (`MultiStreamAppendInternal`, on the serial writer).**
  1. `BeginWriteTransaction()` once.
  2. For each `(stream, expectedVersion, events)` group, run the *existing* per-stream logic —
     header lookup / cache, `VersionSatisfied` (with the same DB-reconcile fallback), soft/hard-delete
     guards — and `BuildAppendBatchPlan(...)` threading the shared `position` **and the shared
     link-stream state** (see "Two things that cannot be reused as-is" below). Accumulate rows (either
     one combined `AppendBatchPlan` or per-stream plans executed on the shared command/transaction).
  3. Any per-stream `WrongExpectedVersion` / tombstone → roll back the whole transaction *and* the
     header-cache scope, return a failure naming the stream. **All-or-nothing** — matching the
     handler's phase-1 validation contract exactly.
  4. `Commit()` once; apply `UpdatedHeaders`, advance `writer.NextPosition` once, wake subscriptions
     once.
- **Reuses most of, but cannot simply reuse all of**, the per-stream version/soft-delete/position
  logic. The version, soft-delete and position threading do carry over unchanged — that part of the
  safety argument holds. The idempotency dedupe and the link-stream numbering do **not**, and both
  break all-or-nothing if carried over as-is.

#### Two things that cannot be reused as-is

Both were found by review of the single-stream path; neither is hypothetical.

1. **Idempotency dedupe is exception-driven and transaction-destroying.** `AppendToStreamInternal`
   implements idempotency by letting the INSERT hit the `(stream_id_internal, event_id)` UNIQUE
   constraint, rolling the transaction back, and re-appending a stripped batch
   (`RetryAppendStrippingIdempotentEvents`). In the single-stream path the rollback discards exactly
   one append, so atomicity survives. Under a **shared** multi-stream transaction it does not: group
   #7's duplicate rolls back groups #1–#6 as well. Retrying group #7 alone commits a torn batch;
   retrying the whole batch re-runs every group's strip logic, and `GetExistingEventIds` is scoped to
   a single stream, so it has to be re-derived per group anyway.
   **Required change:** probe for duplicates **before** opening the transaction (one
   `GetExistingEventIds` per group, up front) and strip there, so the transaction body contains no
   expected-to-fail statement. The exception-driven retry must not exist inside the batch path.
2. **`BuildAppendBatchPlan` does not share link-stream state across calls.** `batchOverlay`,
   `streamFinalVersion`, `streamFinalPosition` and `updatedHeaders` are locals created fresh per call.
   Two groups carrying the same event type — or two streams in the same category — would each number
   their `$et-`/`$ce-` link rows from the same pre-batch header, producing duplicate
   `(stream_id_internal, stream_version)` **inside one transaction**, and group #2's `updatedHeaders`
   would overwrite group #1's. "Same shape with more rows" is true at the row level but not across
   `BuildAppendBatchPlan` boundaries.
   **Required change:** hoist `batchOverlay` / `streamFinal*` / `updatedHeaders` to batch scope and
   pass them in, so link-stream versions advance once across the whole batch. Note the `$streams`
   index link id is deterministic from the stream name alone, so the same stream appearing in two
   groups of one batch must be rejected or merged at request validation.

- **Engine notes.** `ExecuteAppendBatch` already chunks inserts at `InsertRowsPerStatement`, so
  Postgres parameter limits are handled; a 500-aggregate batch is bounded (chunks are already 500).
  Transaction stays `Serializable` (SQLite) / the existing isolation (Postgres). One `Commit` per
  batch replaces ~500–1000.
- **Prerequisite (landed).** Constraint classification had to be made precise before any of this is
  safe: `SqliteStorageEngine` previously reported *every* `SQLITE_CONSTRAINT` (code 19) as both a
  stream-version and an event-id violation, so a CHECK, FK or position-primary-key failure anywhere in
  a batch would trigger the transaction-destroying retry above. The classifiers now discriminate by
  extended result code plus the constraint columns SQLite names, matching Postgres' constraint-name
  discrimination.

### Phase 2 — ReactiveDomain 0.16.x: the client + repository surface

- **The wrinkle:** RD's `GrpcConnectionWrapper` speaks `KurrentDB.Client`, whose proto has no
  multi-stream append. So this capability cannot ride `KurrentDB.Client`; it is a StreamStore
  extension, exactly like `PartitionInterceptor`. Options (decide at Phase 2):
  1. Expose it on `IStreamStoreConnectionGrpc` and implement it in the wrapper via a **raw gRPC call
     to the host's `MultiStreamAppend`** (RD generates a minimal client for the StreamStore method);
     `NotSupportedException` against a real KurrentDB node.
  2. A StreamStore-specific connection/capability object obtained from the wrapper.
  Option 1 matches the "additive gRPC capabilities grow over time" intent already written into
  `IStreamStoreConnectionGrpc`'s doc comment.
- **Repository.** `IRepository.SaveMany(IEnumerable<IEventSource> aggregates)`: collect each
  aggregate's `(streamName, expectedVersion, uncommittedEvents)` and issue **one** batch append; on
  success mark each aggregate committed. The caching / correlated / optimistic decorators compose (the
  correlation metadata is per-event, unchanged). Non-batch backends (mock, plain
  `IStreamStoreConnection`) get a default `SaveMany` that loops `Save` — so `SaveMany` is always
  callable and only *faster* where the batch capability exists.

### Phase 3 — PowerModels.Accounting: use it, then measure

- Rewire `Handle(UpdateJournalEntries)` phase 2: instead of `foreach … _repository.Save`, accumulate
  the created aggregates and call `_repository.SaveMany(...)` once per command (the chunk of 500). The
  all-or-nothing transaction now matches the handler's already-existing all-or-nothing validation, so
  the torn-batch compensation logic simplifies rather than grows.
- Re-run the seed at `--scale` and the `write_sweep` benchmark. **Exit criterion:** a 500-entry chunk
  commits in ~1 transaction instead of ~500–1000; per-entry wall-clock drops toward the amortized
  insert cost the baseline showed is the real floor (~0.26 ms/event at batch≥10), not the 0.61
  ms/append transaction tax.

## Risks & non-goals

- **Blast radius: high** — this widens the event store's write transaction boundary. Every phase
  lands behind the full append / idempotency / expected-version / soft-delete / subscription suites on
  both backends, as reviewed changes. The all-or-nothing semantics are **not** simply inherited from
  the single-stream path — that path achieves idempotency *by* rolling its transaction back, which is
  precisely what a shared transaction cannot tolerate (see "Two things that cannot be reused as-is").
  The risk is concentrated there and in the accumulation/rollback plumbing; the conformance suite pins
  the plumbing, but the pre-flight dedupe is new logic and needs its own tests.
- **Transaction size.** Bounded by the caller's chunk (already 500). A batch is not a place to append
  unbounded work; document the per-call ceiling.
- **Not** a concurrency change: the writer stays serial. This raises the ceiling for a *sequential*
  loader by amortizing fixed per-append cost, which is the measured bottleneck — it does not add
  parallel writers (that was the group-commit path, ruled out above).
- **Ordering / `$all`.** Positions stay monotonic within the batch; the batch's events land as one
  contiguous `$all` run. Subscriptions wake once at commit — same as a single large single-stream
  append today.

## Status

Design grounded in the StreamStore write path (`Streams.AppendBatch.cs`, `AppendBatchPlan`,
`PartitionWriter`), the RD repository (`StreamStoreRepository.Save`), and the confirmed sequential
consumer (`JournalAggregatesService`). Phase 1 is self-contained in StreamStore and independently
testable; phases 2–3 are cross-repo and gated on Phase 1 + the RD contract decision.

**Reviewed.** The review found the Phase 1 all-or-nothing claim did not hold as written: the
single-stream idempotency dedupe destroys the transaction it runs in, and `BuildAppendBatchPlan` does
not share link-stream state across calls. Both are written up above as required design changes, and
the constraint-classification prerequisite has landed. Phase 1 remains unimplemented — no
`MultiStreamAppend` exists in `src/`; the proto's `BatchAppend` is ESDB's single-stream chunked append
and has generated types only, no host override.
