# #12 — Server-side event filtering: plan

## The surprise: the server side already exists and is tested

Server-side filtering is **not** missing. It's implemented and proven at the gRPC/host layer:

- **Contract** — `src/protos/api/streams.proto` has `ReadReq.Options.filter_option` → `FilterOptions`:
  filter by `stream_identifier` or `event_type`, each as `regex` or `prefix` list, with a checkpoint
  window (`checkpointIntervalMultiplier`). This is the standard EventStore/KurrentDB read filter.
- **Host** — `Streams.Read.cs:62` (`ConvertToEventFilter`) maps `FilterOptions` → `EventTypeFilter`/
  `StreamFilter`, and `Streams.Read.cs:333` (`Filter`) evaluates it in SQL (`m.type LIKE …` /
  `s.id_original LIKE …` / regex) — the host transmits only matching events, with checkpoints.
- **Tests** — `tests/API/Grpc/subscribe_to_all_filtered.cs`, `subscribe_to_all_filtered_live.cs`,
  `FilterTestCase.cs`, `category_and_event_type_reads_respect_source_visibility.cs` exercise it through the
  raw KurrentDB client against the host.

So the "measurably less transport on a filtered catch-up" acceptance is **already met at the wire level**.

## The actual gap: the ReactiveDomain client surface can't express a filter

The chain is: client code → `IStreamStoreConnection` (RD) → `ESDBConnectionWrapper` → `KurrentDB.Client` → host.
The two ends support filters; the two middle links do not:

- **`IStreamStoreConnection`** (RD package) — `SubscribeToAll` / `SubscribeToAllFrom` / `ReadAllForward` take
  **no filter parameter**, and RD defines no filter type. A client programming to this interface has no way
  to ask for a server-side filter, so it must pull everything and post-filter in memory (exactly #12's
  complaint).
- **`ESDBConnectionWrapper`** — `SubscribeToAll` (`ESDBConnectionWrapper.cs:359`) calls
  `_client.SubscribeToAll(FromAll.End, resolveLinkTos, …)` with **no `SubscriptionFilterOptions`**, even
  though `KurrentDB.Client` accepts one. It couldn't pass one anyway — the RD interface gives it nothing to
  forward.

**#12 is therefore an API-surfacing task, not an engine task:** expose the already-working server filter
through the RD client abstraction and its implementations.

## Design decisions (make these before coding)

1. **RD interface change is the gating dependency.** Filtered overloads must go on `IStreamStoreConnection`
   in the ReactiveDomain repo, which means an RD release (team process — do not fast-path it). Everything in
   this repo is downstream of that. Options:
   - (a) New overloads: `SubscribeToAll(…, IEventFilter filter, Action<Position> checkpointReached)` etc.
   - (b) A filter+checkpoint options object parameter, to avoid overload sprawl across 3 methods.
   Prefer (b).
2. **A first-class RD filter type** so clients don't depend on `KurrentDB.Client` types: a small
   `StreamStoreFilter` (by event-type or stream; prefix set or regex) mirroring `IEventFilter`. The wrapper
   maps it to `KurrentDB.Client.IEventFilter`; the mock/LocalDataStore evaluate it in memory.
3. **Checkpoint-based position tracking (the subtle correctness piece).** Under a filter the server delivers
   periodic *checkpoints* (positions) even for filtered-out events. A resume must advance from the last
   **checkpoint**, not the last delivered event — otherwise a filtered subscription that matches nothing for
   a long span either stalls its checkpoint or re-scans on reconnect. The wrapper must surface
   `CheckpointReached` and the API must let the caller persist it. This is new plumbing the current
   delivered-event position model doesn't have.
4. **Compose with #9 dedup.** A filtered `$all` with `resolveLinkTos` still yields `ProjectedEvent` link
   copies; define that the filter matches the **source** event's type/stream, and that copies remain tagged
   so consumers dedup as today. Add this to the conformance assertion.

## Phased implementation

- **Phase 0 — spike (this repo, no RD change).** Prove the wrapper can carry a filter end-to-end: a
  throwaway test that calls `_client.SubscribeToAll` with a `SubscriptionFilterOptions` against the SQLite
  host and asserts only matching events arrive + checkpoints fire. De-risks the wrapper↔host path (the
  existing Grpc tests prove the host, but not through `ESDBConnectionWrapper`'s construction). Low cost.
- **Phase 1 — RD (team release).** Add the `StreamStoreFilter` type + filter/checkpoint options to
  `IStreamStoreConnection.SubscribeToAll`/`SubscribeToAllFrom`/`ReadAllForward`. Gated on an RD release, same
  as the wrapper/fence items — sequence it with the next planned RD version, don't force one.
- **Phase 2 — wrapper.** Implement the overloads: RD filter → `KurrentDB.Client` `SubscriptionFilterOptions`
  / read filter; handle `CheckpointReached`; keep #9 `ProjectedEvent` tagging on filtered results.
- **Phase 3 — mock + LocalDataStore.** In-memory filter + checkpoint emission so the conformance suite holds
  the same filter contract across every backend (the pattern the whole suite relies on).
- **Phase 4 — conformance tests.** Filtered subscribe + catch-up read by event-type, category, and explicit
  stream/prefix; checkpoint-correct resume (append across a filter gap, reconnect from checkpoint, assert no
  skip and no re-delivery); filtered results still dedup via `ProjectedEvent`. Model on the existing
  `subscribe_to_all_filtered` Grpc tests, one layer up at the RD surface.

## Scope notes / non-goals

- **Not an engine change.** The SQL filter (`Streams.Read.cs`) already exists and per the perf review (H2) is
  as good as it gets for filtered `$all` (an inherent scan; indexes don't help the `ORDER BY position LIMIT`
  shape). Don't touch it.
- **Filter is for cross-type/prefix selection, not a substitute for projection-stream reads.** For "all
  events of one type/category," the efficient path is still the materialized `$ce-`/`$et-` stream read
  (a single-stream read), not a filtered `$all`. Note this in the API docs so callers pick the right tool.
- **Gating risk = the RD interface release**, not the code. The wrapper/mock/LocalDataStore work is
  mechanical once the RD surface exists; sequence Phase 1 with the next RD version.
