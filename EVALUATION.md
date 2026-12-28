# StreamStore — Evaluation & Remediation Plan

_Date: 2026-06-16. Scope: wire-protocol implementation of a modified ESDB .NET client (SQLite-backed gRPC event store). Build: green. Tests: **211 passed, 0 skipped, ~63s** (was 208; +3 added with the fixes below)._

## Summary

The implementation is solid and the green suite is real (genuine gRPC over Kestrel + SQLite). The core
ESDB semantics — expected-version, soft/hard delete, `$tb`/`$maxCount` visibility, metastreams,
link resolution, filtered `$all` checkpoints, live subscription delivery — are implemented thoughtfully and
well-commented. The original risks were a few concrete defects in less-trafficked paths (backup, index-link id
generation, an error field), some test-coverage holes, and identity/packaging loose ends from the extraction.

**Update (this pass):** the three confirmed correctness defects and the two assertion-free tests are **fixed
and now guarded by tests**. Remaining open items are quality/identity work and one newly-surfaced edge case
(same event id across two streams of one type — see §1). Status is tracked inline below and in the plan.

`HANDOFF.md` is out of date: the link-resolution work compiles and passes, there are no `Skip`ped tests, and
the `$all` "design decision" was resolved by making `$all` include `$et-`/`$ce-` link events (with the read
tests adapted to filter them out via `AsResolvedTestEvents()`).

---

## 1) Correctness

### Confirmed defects — all FIXED ✅

- **[High] ✅ FIXED — Backup was a silent no-op.** `Streams.Administration.cs` `TakeBackupInternal` built the
  `VACUUM INTO @backupFile` command but **never executed it** (no `ExecuteNonQuery`), and the reopen logic
  used `_writeConnection` even after deciding to open a fresh `connection` (so a post-`StopAcceptingWrites`
  backup would throw on a closed connection). Fix: execute the command, use the local `connection`
  consistently, only `Open()` when actually reopened, drop the transaction (VACUUM can't run inside one).
  Guarded by `tests/take_backup.cs` (backup → reopen the copy as an independent DB → assert events present).

- **[Medium / latent] ✅ FIXED — `$et-`/`$ce-` link event ids were not generated as intended.** In
  `Streams.Append.cs` both `BitConverter.TryWriteBytes` calls targeted **offset 0**, so (a) the second
  clobbered the first, (b) they overwrote the start of the `$et-…` name in the buffer, and (c) the trailing
  16 bytes the buffer was rented for were **never written** → the deterministic GUID was hashed over
  **uninitialized ArrayPool memory**. Fix: write the two id longs at `name.Length` and `name.Length +
  sizeof(long)`, and hash over an exact `name.Length + 16` slice (`Rent` can return a longer array, so the
  full rented length must not reach the hash). Was masked because idempotent re-append strips already-present
  source events before re-emitting link rows. Guarded by `tests/index_link_event_ids.cs` (same source id on
  two independent servers → identical generated link id).

- **[Low] ✅ FIXED — Wrong limit reported in event-size error.** `Streams.Append.cs` threw
  `MaxAppendEventSizeExceeded(id, eventSize, _maxAppendSize)` — passing `_maxAppendSize` (4 MB) where it
  should pass `_maxEventSize` (1 MB). Fixed. Guarded by `tests/append_to_stream_event_size_limit.cs`
  (oversized single event → `RpcException`/`InvalidArgument` with the correct `maximum-append-event-size`
  trailer). Note: the client has **no typed exception** for this trailer, so it surfaces as a raw
  `RpcException`, not a `MaximumAppendSizeExceededException`.

### New finding (this pass) — NOT yet addressed

- **[Medium / edge case] Same event id on two streams of the same type collides.** Now that link ids are
  correctly `f(link-stream-name, source-event-id)`, appending the **same** event id to two **different** user
  streams that share an event type produces the **same** `$et-<type>` link id → violates
  `UNIQUE(stream_id_internal, event_id)` on the index stream → surfaces to the caller as a spurious
  `WrongExpectedVersion` (via the SQLite-error-19 mapping). Benign for the common case (fresh random ids), but
  a genuine consequence of the design. Needs a decision: scope link-id uniqueness by source stream too, or
  detect/handle the index-stream collision distinctly from a real version conflict.

### Semantic notes (intentional but worth recording)

- **Idempotency is event-id-keyed** (documented in `Streams.Append.cs`). A pinned version that no longer matches is also
  checked positionally, as ESDB does, so a retried append succeeds. The remaining divergence: re-sending a stored id at
  the matching tail revision is a no-op here, where ESDB stores a second copy.
  Recovery runs in a second, non-atomic transaction against a possibly-stale tail; the `UNIQUE` constraint
  still prevents duplicates. Acceptable trade-off, clearly stated.
- **`$all` includes `$et-`/`$ce-` link events** ("projections always on"). This is a deliberate fork from a
  clean `$all`; the ported read tests were adapted to filter test events rather than asserting raw `$all`
  contents. Fine given the project goal, but it means those tests no longer match upstream ESDB behavior.
- **Subscriptions open a fresh read connection per catch-up pass** to dodge SQLite WAL snapshot pinning
  (documented in `docs/subscription-live-delivery.md`). Good.

### Minor / robustness

- `WriteCompletedLoop` catches `SemaphoreFullException`, but the subscription semaphores are `new SemaphoreSlim(0)`
  with no max count, so `Release()` can never throw it — dead catch (and the count can grow unbounded under a
  burst while parked; harmless but noteworthy).
- ~~`ResolveLink` issues one query per link row (N+1) on link-heavy reads.~~ Fixed: `$ce`/`$et` (and all
  link-resolving reads) now resolve a whole page in a single self-join on `messages.link_target_position`,
  filtered by the target stream's materialized visibility floor. `ResolveLink` remains only as a fallback for
  link rows with no materialized pointer (legacy/user-authored links). See
  `docs/projection-read-optimization-plan.md`.
- Leftover `// TODO: JPB use request id?` for correlation id in `Append`.

## 2) Test coverage

Strong where it counts: append/expected-version matrix, implicit creation, idempotent writes, soft/hard
delete, metadata + `$maxCount`/`$tb`, forward/backward stream & `$all` reads, paging, timeouts, large
messages, reconnection, filtered/live/positioned subscriptions, link resolution, raw-gRPC and in-process probes.

Gaps:

- **✅ FIXED — Assertion-free tests.** `append_to_stream.cs`
  `returns_failure_status_when_conditionally_appending_with_version_mismatch` /
  `..._with_matching_version` had **all assertions commented out**. Now assert on `result.Status` and
  `NextExpectedStreamState` via the public API. (Restoring them caught a real semantic: a conditional-append
  version mismatch surfaces the *expected* version, not the actual stream state.)
- **✅ PARTLY ADDRESSED — Admin surface.** `TakeBackupAsync` now tested (`tests/take_backup.cs`).
  `StopAcceptingWrites` and `HealthCheck` still untested.
- **✅ FIXED — Index-link ids.** `tests/index_link_event_ids.cs` now asserts cross-server determinism of the
  generated `$et-` link id.
- **Concurrency.** Still no test driving concurrent writers/readers against the single-writer channel +
  multi-reader model (the area most prone to subtle SQLite/WAL issues).
- The `reconnection` test is noted as flaky under parallel load (tight 10s resubscription window).

New test infrastructure added to support the above (`tests/EventStoreClientFixtureBase.cs`): a `MaxEventSize`
fixture override threaded into the host, an `internal Streams` accessor exposing the server-only backup API,
and a `Services` accessor on `RestartableServer`. Two real test-harness issues surfaced and were fixed: the
two-fixture ephemeral-port race (sequenced port allocation) and a pooled-connection file lock on cleanup
(`Pooling = false`).

## 3) Code quality

Generally high: partial-class organization by concern (`Append`/`Delete`/`Read`/`Metadata`/`Administration`),
parameterized SQL throughout (no injection), thorough "why" comments, sensible single-writer/many-reader design,
WAL/transaction-mode reasoning captured in code and docs.

Friction:

- **Identity/packaging.** Everything still lives under namespace `ReactiveDomain.StreamStore` despite the repo
  being the standalone `StreamStore`. Confusing for a "standalone DB adapter."
- **No runnable server.** `src` is library-only — the gRPC service is hosted **only** by the test fixture
  (`BuildServer`). There is no `Program.cs`/host, appsettings, TLS/auth config, or container entrypoint, so
  the "gRPC server" can't be run outside tests yet.
- **`InvalidOperationException` with no message** for malformed append streams (`Append` first-MoveNext / wrong
  content case) — should be an `RpcException`/`InvalidArgument` like the rest of the surface.
- Dead `transaction` local in `TakeBackupInternal`; minor duplication across the `Read*Forwards/Backwards`
  row-materialization blocks (could share a `Materialize(reader)` helper).
- `dotnet format` exits non-zero due to pre-existing `xUnit1031` analyzer diagnostics (blocking-on-async in
  tests) — should be cleaned or explicitly suppressed.

---

## Remediation plan (status)

1. ✅ **DONE — Fix backup** (`TakeBackupInternal`): executes `VACUUM INTO`, uses the local `connection`,
   transaction removed. Round-trip test added (`tests/take_backup.cs`).
2. ✅ **DONE — Fix index-link id generation** (`Streams.Append.cs`): id longs written at `name.Length` /
   `name.Length + sizeof(long)`, hash taken over the exact `name.Length + 16` slice. Determinism test added
   (`tests/index_link_event_ids.cs`).
3. ✅ **DONE — Fix the event-size error arg** (`_maxEventSize`). Test added
   (`tests/append_to_stream_event_size_limit.cs`).
4. ✅ **DONE — Restore the two commented-out conditional-append assertions.**
5. ◐ **PARTIAL — Admin-surface tests**: backup done; `StopAcceptingWrites` and `HealthCheck` still TODO.
6. ☐ **Replace bare `InvalidOperationException`s** in `Append` with proper `RpcExceptions`.
7. ☐ **Decide identity**: rename namespace to `StreamStore.*` (or document why `ReactiveDomain.StreamStore` stays).
8. ☐ **Add a host project** (`Program.cs` + Kestrel/TLS/auth/config) if the goal is a runnable standalone
   server, or state explicitly that it ships as an embeddable library.
9. ☐ **Housekeeping**: remove the dead `SemaphoreFullException` catch, resolve the `JPB` TODO, and either fix
   or formally suppress the `xUnit1031` analyzer noise so `dotnet format` is clean. (Also a `NU1902` advisory
   on `OpenTelemetry.Api` 1.12.0 noted during build.)
10. ☐ **(Optional) Concurrency test** exercising parallel appends + a live subscription to harden the WAL path.
11. ☐ **NEW — Decide on same-event-id-across-streams collision** (see §1 "New finding"): scope link-id
    uniqueness by source stream, or distinguish index-stream collisions from real version conflicts.

### Verification

Build clean (0 errors). Full suite: **211 passed, 0 failed, 0 skipped**. Nothing committed yet.
