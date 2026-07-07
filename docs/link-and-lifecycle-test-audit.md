# Test-trust audit: custom link-to validation + stream lifecycle state

_Date: 2026-06-28. Adversarial audit (3 independent reviewers) of whether the tests covering James's
review comments and the lifecycle-state redesign are **real** (would fail if the code were wrong) and
**complete**. Findings below were re-verified against the code; reviewer over-claims are corrected._

> **Update 2026-06-28 (post-decisions):** Resolved — **B4** (migration removed entirely: no install base, so
> the SQLite/Postgres `state` backfill + the legacy `DeletedStreamTruncateBefore` sentinel were deleted),
> **A2** (link to a soft/hard-deleted target now rejected at creation; `s.state = Active` filter + tests),
> **B7** (double soft-delete is now idempotent — no second `$streamSoftDeleted`, + test), **B5/C1/C2** (weak
> assertions strengthened: exact ordered metastream sequence; `$all` prefix-equality + id-filtering; sentinel
> replaces the fixed-sleep no-reloop check), and **B6 → superseded by a semantics change:** un-delete now
> **restores** the pre-delete events (the data was never removed) instead of hiding them behind a truncate
> floor — both recreate paths drop the forced floor and the metadata path honors a client-supplied `$tb`. This
> is a deliberate divergence from KurrentDB; ~6 ported `deleted_stream` conformance tests + the lifecycle
> full-chain test were rewritten to assert restored-events. `WithTruncateBefore` is now unused and removed.
> All suites green on both backends (241/241), plus ReactiveDomain.Sqlite (34/34).
>
> **Update 2026-06-28 (remaining items closed):** Resolved — **A1** (white-box in-process probe asserts an
> accepted user link materializes `link_target_position`), **B2** (backward reads of soft/hard-deleted +
> fully-trimmed-active streams), **B3** (raw-`ReadResp` probes assert the exact empty-success markers —
> forward `FirstStreamPosition`+`LastStreamPosition`, backward `LastStreamPosition` only), **A3** (read-time
> `ResolveLink` now normalizes the target name so user links resolve in non-public partitions + a partition
> round-trip test), **C3** (dropped the no-op `continue-on-error` on the empty `*-long` tiers so they gate
> honestly; documented the `kurrentdb-*` tiers as intentionally non-blocking given the deliberate divergences).
> Also fixed a pre-existing shared-host name collision the A2 change exposed (`read_events_linked_to_deleted_stream`
> forwards/backwards fixtures shared fixed `DeletedStream`/`LinkedStream` names → now GUID-unique per fixture).
> Suites: API.Grpc.Sqlite 248/248, API.Grpc.Postgres 248/248, Application.Postgres 35/35. **All audit items
> from this review are now closed.**

Context: this is a database we must be able to fully trust. "Real" = a test that fails under a plausible
1-line mutation of the production code. "Complete" = the stated invariants and KurrentDB-parity contract
are each pinned by at least one such test, on both SQLite and Postgres.

## Scope reviewed
- **New link work** (this branch): `Streams.AppendBatch.cs` `ResolveUserLinkTargetPosition`,
  `RpcExceptions.{MalformedLinkPayload,DanglingLink}`, tests `custom_link_to_validation.cs`.
- **Lifecycle-state work** (commit `0329535`): `state` column + transition events + `$streams`,
  tests `stream_lifecycle_state.cs`, `soft_deleted_stream.cs`, updated `idempotency_cold_path.cs`,
  `can_be_hard_deleted`.
- **Suite mechanics**: shared-host isolation, swallowed failures, backend parity, CI gating.

## Verdict
The **correctness** contract is genuinely tested: dangling/malformed links are rejected (real tests),
same-batch resolution works (the one test the read-time fallback cannot mask), rollback is clean, and
the lifecycle invariants (truncation ≠ deletion, metadata survival, hard≠soft, tombstone-version fix) are
each pinned by exact-value assertions. Suite mechanics are clean: physical store isolation for in-process
tests, unique stream names + id-filtered global reads for network tests, background-thread assertions
propagate, and all new files compile into **both** backend projects.

Two classes of gap remain: (a) a few **performance / wire-level** properties are asserted only
indirectly, and (b) a handful of **edge-case contracts** are undecided + untested. Two latent code issues
were found (one pre-existing partition inconsistency, one narrow recreate-path overwrite).

---

## A. Link work — findings

### A1 [Med] The materialized `link_target_position` fast path is not directly asserted
The resolution tests prove a link *resolves*, but if `ResolveUserLinkTargetPosition`'s result were stored
as `null` (validation still running), the read-time `ResolveLinkRow` would silently fall back to
`ResolveLink`, re-parse the payload, and resolve it anyway — so the tests stay green while the
performance feature is dead. The same-batch test (`resolves_link_to_an_earlier_event_in_the_same_append_batch`)
is the only one that *can't* be masked at append time, but at **read** time even it is committed and the
fallback could resolve it. **Fix:** add a white-box assertion (via `InProcessStreamsHarness`) that
`messages.link_target_position IS NOT NULL` for an accepted user link.

### A2 [Med] Link to an already-deleted target at creation is accepted (no state filter)
`ResolveUserLinkTargetPosition`'s lookup joins `messages`↔`streams` on id+version with **no state/visibility
filter**, so creating a link to a currently soft/hard-deleted stream succeeds (the event physically
exists) and later reads as unresolved. This is defensible — "dangling" means *never existed*, and a
deleted target did exist — and it preserves `read_events_linked_to_deleted_stream` (target deleted
*after* creation). But it is an **undecided contract** and **untested**. Decision needed: accept (and
document + add a pinning test) or reject links whose target is currently deleted.

### A3 [Med, latent/pre-existing] User link payloads are stored un-normalized → partition fallback inconsistency
System links store the normalized (prefix-free) target name; **user** links store the client payload
verbatim (`{rev}@{partition}.{target}`). The append-time lookup normalizes via `writer.Schema`, so the
fast path is correct, but the read-time fallback `ResolveLink` assumes a prefix-free name and would
resolve the wrong stream in a non-public partition. Masked today because accepted user links always
populate `link_target_position` (fallback not taken). **No test uses a non-public partition for user
links.** Fix options: normalize the stored payload at append (match system links), or normalize inside
`ResolveLink`. Low real-world risk (ReactiveDomain routes by stream name, not user `$>` links), but a trust
gap. Track as follow-up.

### A4 [Low] Untested edge cases
Same-batch **forward** self-reference (rejected as dangling — confirm intended); empty target `0@`
(rejected via DanglingLink, not Malformed); negative/overflow revision (rejected); multiple `@`
(first wins); `$`-prefixed/metastream targets; idempotency-retry re-append of a link (shifts from
same-batch to DB path, still correct).

---

## B. Lifecycle work — findings

### B1 [correction] The headline `truncate != deletion` test IS real
A reviewer claimed `Assert.Empty(events)` can't distinguish empty-success from NotFound. **Refuted:** the
KurrentDB client throws `StreamNotFoundException` on NotFound (proven by `stream_lifecycle_state.cs:44`
which asserts exactly that for a soft-delete). So the truncate test's plain `.ToArrayAsync()` +
`Assert.Empty` would *throw* (fail) if `$tb=MaxValue` regressed to reading as NotFound. The invariant is
protected. **Nice-to-have:** strengthen the metadata half from `Assert.NotNull(TruncateBefore)` to
`Assert.Equal(MaxValue, TruncateBefore)`.

### B2 [High] Backward reads of trimmed / soft-deleted / hard-deleted streams are untested
Every lifecycle/visibility test reads `Direction.Forwards`. `ReadStreamBackwards` has its **own**
empty-success branch (LastStreamPosition only, no FirstStreamPosition) and its own soft/hard short-circuits
— none exercised. **Fix:** mirror the key lifecycle reads backward.

### B3 [High] Empty-but-trimmed success markers are never asserted at the wire level
`FirstStreamPosition = lastVersion+1` / `LastStreamPosition = lastVersion` (forward) and
`LastStreamPosition` only (backward) — the literal substance of "reads as empty *success*, not NotFound"
— are invisible to the high-level client (it collapses them to an empty list). **Fix:** one
in-process/raw-`ReadResp` test asserting the exact markers for an Active-but-fully-trimmed stream, both
directions.

### B4 [High] Dev-DB migration/backfill has zero tests
The `state` backfill (`state=2 where deleted=1`, `state=1 where tb=MaxValue`, then clear the sentinel)
rewrites existing on-disk rows and is the highest-risk data-integrity path. Pre-release + dev-DB-only per
the plan, but untested. **Fix:** a migration test seeding the old shape and asserting the new `state`.

### B5 [Med] `metastream_records_explicit_lifecycle_transition_events` asserts membership, not order/count
Uses `Assert.Contains` for three event types — a doubled `$streamUndeleted` or wrong order passes.
**Fix:** assert the exact ordered sequence.

### B6 [Med, code] Recreate-via-metastream overwrites a client-supplied `$tb`
In the `softDeletedMeta` branch (`Streams.AppendBatch.cs:137-146`), `existingMeta` is read *after* the
client's `$metadata` write is applied, then `WithTruncateBefore(existingMeta, recreateFrom)` overwrites
any `$tb` the client set in that same write. Narrow (recreate a soft-deleted stream by writing to its
metastream while also setting `$tb`), but a silent data loss. Verify intended; add a test.

### B7 [Med, code] Double soft-delete is unguarded → unbounded metastream growth
`DeleteStreamInternal` has no `IsSoftDeleted` short-circuit, so repeated `Delete(Any)` on a soft-deleted
stream keeps appending `$streamSoftDeleted` events and bumping the metastream. KurrentDB treats this as
idempotent or a conflict. **Fix:** short-circuit (or conflict) on already-soft-deleted; add a test.

### B8 [Low] `$streams` feed coverage is creation-only/single-stream
Untested: recreate does *not* emit a second `0@stream` link; ordering across interleaved streams;
metadata-only streams (created via `SetStreamMetadata`, never appended) are absent from `$streams`.

---

## C. Suite mechanics — findings

### C1 [Med] `read_all_events_forward.{return_single_event,max_count_is_respected}` assert raw `$all` counts
They assert `Single`/`Length==maxCount` on the global feed without id-filtering — green by coincidence of
paging, not isolation. A bug substituting a foreign event for the fixture's own would pass. **Fix:** assert
the returned ids are the fixture's expected ids.

### C2 [Med] `index_stream_subscription_resolve` proves "no re-loop" with a fixed `Task.Delay(500)`
A re-looped delivery arriving after 500 ms (loaded CI) is never observed → intermittently green. **Fix:**
append a sentinel event after the four and wait for *it*; any re-loop must have arrived by then.

### C3 [Med] CI `*-long` and `kurrentdb-*` jobs are `continue-on-error: true`
LongRunning and KurrentDB-parity regressions are reported but never block a merge — pipeline-level fake
green. **Fix:** drop `continue-on-error` for `*-long`, or fail on *new* failures against a tracked list.

### Clean (verified)
No assertion-free tests; no swallowed assertion exceptions (subscription callbacks `TrySetException` +
`throw`; `WithTimeout` surfaces hangs as failures); no self-comparing tautologies (round-trips assert
server-assigned facts); backend parity intact (all three `Grpc.*` projects glob `..\Grpc\**\*.cs`, so
every new test runs on SQLite and Postgres; PrivateServer/DedicatedDatabase run via dedicated CI jobs).

---

## Recommended remediation (priority order)
1. **B2 + B3** — backward-read + wire-marker tests for the empty-success path (the load-bearing
   KurrentDB-parity invariant, currently unproven at the wire). _High value, low effort._
2. **B4** — a migration backfill test (data-integrity path that rewrites real rows). _High value._
3. **A1** — white-box assertion that `link_target_position` is populated (proves the perf feature). _Low effort._
4. **A2 + B6 + B7** — contract decisions (link-to-deleted-target, recreate `$tb` overwrite, double
   soft-delete), each then pinned by a test. _Needs a decision before coding._
5. **B5, C1, C2** — strengthen weak assertions. _Low effort._
6. **A3, C3** — partition user-link normalization + CI gating. _Follow-up._
