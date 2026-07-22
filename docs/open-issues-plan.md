# StreamStore open-issues plan

Tracking sheet for the 11 open issues (main @ aa40af6). Work top-to-bottom; each
box is a self-contained step. Tiers 1→3 are ordered by dependency; within a tier,
follow the stated sequence.

**Superseded by ReactiveDomain 0.16.0 (adopted on-branch).** RD 0.16.0 lifts the
conformance-tested gRPC client into `ReactiveDomain.Persistence` as
`GrpcConnectionWrapper` (namespace `ReactiveDomain.EventStore`), with
`IStreamStoreConnectionGrpc`, `StreamStoreEventFilter`, the Bearer/Basic/Partition
interceptors, and `RecordedEvent.Position`. StreamStore now consumes that instead of
its own copy: the wrapper/interface/filter and the client interceptors are deleted, the
fixture builds `new GrpcConnectionWrapper(...)`. This resolves the client-side halves of
#9, #16, #17, #21, #18, #13, and #12 at the RD surface. **Consequences:**
- The **frontend carry-back is eliminated** — StreamStore and the `SpreadsheetAdapter`
  frontend both consume RD's `GrpcConnectionWrapper`; there is no byte-identical copy to
  mirror. Every "Mirror to the frontend copy" box below is moot.
- RD keeps V1 `SubscribeToAll`/`SubscribeToAllFrom` on the classic resolve-links `$all`;
  the domain-only view is the opt-in `SubscribeToAllFiltered(ExcludeSystemEvents)`. This
  **reverses #12 step B** (default-exclude): `$all` again delivers system + link copies by
  default, and `DataStore` matches.
- RD's wrapper **rejects per-call `UserCredentials`** (h2c drops them); auth is stamped via
  a constructor `BearerToken` / `UserCredentials`.

Everything below is retained as the record of what each issue was and how it was first
fixed on this branch, pre-0.16.0. Host-side work (#19 phase 1 `BearerValidationInterceptor`,
multi-DB host, Tier 3) is unaffected and stays StreamStore's.

**Every fix ships with the conformance test whose absence let the bug pass.**

**Loop protocol:** each iteration, pick the first unchecked box, do it, run the
targeted tests for it, check the box, and stop. Do not batch unrelated boxes.

**Working branch:** `chris/streamstore-open-issues` (off `main`). Committed per PR;
not pushed / no GitHub PR opened yet.

---

## Tier 1 — `ESDBConnectionWrapper` correctness

### PR A — event mapping (#9 + #20)  ✅ code+tests landed on branch; in-proc lanes green
- [x] **Prereq (discovered):** bump `ReactiveDomain`/`ReactiveDomain.Testing` 0.14.2 → **0.15.2**
      (the version that ships `ProjectedEvent`; matches local RD source HEAD). Also bumped
      `Microsoft.NET.Test.Sdk` 18.6.0 → 18.7.0 (transitively required by RD.Testing 0.15.2)
      across the 4 `API.ReactiveDomain.*` test projects + `src.LocalDataStore`.
- [x] #9: in `ToRecordedEventRD`, when `resolvedEvent.Link != null`, emit `ProjectedEvent`
      (ProjectedStream = `Link.EventStreamId`, EventNumber = `OriginalEventNumber`,
      OriginalEventNumber = `Event.EventNumber`); `Link == null` returns a plain
      `RecordedEvent` as today. Matches `MockStreamStoreConnection`.
- [x] #9: fix `can_subscribe_to_all` in `StreamStoreSubscriptionTests.cs` — now asserts 10
      source events (plain `RecordedEvent`) + 20 `ProjectedEvent` link copies (was 30 lumped).
- [x] #20: `CreatedEpoch` = `((DateTimeOffset)resolvedEvent.Event.Created).ToUnixTimeMilliseconds()`.
- [x] #20: added `recorded_event_created_epoch_is_unix_milliseconds` in `StreamStoreReadTests`
      (day-wide window: pins unit/origin, agnostic to the read-path tz offset in Finding 1).
- [x] #20 (spillover): `src.LocalDataStore/DataStore.cs` stamped `CreatedEpoch` in **seconds**
      (3 sites, `TotalSeconds`) — same unit bug in the in-repo backend; aligned to ms so the
      conformance test holds for every backend. **Carry back to frontend LocalDataStore too.**
- [ ] Mirror PR A to the frontend copy (wrapper + LocalDataStore); run the conformance suite green.

**Validation:** Sqlite lane 35/35, LocalDataStore lane 35/35 (Debug, in-proc). Postgres/KurrentDB
lanes need external servers — left to CI.

### PR B — pump semantics (#16 + #17)  ✅ code+tests landed on branch; in-proc lanes green
- [x] #16: both `SubscribeToStreamFrom` and `SubscribeToAllFrom` post-drop `break` → `return`
      (the `break` bound to the `switch`, not the `await foreach`). Both `*From` catch blocks
      are byte-identical, so one edit fixed both; non-`From` overloads were already correct.
- [x] #17: replaced `WaitForEstablished` with testable `AwaitEstablished` returning
      `{Established, Faulted, TimedOut}`; all four `Subscribe*` now **cancel the pump and throw
      `TimeoutException`** on `TimedOut` instead of silently returning an un-established sub.
- [x] Conformance tests: `subscribe_to_{stream,stream_from,all,all_from}_stops_pumping_after_handler_throws`
      — handler throw → exactly one `SubscribingError` drop, no delivery after the drop. Scoped
      to wrapper backends (LocalDataStore skipped — see Finding 3). *Resubscribe-receives-once is
      already covered by the existing `can_subscribe_*` tests; not re-added.*
- [x] `await_established_reports_timeout_fault_and_success` pins the #17 timeout branch
      deterministically (TCS-driven; the real host establishes too fast to time out).
- [ ] Mirror PR B to the frontend copy; run the conformance suite green.

**Validation:** Sqlite lane 40/40, LocalDataStore lane 40/40 (Debug, in-proc).

### PR C — disposal lifecycle (#21)  ✅ code+tests landed on branch; in-proc lanes green
- [x] Track live subscriptions in the connection (`HashSet<IDisposable>` + lock).
- [x] Dispose tracked subscriptions on `Close()` and `Dispose()` (snapshot-then-dispose; `Dispose`
      guarded by an `Interlocked` `_disposed` flag so it's idempotent and runs `Close()` first).
- [x] Added a nested idempotent `SubscriptionDisposable` (Interlocked guard; swallows
      `ObjectDisposedException` on double `Cancel()`/`Dispose()`); the four `Subscribe*` returns now
      route through `TrackSubscription(cts)` instead of the old bare `Disposer`.
- [x] Added `StreamStoreDisposalTests`: subscription double-dispose is a no-op (one drop, no
      `ObjectDisposedException`); `Close()` disposes outstanding subscriptions; `Close()`/`Dispose()`
      twice is safe. Refactored the fixture to expose `CreateConnection(name)` so these use a
      throwaway connection (never the shared one). Passes on both backends — LocalDataStore's
      `DataStore` already tracked/disposed subscriptions, so no skip needed.
- [ ] Mirror PR C to the frontend copy; run the conformance suite green.

**Validation:** Sqlite lane 43/43, LocalDataStore lane 43/43 (Debug, in-proc). **Tier 1 complete.**

---

## Tier 2 — authentication

### #18 — client: bearer token dropped on h2c (do first)  ✅ code+tests landed on branch
- [x] Added `src/Grpc/BearerTokenInterceptor.cs` (mirror of `PartitionInterceptor`) stamping
      `authorization: Bearer <token>` connection-wide via `Constants.Headers.Authorization`.
- [x] `ESDBConnectionWrapper.CreateClient` now installs the interceptor (alongside the partition
      one) and the per-call `UserCredentials` path is removed — all `userCredentials:` args stripped
      from the 10 client calls, and the `bearerToken → UserCredentials` field deleted.
- [x] `BearerTokenInterceptorTests`: stamps the header on a call; does not overwrite a preset
      `authorization` header. (Pins the interceptor mechanism directly.)
- [ ] *End-to-end wire verification (header actually arrives server-side over h2c) lands with #19's
      token-requiring host lane — the server doesn't read the header yet, so there's nothing to
      assert against here.* Left as a #19 deliverable rather than a duplicate half-test now.

**Validation:** Sqlite lane 45/45, LocalDataStore lane 45/45 (Debug, in-proc). Removing the no-op
per-call credentials is safe today — no StreamStore host validates auth yet (that's #19).

### #19 — host: server-side bearer validation  ✅ phase 1 landed on branch; phase 2 blocked
- [x] Phase 1: added `src/Grpc/BearerValidationInterceptor.cs` — a server interceptor reading
      `Constants.Headers.Authorization` and requiring `Bearer <token>` on every call (all four handler
      kinds), rejecting absent/mismatched with `UNAUTHENTICATED`. Shared-secret gate; deliberately not a
      real token format (that's phase 2).
- [x] Phase 1: config switch via `STREAMSTORE_AUTH_TOKEN` in the host `Program.cs` — set → required,
      unset → open (historical behavior, now explicit); startup log reports `auth=open|bearer-required`.
      `GrpcTestServer.Build` gained an `expectedToken` param for the same wiring.
- [x] Phase 1 verification — chose a focused **end-to-end** test over a full duplicate conformance lane:
      `BearerAuthEndToEndTests` builds a token-requiring Sqlite host and asserts a correct-token wrapper
      reads successfully while no-token and wrong-token wrappers are rejected. This also **closes #18's
      wire-verification gap** (proves the client interceptor's header reaches and is read by the server
      over the no-cert-verify transport). *A full suite-against-token-host lane would mostly re-test
      backend behavior with a token attached — low marginal value; noted rather than built.*
- [ ] Phase 2 (BLOCKED on hosted zero-trust token-format decision): real token validation
      (issuer/key) and partition-claim checks against the `streamstore-partition` header.
      Do not invent a token format ahead of that decision.

**Validation:** Sqlite lane 46/46, LocalDataStore lane 46/46 (Debug, in-proc). Host project builds.

### #13 — KurrentDB basic username/password (independent)  ✅ code+tests landed on branch
- [x] Added `src/Grpc/BasicAuthInterceptor.cs` (mirror of `BearerTokenInterceptor`) stamping
      `authorization: Basic base64(username:password)` connection-wide, using `Constants.Headers.BasicScheme`.
- [x] `ESDBConnectionWrapper` constructor gained optional `username`/`password`; `CreateClient` installs the
      basic interceptor when both are set (mutually exclusive with bearer). Per-connection, not global.
- [x] No-credentials path unchanged (no interceptor). Credentials live only in the composed header value —
      never logged, never placed in a connection string.
- [x] `BasicAuthInterceptorTests`: stamps the exact `Basic <base64>` header (base64 of `user:pass`); does not
      overwrite a preset `authorization` header. *Wire mechanism is identical to the bearer path, which is
      verified end-to-end by `BearerAuthEndToEndTests`; real-node (wrong-password-fails) verification is a
      CI/external-KurrentDB-lane concern — noted, not runnable in-proc here.*

**Validation:** Sqlite lane 48/48, LocalDataStore lane 48/48 (Debug, in-proc). **Tier 2 complete** (bar #19
phase 2, blocked on the token-format decision).

---

## Tier 3 — capability & performance

### #10 — SQLite append throughput (highest downstream value)  🔬 investigated; implementation deferred
- [x] Baseline captured on this machine via the existing `write_sweep` benchmark: **batch=1 = 1,646
      appends/s ≈ 0.61 ms/append**; events/s flatlines ~3,500–3,800 for batch ≥ 10 (engine insert/commit-bound,
      not round-trip-bound). Full analysis + write-path structure in [append-throughput-plan.md](append-throughput-plan.md).
- [x] **Lever decided: the loader is sequential.** Confirmed in PowerModels.Accounting — `BusinessLoader`
      drives synchronous `bus.Send` in `foreach` loops; the 500-entry `ImportJournalEntries` chunk fans out
      to per-entry `_repository.Save` in a single-writer handler. So group-commit buys nothing; the lever is a
      **multi-stream batch append**. Design in [batch-append-plan.md](batch-append-plan.md), tracked in
      [#23](https://github.com/ReactiveDomain/StreamStore/issues/23) (3 phases: StreamStore core → RD
      `SaveMany` → PowerModels rewire + measure). For review before code.
- [ ] relaxed-durability opt-in (`synchronous=OFF` for re-derivable bulk loads): cheap stopgap, but modest in
      WAL+NORMAL where the fsync is already deferred — unlikely to be the real win.

> **Tier 3 note.** #10 (implementation), #12, and #11 are all substantial storage-engine changes with high
> blast radius. They are scoped here but should be implemented deliberately (measured for #10, reviewed for
> all three) rather than blind-landed in an unattended loop. The autonomous loop stopped here for that reason.

### #12 — server-side event filtering (needs #9 landed)
- [ ] Add a server-side filter to subscriptions and catch-up reads: by event type
      (`$et`), by category (`$ce`), and/or by explicit stream set.
- [ ] Host evaluates the filter against the SQLite store and transmits only matches;
      show measurably less transport/deserialization on a filtered catch-up.
- [ ] Ensure checkpoints/positions stay correct under a filter (resume doesn't skip or
      re-deliver); filter expressible through `IConfiguredConnection`/the gRPC contract.
- [ ] Confirm filtered results compose with #9's dedup (link copies still tagged).

### #11 — scavenge / compaction  ✅ phase 1 landed on branch; phases 2-3 scoped
Full design + safety invariant in [scavenge-plan.md](scavenge-plan.md). Key insight: logical
truncation already exists (the read path gates on a visibility floor from `truncate_before` /
`max_count`), so scavenge only ever deletes rows that are *already invisible* — safe by construction.
- [x] **Phase 1: reclamation core, online-safe.** `Streams.ScavengeAsync` reclaims below-floor
      events, soft/hard-deleted-stream events, and the `$ce-`/`$et-` links they orphan, in one write
      transaction routed through the serial `PartitionWriter` (like TakeBackup). Reuses the engine's
      `VisibilityFloorExprFor` verbatim so reclamation can't diverge from what reads hide; dialect-
      neutral (SQLite/Postgres). Test asserts visible reads byte-identical before/after, row delta =
      events + links, second pass no-op. Green on Sqlite; Postgres compiles.
- [ ] **Phase 2:** `max_age`; per-stream keep-last-N / truncate-before ergonomics (mostly a
      test-and-document pass — already expressible via `$maxCount`/`$tb`); incremental-vacuum space
      reporting (file size before/after).
- [ ] **Phase 3:** gRPC admin op (`Scavenge(partition)`) routed through the writer; Postgres run
      (VACUUM dialect); online vs maintenance-mode switch; space-reclaimed report surfaced to the caller.

---

## Open question (resolve before PR A)
- [x] #21 references `docs/esdb-wrapper-fixes-plan.md` — confirmed **absent from this repo**
      (searched at `main`); it lives in the frontend repo, which isn't checked out here. The
      (#1)/(#5) numbering is frontend-local; nothing in this repo depends on it.

---

## Findings (out of scope for the issues above — surfaced while doing PR A)

1. **`Created` is returned in local time, not UTC, on the read path.** The Sqlite host
   *writes* `created_utc` from `_systemClock.UtcNow` correctly, but a read-back event's
   `Created`/`CreatedEpoch` come out ~4h behind wall-clock (UTC-4 here) — the value carries
   local-time digits. So `CreatedEpoch` is correct Unix-**ms** (post-#20) but points at the
   wrong instant by the local UTC offset. Reproduced deterministically via the in-proc Sqlite
   host round-trip. Likely a read/parse-path DateTimeKind bug (host read serialization or the
   KurrentDB client). **Candidate new issue.** The #20 epoch test is tz-tolerant so it doesn't
   mask this — it pins unit/origin only.

2. **`ReactiveDomain.Testing` Mock still stamps `CreatedEpoch` in seconds** (`TotalSeconds` in
   `MockStreamStoreConnection`), the same unit bug just fixed in the wrapper and LocalDataStore.
   It's in the RD package (0.15.2), not editable from this repo, and the conformance suite
   doesn't run the epoch assertion against the Mock — so no failure here. **Upstream follow-up
   for the RD repo** if the Mock is meant to honor the documented ms contract.

3. **LocalDataStore does not isolate a throwing `eventAppeared` handler.** `DataStore`'s
   `Subscription`/`AllStreamSubscription` call `_eventAppeared(...)` with no try/catch and never
   fire `subscriptionDropped(SubscribingError)` — a handler throw propagates synchronously into
   the appender's `AppendToStream` call (bus-dispatch model), unlike the wrapper's pump which
   drops-and-stops. The #16 pump-stops tests skip the LocalDataStore backend for this reason.
   Making LocalDataStore honor the same drop contract is a separate behavioral change (frontend
   copy — carry-back applies). **Candidate follow-up**, out of #16's scope.
