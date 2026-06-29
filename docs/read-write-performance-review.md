# Postgres & SQLite Performance Review

Review of the Postgres and SQLite storage implementations under `src/Grpc/` for
Big-O / query-optimization issues. Findings are ordered by impact. Each lists the
concrete location, the cost, and the fix. A remediation plan for the Critical and
High findings follows at the end.

Reviewed files: `Streams.Read.cs`, `Streams.Metadata.cs`, `Streams.Storage.cs`,
`Streams.Append.cs`, `Streams.AppendBatch.cs`, `Streams.PartitionWriter.cs`,
`Streams.cs`, `Streams.Delete.cs`.

---

## Critical

### C1 — Read path ignores its own materialized columns (3 round-trips + a JSON scan per read)

Every direct stream read runs three sequential lookups before the data query.
In `ReadStreamForwards` / `ReadStreamBackwards` (`Streams.Read.cs:390-395`):

```
IsStreamDeleted(command, streamName)       // SELECT deleted FROM streams WHERE id = @id
GetStreamVersion(command, streamName)      // SELECT version FROM streams WHERE id = @id
GetReadVisibility(command, streamName, ..)  // -> GetLatestMetadataJson: messages⋈streams
                                            //    ORDER BY stream_version DESC LIMIT 1 + JsonNode.Parse
```

- The first two hit the **same** `streams` row by `id`.
- The third (`Streams.Metadata.cs:78-94` → `GetLatestMetadataJson:20-38`) joins
  `messages`, sorts by `stream_version DESC`, takes the top row, and JSON-parses
  it — **on every read**.

The recent partition work already mirrors `max_count`, `truncate_before` (plus
`version`, `deleted`) onto the `streams` row via `MirrorMetadataToStreamRow`
(`Streams.Metadata.cs:99`), and the link-resolution path already trusts those
columns (`VisibilityFloorExpr`, `Streams.Read.cs:265-268`). The direct-read path
is inconsistent with its own optimization.

All three collapse into one query:

```sql
SELECT version, deleted, max_count, truncate_before FROM streams WHERE id = @id;
```

`minVisible` / `softDeleted` are then computed in C# from those columns — the
formula in `GetReadVisibility:88-93` (`max(truncateBefore, lastVersion - maxCount + 1)`)
is identical to the SQL `VisibilityFloorExpr`. The `$`-prefix exemption is
preserved: those rows keep NULL columns → floor 0, matching the early return.

**Impact:** removes 2 round-trips and a metastream join+sort+JSON-parse from every
stream read. Highest-value, lowest-risk change. Also de-risks C-adjacent finding M1.

---

## High

### H1 — `SnapshotStreamHeaderCache` copies the entire (unbounded) header cache on every append

`AppendToStreamCore` snapshots the full header dictionary on entry and restores it
on both success and failure (`Streams.AppendBatch.cs:62, 155, 170`; implementation
`Streams.PartitionWriter.cs:81-88`). That is two O(N) dictionary copies per append,
where N = every distinct stream / `$ce` / `$et` ever touched by this writer.

Two problems compound:

- **The header cache is never evicted** (`PartitionWriter.HeaderCache`; only
  `Put`/`Remove` on explicit invalidation). It grows with the number of distinct
  streams for the process lifetime — unbounded memory.
- As it grows, the per-append snapshot/restore cost grows with it, on the serial
  write hot path.

The snapshot exists only to roll back speculative `PutStreamHeaderCache` inserts
done during `GetOrCreateStreamHeader` misses. Track just the touched keys and revert
those, instead of cloning the whole map. Separately, consider a bounded/LRU cache to
cap memory.

**Resolved.** Both halves are done: a scoped undo log on `PartitionWriter` reverts
only the entries an append touched (O(touched) instead of O(cache size)), and the
cache is now a bounded LRU (`StorageOptions.HeaderCacheCapacity`, default 100k) so
growth is capped — evicted entries reload from the DB on next touch. Eviction is
correctness-safe (read-through, never introduces a stale value) and composes with the
undo scope. Covered by `append_header_cache_rollback` and `header_cache_eviction`
tests. Tradeoff: a hot stream set larger than the cap incurs a DB reload per evicted
stream on its next write; tune the cap up if that matters.

### H2 — Filtered `$all` is an inherent scan; candidate indexes are NOT usable (investigated — no code change)

Original hypothesis: `messages` has no index on `type` and `streams.id_original`'s
btree can't serve a prefix `LIKE`, so filtered reads (`Streams.Read.cs:329-348`)
full-scan; add `text_pattern_ops` / `messages(type)` indexes.

**Investigation (EXPLAIN ANALYZE on Postgres 16, ~400k messages / 5k streams / 20
types) refuted the fix.** Both candidate indexes produced plans *identical* to having
no index:

- The filtered `$all` query is
  `... WHERE m.position >= @start AND <filter> ORDER BY m.position LIMIT @count`.
  The planner always drives from the `messages` **position primary key** (already in
  the required order, stops at `LIMIT`) and applies the filter inline.
- **Stream-prefix** (`s.id_original LIKE 'p%'`) is a predicate on the *joined*
  `streams` row (applied via a Memoize'd PK lookup), not on the driving scan — so an
  index on `streams.id_original` (plain or `text_pattern_ops`) **can never be used**
  here. Confirmed: identical plan/timing with and without it.
- **Event-type** (`m.type LIKE 'p%'`) is on the driving table, but an index-on-`type`
  plan would have to **sort** the matches back into position order, which loses
  against walking the position PK for an ordered `LIMIT`. The planner ignored the
  `messages(type)` index even when present.

Conclusion: neither index helps any real query shape (with or without `LIMIT` — the
no-LIMIT subscription case still favors the position scan to avoid a sort), and both
would add maintenance to the hottest tables (`messages` takes ~3N inserts per append
via the user + `$et` + `$ce` rows). **No index added.**

The genuine cost is inherent: a filtered `$all` scans from `@start` until it
accumulates `@count` matches, so a selective filter examines many rows per hit. The
efficient access path already exists — the materialized `$ce-<category>` and
`$et-<type>` **projection streams** that appends maintain (`Streams.AppendBatch.cs`).
Reading "all events of type/category X" should target those streams (served by the
`(stream_id_internal, stream_version)` index as ordinary single-stream reads), not a
filtered `$all`. The SQLite prefix-`LIKE` non-sargability is likewise moot: for
`$all` the filter is on the joined table, and for a single-stream read the stream is
already pinned by `s.id`.

**Action:** documentation only (this note). Revisit only if a future workload needs
selective filtered `$all` *without* a corresponding projection stream — at which point
the answer is a new projection/secondary table, not a btree index on the existing
columns.

---

## Medium (recorded for context; not in the fix plan)

### M1 — `ResolveLink` fallback is still N+1 — DONE

The self-join (`ResolutionColumns` / `ResolutionJoins`) fixed the common case, but
the per-link fallback `ResolveLink` (`Streams.Read.cs`, taken for un-backfilled
history / user-authored links) did a deleted check + version check + visibility
lookup + the fetch = 4 queries per link. **Resolved:** it now calls the C1
`GetStreamReadState` helper, collapsing the first three into one `streams` read (the
dead `IsStreamDeleted` / `GetReadVisibility` methods were removed).

### M2 — SQLite `REGEXP` recompiles the pattern per row — DONE

`CreateSqliteReadConnectionFactory` called `Regex.IsMatch(input, pattern)` inside the
scalar function — recompiling the regex for every row scanned. **Resolved:** compiled
regexes (`RegexOptions.Compiled`) are now held in a bounded, thread-safe LRU
(`RegexLruCache`, 256 entries) shared across read connections — hot patterns stay
compiled, the cap bounds memory, and a pattern past the cap evicts the coldest entry
instead of recompiling per row. (A prior hard-capped variant left overflow patterns
recompiling per row; the LRU removed that — flagged by `/code-review`.)

## Low

- **No statement preparation.** Commands rebuild `CommandText` as strings with
  `AddWithValue`; Npgsql does not auto-prepare by default, so Postgres re-parses +
  re-plans each read. Consider `Max Auto Prepare` or cached prepared commands.
- **`SetSearchPath` extra round-trip per read** on non-public partitions
  (`Streams.Storage.cs:33-41`). Reads use the pooled `NpgsqlDataSource`; set
  search_path via a data-source connection-init callback (per physical connection)
  rather than per request.
- **`GetExistingEventIds` loads every event id of a stream** into a HashSet
  (`Streams.Append.cs`) — O(stream length); only on the idempotency-retry path.
  **Resolved:** scoped to the incoming batch's (de-duped) ids via
  `WHERE event_id IN (…)`, chunked under SQLite's bound-parameter cap — now O(batch)
  not O(stream length). Same result set (every id tested downstream is one of the
  probed ids), verified by the `idempotency_cold_path` tests.
- **`ExecutePostgresAppendBatch` does 13 `List.ToArray()` copies** per batch
  (`Streams.AppendBatch.cs:357-395`). Build arrays directly in `BuildAppendBatchPlan`
  if append throughput matters.

---

## Remediation Plan (Critical + High)

### Phase 1 — C1: collapse the read-path metadata lookups (highest value, lowest risk)

**Goal:** one `streams` read replaces `IsStreamDeleted` + `GetStreamVersion` +
`GetReadVisibility` on the direct-read path.

1. Add a single helper, e.g. `ReadStreamReadState(command, streamName)`, returning
   `(long version, bool deleted, long minVisible, bool softDeleted)`, backed by:
   ```sql
   SELECT version, deleted, max_count, truncate_before FROM streams WHERE id = @id;
   ```
   Compute `minVisible` / `softDeleted` in C# using the existing
   `GetReadVisibility:88-93` formula. Preserve the `$`-prefix exemption (NULL columns
   ⇒ floor 0). Handle the no-row case (stream never created) as today's `version = -1`.
2. Rewrite `ReadStreamForwards` (`Streams.Read.cs:390-395`) and `ReadStreamBackwards`
   (`:462-467`) to call it once. Keep the `StreamDeleted` throw and the
   `softDeleted || lastVersion < 0` not-found branch behaviorally identical.
3. Keep `IsStreamDeleted` / `GetStreamVersion` / `GetReadVisibility` for the callers
   that still need them (writes, link fallback) — do not delete them yet.
4. **Verification:** the projection-vs-direct-read visibility tests referenced in the
   code comments (`Streams.Read.cs:262-264`) already pin equivalence between the SQL
   floor and the C# floor. Run the full API + Application suites on both backends
   (`Grpc.Sqlite`, `Grpc.Postgres`, `ReactiveDomain.*`). Add a targeted test for
   max_count/truncate_before reads if not already covered.
5. **Optional follow-on (M1):** point `ResolveLink` at the same helper to flatten the
   per-link fallback.

*Risk:* low — relies on already-materialized columns the link path trusts; guarded by
existing equivalence tests. Correctness hinge is that `MirrorMetadataToStreamRow`
keeps the columns in sync (it does, by construction, and is the same source the
self-join reads).

### Phase 2 — H1: stop cloning the whole header cache per append

**Goal:** O(touched-streams) rollback instead of O(all-cached-streams), and bound
memory.

1. Replace snapshot/restore with change-tracking: have `GetOrCreateStreamHeader`'s
   miss path record each speculative key it inserts into a per-append
   `addedKeys`/`priorValues` list. On failure, revert exactly those; on success,
   discard the tracking. Removes both O(N) copies in `AppendToStreamCore`
   (`Streams.AppendBatch.cs:62, 155, 170`).
   - Note the success path currently does `Restore(snapshot)` then re-applies
     `UpdatedHeaders` — the replacement must keep the net post-commit cache state
     identical (committed headers applied, speculative-but-unused inserts dropped).
2. Add eviction to `PartitionWriter.HeaderCache`: a bounded LRU (size from config,
   sane default). Eviction is safe — entries are a read-through cache rebuilt from the
   DB on miss (`LoadStreamHeaderFromDb`).
3. **Verification:** existing append/idempotency/soft-delete tests (the header-cache
   invariant tests in `Streams.WriteCache.cs:34-48` and
   `soft_delete_metastream_diagnostics`). Add a test that forces a mid-append failure
   (e.g. version conflict) and asserts the cache is byte-for-byte what it was before
   the attempt. Add a test that exceeds the LRU bound and confirms correctness after
   eviction.

*Risk:* medium — touches write-path rollback correctness. Land behind the existing
cache-invariant tests; consider doing change-tracking first (behavior-preserving) and
LRU eviction as a separate commit.

### Phase 3 — H2: investigate filtered-read indexing — DONE (no code change)

**Outcome:** investigated with `EXPLAIN ANALYZE` (see the H2 finding above) and found
the proposed indexes are not usable by the actual `ORDER BY position LIMIT` query
shape and would only add write overhead. No schema change made. The efficient access
path for selective reads already exists (the `$ce-`/`$et-` projection streams). Action
recorded as documentation. Revisit only for a future workload that needs selective
filtered `$all` with no corresponding projection stream — the answer there is a new
projection/secondary table, not a btree on the existing columns.

## Status

| Finding | Severity | Status |
|---------|----------|--------|
| C1 — collapse read-path metadata lookups | Critical | Done |
| H1 — per-append header-cache clone | High | Done (change-tracking + bounded LRU) |
| H2 — filtered-read indexing | High | Investigated — no change (indexes not usable) |
| M1 — `ResolveLink` N+1 fallback | Medium | Done (uses C1 helper) |
| M2 — SQLite regex recompile per row | Medium | Done (compiled cache) |

### Sequencing

C1 first (independent, unblocks M1). H1 and H2 are independent of C1 and of each
other. Run both backend test suites after each phase.
