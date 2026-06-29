# Projection Read Optimization Plan — FK self-join + materialized visibility

## Problem

Reading link-heavy streams (`$ce-*`, `$et-*`) resolves each link with a separate round
trip. `ResolveLink` (`src/Grpc/Streams.Read.cs:198`) issues ~4 queries per link
(`IsStreamDeleted`, `GetStreamVersion`, `GetReadVisibility`→metadata, event fetch), so a
page of N links costs `1 + 4N` round trips. The page read itself is fine — it is backed by
`UNIQUE (stream_id_internal, stream_version)`. The entire cost is per-link resolution.

## Goal

Resolve a whole page of links in **one query**, preserving today's visibility semantics
(hard delete, soft delete, explicit `truncateBefore`, `maxCount`) and without duplicating
event payloads. `$maxAge` is stored but **not enforced on the read path today**
(`GetReadVisibility`, `Streams.Metadata.cs:76` reads only `truncateBefore`/`maxCount`), so it
stays out of scope — which is what makes a static, materialized model fully correct.

## Mechanism

1. **`link_target_position`** — a new nullable `bigint` column on `messages`. For every
   system-generated link row (`$ce`/`$et`) we already know the target event's `position` at
   append time (`userPosition`); store it. Resolution becomes a self-join on the `messages`
   primary key (`t.position = l.link_target_position`) — the most efficient join either engine
   has.

2. **Materialized visibility on the `streams` row** (this is the "deleted flag", generalized).
   The visibility floor of any stream is a pure function of columns on its `streams` row:

   ```
   floor(s) = GREATEST(
       COALESCE(s.truncate_before, 0),
       CASE WHEN s.max_count > 0 THEN s.version - s.max_count + 1 ELSE 0 END)
   ```

   - `s.version` is already maintained on every append.
   - `s.max_count` column already exists (`Streams.Storage.cs:59,105`) — start populating it.
   - `s.truncate_before` is the one new `streams` column.
   - `s.deleted` already exists for hard delete/tombstone.

   Because `version`/`max_count` are already on the row, the `maxCount` floor needs **no extra
   per-append work** — it is computed inline at read time. `truncate_before`/`max_count` only
   change when stream metadata is written (rare). This is strictly cheaper than a per-message
   `hidden` flag (no bulk updates on delete/truncate, no eviction flips on append).

3. **Single-query resolution.** A `$ce`/`$et` page read self-joins target rows and filters by
   the target stream's materialized floor:

   ```sql
   SELECT t.event_id, t.stream_version, t.position, t.type, t.content_type,
          t.created_utc, t.data, t.metadata,
          l.stream_version AS link_version, l.position AS link_position
   FROM messages l
   JOIN messages t  ON t.position = l.link_target_position
   JOIN streams  ts ON ts.id_internal = t.stream_id_internal
   WHERE l.stream_id_internal = @ceInternal
     AND l.stream_version >= @start
     AND ts.deleted = 0
     AND t.stream_version >= GREATEST(
           COALESCE(ts.truncate_before, 0),
           CASE WHEN ts.max_count > 0 THEN ts.version - ts.max_count + 1 ELSE 0 END)
   ORDER BY l.stream_version
   LIMIT @count;
   ```

   No `IN`-list, no per-stream metadata fetch — the wide-`$et` weak spot disappears entirely.

## Schema changes (`Streams.Storage.cs`)

SQLite (`CreateSqliteSchema`, ~line 51) and Postgres (`ProvisionPostgresSchema`, ~line 97):

- `messages`: add `link_target_position bigint NULL` (`integer` on SQLite).
- `streams`: add `truncate_before bigint NULL`. (`max_count` already present.)
- For existing databases, add idempotent `ALTER TABLE ... ADD COLUMN IF NOT EXISTS` steps
  (SQLite: guard with a `pragma_table_info` check since it lacks `IF NOT EXISTS` on columns).
- No new index is required for the read path (joins hit primary keys). Add
  `ix_messages_link_target_position` only if reverse lookups are later needed.

## Write-path changes

### A. Append — carry the target position into link rows
`Streams.AppendBatch.cs`:
- Add `List<long?> LinkTargetPositions` to `AppendBatchPlan` and a parameter to `AddRow`
  (`:306`). Data/user rows pass `null`; the `$et` link (`:235`) and `$ce` link (`:249`) pass
  `userPosition`.
- Postgres: extend `streamstore_append_batch` (`Streams.Storage.cs:130`) with a
  `link_target_position bigint[]` argument, add it to the `unnest`/`INSERT`, and add the
  matching `NpgsqlParameter` in `ExecutePostgresAppendBatch` (`:323`). **CREATE OR REPLACE of
  the function ships automatically on provision** — but the new column must exist first.
- SQLite: add the column to the `INSERT` column list and per-row `VALUES` in
  `ExecuteSqliteAppendBatch` (`:389`).

### B. Maintain `truncate_before` / `max_count` on metadata writes
Stream metadata is written as a normal append to the metastream (`$$stream`). Hook the point
where a metastream append commits and mirror parsed values onto the **original** stream's row:

- In the append path, when `IsMetastream(streamName)`, parse `$maxCount` / `$truncateBefore`
  from the just-written metadata JSON and
  `UPDATE streams SET max_count = @mc, truncate_before = @tb WHERE id = @originalHash`.
- This automatically covers:
  - client `SetStreamMetadata`,
  - soft delete (`DeleteStreamInternal`, `Streams.Delete.cs:142`, writes `truncateBefore`
    sentinel → floor jumps to "all hidden"),
  - recreate-after-soft-delete (`Streams.AppendBatch.cs:117`, writes
    `truncateBefore = revisionBeforeAppend + 1`).

### C. Hard delete / tombstone
`TombstoneStreamInternal` (`Streams.Delete.cs:47`) already sets `streams.deleted = 1` on the
stream and its metastream. No change needed — the read join filters `ts.deleted = 0`.

## Read-path changes (`Streams.Read.cs`)

- **`$ce`/`$et` (link-only streams):** replace the per-row `ResolveLink` loop in
  `ReadStreamForwards` (`:367`) with the single self-join above. Map `t.*` to the resolved
  event; carry `l.position` as the link/commit position to preserve response shape
  (`ConvertToResolvedReadResp`).
- **`ReadStreamBackwards`, `ReadAllForwards`, `ReadAllBackwards`, subscription catch-up:** same
  substitution. `$all` and ordinary streams are *mixed* (data + link rows), so use a
  `LEFT JOIN` on the target and, in code, return the target columns when
  `link_target_position` is non-null and the target passes the floor filter, else the row
  itself. Live-tail subscription delivery is unchanged (single event = single join).
- **Normal (non-link) reads:** replace the `GetReadVisibility` metadata round trip
  (`:332`) with the floor computed from the `streams` row already fetched. Fold
  `deleted`, `version`, `max_count`, `truncate_before` into one `SELECT` so `effectiveStart`
  needs no extra query. This removes a per-read metadata query across the **entire** read path,
  not just projections.
- **NULL fallback:** any link row with `link_target_position IS NULL` (un-backfilled history,
  or arbitrary user-authored `$>` links whose target was unknown at write time) falls back to
  the existing `ResolveLink`. Keep that method for this path.

## Semantics to preserve (test these explicitly)

- **Dropped targets:** `INNER JOIN` omits hidden/deleted targets, matching today's
  "`ResolveLink` returns null → skip". A `LIMIT n` page may legitimately return `< n` events
  — unchanged from current behavior.
- **Soft-deleted target:** floor = sentinel hides all events; preserve the `StreamNotFound`
  response path (`:353`).
- **Compatibility markers:** `FirstStreamPosition` / `LastStreamPosition` (`:363`,`:386`)
  recomputed from floor/version.
- **Deterministic link ids:** unaffected (`index_link_event_ids`).
- **Per-partition positions:** `link_target_position` references a row in the same
  schema/partition (links are written in the target's append transaction). Document this
  assumption — a bare `position` FK cannot cross partitions.

## Migration / backfill (gate the new read path behind a flag until complete)

1. Add the columns (idempotent).
2. Backfill `streams.truncate_before` / `streams.max_count` from the latest metadata event of
   each metastream.
3. Backfill `messages.link_target_position`: for each `LinkTo` row, parse `{version}@{name}`,
   resolve `hash(name)` + `version` → target `position`, update in batches. Leave NULL where
   the target no longer resolves (handled by the fallback path).
4. Flip reads to the self-join path. After a bake period with the fallback exercised, the old
   N+1 `ResolveLink` remains only for genuinely unresolved/user links.

## Out of scope

- **`$maxAge`** — not enforced today; a static floor cannot express clock-driven visibility.
  If ever needed, add a background sweeper or a residual read-time check for streams with
  `max_age` set (the design leaves room for it).
- **KurrentDb backend** — resolves links in the external store itself; these changes apply
  only to the SQLite/Postgres targets.

## Validation

- Unit/integration: extend `index_category_streams`, `read_all_events_forward_with_linkto`,
  `read_events_linked_to_deleted_stream`, `subscribe_resolve_link_to`, `soft_deleted_stream`,
  `stream_metadata`. Add: `maxCount` trims `$ce`/`$et` reads; `truncateBefore` hides links;
  tombstone hides links; recreate-after-soft-delete visibility; NULL-fallback path; backfill
  correctness.
- Performance: assert round-trip/query count for an N-link `$et` page is constant (1) vs the
  old `1 + 4N`; benchmark large cold `$ce`/`$et` reads on Postgres.

## Rollout order

1. Schema + write-path populating new columns (forward-compatible; old read path still valid).
2. Backfill historical data.
3. Flip read path behind the flag; verify parity.
4. Remove the N+1 loop from the hot path after bake (keep fallback for NULL targets).

## As-built notes

Implemented on branch `condron/read-optimization`. Deviations from the plan above:

- **No feature flag.** The read path was made unconditionally safe instead: it `LEFT JOIN`s the target and, per
  row, takes the self-join result when `link_target_position` is present and falls back to the per-link
  `ResolveLink` when it is `NULL`. Legacy/user-authored links therefore stay correct with no flag and no
  staged cutover. A populated pointer to a now-missing/hidden target resolves to a null event (link preserved),
  matching the prior `ResolveLink`-returns-null behaviour.
- **Visibility materialized as a per-stream floor**, computed inline in the join from
  `streams.version`/`max_count`/`truncate_before` (`GREATEST` on Postgres, scalar `MAX` on SQLite) plus the
  existing `streams.deleted`. `$maxAge` remains unenforced (clock-driven), exactly as before.
- **Metadata mirroring** lives in `MirrorMetadataToStreamRow` (`Streams.Metadata.cs`), called from
  `WriteMetadataEvent` (soft-delete/recreate) and from `AppendToStreamCore` on direct metastream appends. It
  upserts: metadata set before the stream exists (e.g. `SetStreamMetadata` with `NoStream`) creates a
  placeholder `version -1` header row carrying the columns.
- **No backfill / no existing-DB migration.** There is no deployed base, so fresh databases get the new
  columns directly from `CREATE TABLE` and no historical data needs materializing. The earlier
  `BackfillVisibilityColumns` migration and the idempotent `ALTER`/pragma column-adds were removed. (The
  per-link `ResolveLink` fallback remains, but only for genuinely pointerless links — user-authored `$>`
  events written directly by a client, which never carry a `link_target_position`.)
- **Tests:** `tests/API/Grpc/category_and_event_type_reads_respect_source_visibility.cs` covers
  `$et`/`$ce` resolution, `maxCount`/`truncateBefore` trimming, and hiding after a contained source stream is
  tombstoned (hard delete) or soft-deleted, on both projection types. Full gRPC suites pass on SQLite and
  Postgres (216 each); ReactiveDomain/Application suites green on both backends.
