# #11 — scavenge / compaction: design + plan

## The load-bearing insight

Logical truncation **already exists**. The `streams` table carries `max_age`, `max_count`,
`truncate_before`, and every read gates on a computed **visibility floor**
(`SqliteStorageEngine.VisibilityFloorExprFor`):

```
MAX(COALESCE(truncate_before, 0),
    CASE WHEN max_count > 0 THEN version - max_count + 1 ELSE 0 END)
```

Reads return an event only when `state = StateActive` **and** `stream_version >= floor`
(`Streams.Read.cs:288`). Soft-deleted (`state=1`) and hard-deleted (`state=2`) streams read as
NotFound/Deleted — none of their events are visible.

**Therefore scavenge is safe by construction:** it only ever deletes rows that are *already
invisible* to every read path. A correctly-scoped scavenge cannot change any read result — the
only thing it changes is bytes on disk and `$all` position density (gaps, which are already legal:
positions are monotonic, not contiguous).

## What is reclaimable (the predicate)

The `messages` table holds three physical row kinds per user append: the user event, its
`$et-<type>` link row, and its `$ce-<category>` link row (link rows carry `link_target_position`
= the user event's global `position`). Reclaimable rows:

1. **Below-floor user events** — for each `StateActive` stream, rows with
   `stream_version < floor(stream)`. These are the events `truncate_before` / `max_count` already
   hide. (`max_age` is time-based; phase 2 — needs a clock and is subtler.)
2. **Deleted-stream user events** — every event row of a `StateSoftDeleted` or `StateHardDeleted`
   stream. Keep the `streams` row and the metastream tombstone/marker so lifecycle state and
   `$streamHardDeleted`/`$streamSoftDeleted` history survive.
3. **Orphaned link rows** — any `$et`/`$ce` row whose `link_target_position` is one of the user
   events deleted in (1)/(2). They already resolve to null/skip on read (`Streams.Read.cs` link
   resolution tolerates a missing target); remove them so the projection streams shrink too.

Nothing else is touched: at-or-above-floor events, active-stream tails, metastreams, and the
`$streams` index entries all stay.

## Safety / correctness obligations

- **Online-safe via the serial writer.** All mutation already funnels through the capacity-1
  `PartitionWriter` serial `RunLoop` (`Streams.PartitionWriter.cs`). Route scavenge as a
  `WriteMessage` variant so it runs *between* appends, never concurrent with one — no new locking
  model, and the header/write-position caches stay coherent. Reads use a separate deferred read
  transaction; WAL lets them run against the pre-delete snapshot and see the post-delete state on
  their next transaction — both are correct because deleted rows were invisible in both.
- **Floor is read under the same transaction** that deletes, so a concurrent `SetStreamMetadata`
  that *raises* the floor can only make more rows reclaimable next run, never fewer this run; one
  that *lowers* `truncate_before` (allowed? — verify against metadata rules) must be ordered before
  scavenge reads the floor. Serial-writer routing gives this for free.
- **`$all` catch-up.** A subscription parked on a scavenged position resumes at the next surviving
  `position > checkpoint` — correct, because the scavenged positions were invisible. No checkpoint
  rewrite needed. (RD read models replay `$all` from Start and keep no durable position, so even the
  pathological "resume inside a reclaimed gap" case is currently unreachable — documented, not relied on.)
- **The predicate must exactly mirror the read floor.** `VisibilityFloorExprFor` is the single
  source of truth; scavenge SQL must call the *same* engine expression (not a re-derived copy) so a
  future floor change can't desync reclamation from visibility. `Streams.Read.cs:275` already flags
  this "any change to one must change the other" coupling — bind scavenge to the same method.

## Reclaiming file space

Deleting rows frees pages inside the DB file but does not shrink it. Report both:
- **rows/events reclaimed** — cheap, from the DELETE row counts.
- **file bytes** — `PRAGMA page_count * page_size` before/after; run `PRAGMA incremental_vacuum`
  (set `auto_vacuum=INCREMENTAL` at create) or a full `VACUUM` in an explicit maintenance window
  (VACUUM takes a global lock and rewrites the file — offline/maintenance only, never mid-serve).
  Postgres: `VACUUM` reclaims to the free-space map; `VACUUM FULL` rewrites and locks.

## Phasing

- **Phase 1 (this change): reclamation core + safety proof.** Engine-level scavenge that, in one
  write transaction, deletes below-floor and deleted-stream user events + their orphaned link rows
  and returns a `{streamsScavenged, eventsReclaimed, linkRowsReclaimed}` report. Integration test on
  Sqlite: seed a stream, set `truncate_before` / soft-delete another, snapshot every visible read,
  scavenge, assert (a) every read is **byte-identical** before/after, (b) row count dropped by the
  expected amount, (c) `$all` and `$ce`/`$et` still resolve. No VACUUM, no gRPC surface yet.
- **Phase 2:** per-stream `keep-last-N` / `truncate-before` marker ergonomics (already expressible
  via `$maxCount`/`$tb` metadata — mostly a test-and-document pass) + `max_age`; incremental-vacuum
  space reporting.
- **Phase 3:** gRPC admin op (`Scavenge(partition)`), routed through the writer; Postgres parity
  (same predicate, `~`/`VACUUM` dialect); online vs maintenance-mode switch; space-reclaimed report
  surfaced to the caller.

## Status

Design grounded in the live schema + read/write paths. Phase 1 is safe-by-construction (deletes
only already-invisible rows) and independently testable; Phases 2–3 add ergonomics, space
reclamation, and the remote surface. Physical deletion in an event store — land each phase as a
reviewed change with the read-equality test as the gate.
