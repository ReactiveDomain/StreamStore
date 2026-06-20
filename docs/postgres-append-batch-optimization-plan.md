# Postgres append batch optimization plan

_Date: 2026-06-19. Context: [test-load-analysis.md](test-load-analysis.md), [postgres-implementation-research.md](postgres-implementation-research.md). Inspired by Marten Quick Append, re-derived for StreamStore’s single-writer + ESDB index semantics._

## Goal

Reduce Postgres append latency from **O(events × round_trips)** to **O(1) client round trips per gRPC append request**, while keeping:

- ESDB parity (`$et-` / optional `$ce-` link rows)
- Existing UNIQUE constraints + idempotency cold path
- In-process `_nextPosition` (no per-append `MAX(position)`)
- Single-writer advisory lock + capacity-1 write channel

**Success metric:** 100-event append drops from ~200–300 Npgsql round trips to **1** (or **2** including a rare cache-miss prefetch). gRPC Postgres fast tier should move from ~**360 logical events/s** toward **1k–3k+** on Docker (still below Sqlite in-process; gap dominated by TCP + 2–3× row amplification, not chatter).

---

## Is “one query + one bulk write per request” correct?

**Yes, as the client↔Postgres contract** — with precise wording:

| Layer | Target |
| --- | --- |
| **C# → Postgres round trips** | **1** hot path (stored procedure call **or** one batched command batch) |
| **SQL statements inside that trip** | Several is fine — they run server-side without network latency |
| **Rows written** | Still **2–3 × N** `messages` rows (ESDB index design); bulk **INSERT**, not one row per round trip |
| **COMMIT** | **1** per append request (unchanged) |

What we have today:

```
1 transaction ✓
1 COMMIT ✓
2–3 ExecuteNonQuery × N events ✗  ← smoking gun
GetOrCreateStreamHeader SELECT × N events ✗
```

What “golden” looks like:

```
[optional cache miss] 1 prefetch SELECT (batched IN list) — rare after warm-up
1 CALL streamstore_append_batch(...)  — includes OCC, bulk INSERT, stream UPDATEs, COMMIT
_nextPosition += row_count in C# on success
update in-memory stream header cache
```

Idempotency **cold path** (`23505` on `uq_messages_stream_event_id`) may add **1 extra round trip** — acceptable; not hot path.

Delete, tombstone, metadata, soft-delete: **separate** optimize later; append is 95% of conformance load.

---

## First principles: single-writer advantages Marten doesn’t have

StreamStore already guarantees:

1. **Capacity-1 write channel** — one append executes at a time in-process ([`Streams.cs`](../src/Grpc/Streams.cs)).
2. **Session advisory lock** — one Postgres writer per database ([`Streams.Storage.cs`](../src/Grpc/Streams.Storage.cs)).
3. **`_nextPosition` on commit** — authoritative global position without `nextval` or per-append scans.

Therefore we can maintain an **authoritative in-process write cache** that Marten cannot (multi-session, pooled writers):

| Cached state | Updated when | Eliminates |
| --- | --- | --- |
| `(stream hashed id → id_internal, version)` | Every successful append / stream create | Per-event `SELECT streams` |
| `_nextPosition` | Every commit | Already done |
| Optional: `$et-{type}` / `$ce-{cat}` header entries | Same | Per-event index stream lookups |

**Invariant:** write loop is single-threaded consumer → cache needs no locking beyond write-loop thread. Invalidate entry only on stream delete/tombstone (update cache in those code paths too).

After warm-up, **most appends need zero read queries** before write.

---

## Work per append request (unchanged semantics)

For batch of **N** user events on stream **S**:

1. **OCC** — compare expected version vs cached (or DB on cache miss) tail revision.
2. **Ensure streams exist** — user **S**, each distinct `$et-{type}`, optional `$ce-{category}` if `S` contains `-`.
3. **Assign positions** — contiguous block `[P+1 .. P+R]` where `R = N × (2 or 3)` link rows.
4. **Bulk INSERT** `R` rows into `messages`.
5. **Bulk UPDATE** `streams.version` (and position column if stored per-stream) for each touched stream.
6. **Soft-delete metadata** edge cases — rare; can remain procedural tail or second micro-call.

**C# pre-compute (keep out of DB):**

- Link event IDs via existing `DeterministicGuidGenerator` (UUID v5) — **must match current algorithm byte-for-byte**.
- User event IDs, types, payloads from gRPC.

**Server-side compute:**

- User stream revisions `rev₀+1 … rev₀+N`.
- Link payloads `{rev}@{originalName}`.
- Global `position` assignment from `p_start_position` passed in (C# sends `_nextPosition`; proc assigns `+1..+R`; C# sets `_nextPosition = returned_final` on success).

---

## Recommended architecture: stored procedure (primary) + write cache (always)

### Why stored procedure over C# unnest alone

| Approach | Round trips | Notes |
| --- | ---: | --- |
| Current loop | 2–3 × N | Unacceptable on Postgres |
| C# `INSERT…SELECT unnest` + batched UPDATE | 1–3 | Good; still ships many parameters from app |
| **`streamstore_append_batch()`** | **1** | Marten-proven; OCC + inserts + updates atomic; parameters as arrays |

Single writer makes **passing `_nextPosition` into the function** safe: no other session can interleave positions. Function must still **`RAISE` on OCC failure before any INSERT** (Marten [#4749](https://github.com/JasperFx/marten/issues/4749) lesson — don’t consume sequence/counter on rejected append).

### Function signature (sketch)

```sql
CREATE OR REPLACE FUNCTION streamstore_append_batch(
    p_user_stream_id         text,
    p_user_stream_original   text,
    p_expected_version       bigint,   -- -1 NoStream, -2 Any, -3 StreamExists, >=0 revision

    p_event_id               bytea[],
    p_event_type             text[],
    p_content_type           text[],
    p_data                   bytea[],
    p_metadata               bytea[],

    p_et_link_event_id       bytea[],  -- precomputed in C#, length N
    p_ce_link_event_id       bytea[],  -- NULL or length N when category links enabled

    p_start_position         bigint,   -- current _nextPosition; assigns (start+1 .. start+R)

    p_created_utc            text[]     -- optional; or now() per row in proc
)
RETURNS TABLE (
    current_revision bigint,
    final_position   bigint,
    rows_inserted    int
)
LANGUAGE plpgsql;
```

**Internal steps (single transaction, implicit in function):**

1. Resolve user stream header (from `streams` or INSERT new) — **1 indexed lookup**.
2. **OCC gate** — if mismatch, `RAISE` with SQLSTATE mapped to app (`23505` / custom `SS001`).
3. Resolve / create `$et-` stream headers for **distinct types in batch** (loop types once, not per event).
4. If category links: resolve / create `$ce-` header once.
5. **`INSERT INTO messages … SELECT … FROM unnest(...)`** — all user + link rows in **one statement** (or two: user rows + link rows if clearer).
6. **`UPDATE streams SET version = …`** — user stream once; each index stream once with aggregated delta.
7. Return `(revision, final_position, R)`.

Category link predicate: `p_user_stream_original LIKE '%-%'` (same as today).

### C# integration

```text
AppendToStreamCore (Postgres):
  1. Build arrays from event list (same as today’s loop body, no DB)
  2. Compute et/ce link UUIDs in C# (DeterministicGuidGenerator)
  3. If stream headers not in cache → one batched ensure (see Phase 1)
  4. CALL streamstore_append_batch(...) via NpgsqlCommand
  5. On success: update cache + _nextPosition from result
  6. On 23505 event_id → existing RetryAppendStrippingIdempotentEvents (may fall back to legacy path initially)
```

Keep **legacy loop** behind feature flag or `UseBatchAppend` storage option until parity proven.

---

## Phase plan

### Phase 0 — Write header cache (C# only, both backends)

**Scope:** [`GetOrCreateStreamHeader`](../src/Grpc/Streams.Append.cs) → cache-first.

- Add `Dictionary<string, (long IdInternal, long Version)>` on `Streams`, write-loop thread only.
- On hit: return cached `(id_internal, version)` — **skip SELECT**.
- On miss: existing SELECT/INSERT; populate cache.
- On successful append: update versions for all streams touched.
- On delete/tombstone: remove or refresh entries.

**Expected win:** ~1 SELECT × N events removed even before bulk insert (especially `$et-` with repeated type `"-"`).

**Tests:** existing conformance; no behavior change.

---

### Phase 1 — Bulk INSERT + batched stream UPDATE (C# transaction, Postgres)

**Scope:** Replace per-event `ExecuteNonQuery` with:

```sql
INSERT INTO messages (...)
SELECT * FROM unnest($1::bytea[], $2::bigint[], ...);

UPDATE streams AS s SET version = v.new_version
FROM unnest($stream_ids, $new_versions) AS v(id_internal, new_version)
WHERE s.id_internal = v.id_internal;
```

Still one `BeginWriteTransaction` / `Commit` from C#; use **Npgsql batch** or single command with multiple statements.

**Expected win:** 1–3 round trips per batch without proc yet.

**Tests:** Capabilities Postgres + full gRPC conformance.

---

### Phase 2 — `streamstore_append_batch` stored procedure (Postgres primary path)

**Scope:**

- Add function via schema migration in [`InitializePostgresSchema`](../src/Grpc/Streams.Storage.cs) or Weasel-style versioned SQL.
- Wire Postgres append path to single `CALL`.
- Map OCC / constraint errors to existing gRPC responses.
- CI: keep `postgres-no-max-position-grep`; add **`postgres-no-per-event-executenonquery-grep`** on append path.

**Tests:**

- All existing conformance (correctness).
- Capabilities: extend `postgres_writer_lock_and_counter` for batch position continuity.
- Manual: 100- and 1000-event append timing vs Phase 0 baseline.

---

### Phase 3 — Sqlite parity (no stored proc required)

Sqlite is in-process; Phase 0 cache + Phase 1 unnest/batch in C# is sufficient. **Do not** port PL/pgSQL to SQLite — shared bulk-insert helper, backend-specific SQL generation.

---

### Phase 4 — Optional further optimizations (later)

| Item | When |
| --- | --- |
| `COPY` ingest for RD 3k/50k saves | Seeding / bulk import only |
| In-proc link UUID in Postgres (`uuid-ossp` / pgcrypto) | Only if C# precompute is profiling hot (unlikely) |
| Collapse `$et`/`ce` to side tables | Breaking ESDB parity — **out of scope** |
| Read-path subscription batching | Separate effort |

---

## What “1 + 1” means in practice (checklist)

For a **cache-warm** append of N events:

- [ ] **0–1 reads** — 0 if all stream headers cached; 1 batched `SELECT … WHERE id = ANY($ids)` on miss
- [ ] **1 write call** — `streamstore_append_batch` **or** one Npgsql batch with bulk INSERT + UPDATE
- [ ] **1 commit**
- [ ] **0 per-event round trips**

Not required:

- Single `INSERT` statement (unnest multi-row is enough)
- Single row per logical event (index links stay)

---

## Risks and mitigations

| Risk | Mitigation |
| --- | --- |
| Link UUID drift if moved to SQL | Keep UUID v5 in C#; pass arrays |
| OCC race (theoretical second writer) | Advisory lock + doc; function checks version first |
| Idempotency strip path | Retain legacy partial-batch handler until batch-aware retry |
| Soft-delete metadata append | Handle in proc tail or short follow-up statement same transaction |
| Function migration drift | Version function name; schema test in Capabilities |
| Position gap on failed OCC | Check expected version **before** assigning positions (Marten MT003 pattern) |

---

## Decision summary

| Question | Answer |
| --- | --- |
| Is one client round trip per request the right target? | **Yes** |
| Is one COMMIT per request enough? | **Already yes** — problem is intra-txn chatter |
| Stored procedure? | **Strongly yes** for Postgres hot path |
| Bulk writes? | **Yes** — unnest multi-row INSERT + grouped stream UPDATEs |
| Cache? | **Yes** — single writer makes this safe and high-value |
| Marten difference? | We keep 2–3× rows/event; we gain more from cache + single writer than Marten needs |

**Next implementation step:** Phase 0 (header cache) — small diff, immediate SELECT reduction, no SQL migration. Phase 2 (stored proc) is the main payoff for conformance suite Postgres time.
