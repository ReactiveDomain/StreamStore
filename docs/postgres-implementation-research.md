# PostgreSQL Implementation Research

_Date: 2026-06-18. Companion to [postgres-implementation-plan.md](postgres-implementation-plan.md). Captures parity evaluation findings, expert sources, alternatives considered, and nuance for future decisions._

## Purpose

StreamStore's SQLite implementation encodes technology-specific choices (WAL snapshot pinning, per-append `MAX(position)`, `Serializable` transactions) that do not translate literally to PostgreSQL. This document records **why** the implementation plan chose what it chose, with links for revisiting decisions (Phase 3 read models, multi-writer, partitioning, etc.).

**Scale target:** millions of events, tens of thousands of user streams (~2–3× `messages` rows due to `$et-`/`$ce-` index links).

---

## Executive summary

| Area | Decision | Confidence |
|---|---|---|
| Schema | Port `streams` + `messages` verbatim (with `bigint` types) | High |
| Writes | Single-writer channel + in-process counter + session advisory lock | High |
| Isolation | `READ COMMITTED` + named UNIQUE constraints | High |
| Position assignment | In-process counter; no Postgres `SEQUENCE` | High |
| Subscriptions | Long-lived read connection; MVCC; no WAL hacks | High |
| Error mapping | `23505` routed by `ConstraintName` | High |
| Read scale | PK on `position` sufficient; optional metadata index | Medium — validate with EXPLAIN |
| Throughput | Single-connection ceiling; measure before production sizing | Medium — benchmark TBD |

---

## SQLite assumptions and Postgres equivalents

| SQLite choice | Why it existed | Postgres equivalent | Port? |
|---|---|---|---|
| `PRAGMA journal_mode = WAL` | Concurrent read/write | MVCC (default) | **No** — not needed |
| Read connections `ReadWrite` | Attach WAL `-shm` for live visibility | Normal read connections | **No** — Postgres-specific workaround |
| Fresh read connection per subscription catch-up | WAL snapshot pinning ([subscription-live-delivery.md](subscription-live-delivery.md)) | Long-lived connection; fresh `SELECT` per wake | **Invert** — simpler on Postgres |
| `BeginTransaction(deferred: true)` on reads | Avoid write lock on ReadWrite conns | Autocommit `SELECT` or `BEGIN READ ONLY` | Adapt |
| `SELECT MAX(position)` every append | Get global high-water | `_nextPosition` counter; `MAX` once at startup | **Replace** on write path |
| `AUTOINCREMENT` on `position` | Monotonic global log | App-assigned `bigint` via counter | **Replace** |
| `IsolationLevel.Serializable` | Writer-writer safety | `READ COMMITTED` + UNIQUE + single-writer | **Drop** to RC |
| `SqliteException` code 19 | UNIQUE violation | `PostgresException` `23505` by constraint name | Map |
| Custom `regexp()` UDF | Filtered subscriptions | `subject ~ pattern` | Adapt operand order |
| `BackupDatabase()` | SQLite online backup | `pg_dump` / replication (ops) | Defer |
| FK not enforced (`foreign_keys` off) | SQLite default | FK enforced | Ensure stream-before-messages order |
| Soft delete (rows remain) | ESDB semantics | Same | Keep; ops concern at scale |

---

## Fixed decision 1: Single-writer

### What we chose

All mutations serialized through existing capacity-1 `Channel<WriteMessage>` on one dedicated write connection. No concurrent Postgres writers in v1.

### Why

- Matches proven SQLite design in [`Streams.cs`](../src/Grpc/Streams.cs).
- Eliminates cross-writer position races and OCC complexity.
- Expert event-store guidance: UNIQUE constraints handle conflicts; app-level single-writer is acceptable when throughput fits one connection ([Derzhavets](https://timderzhavets.com/blog/building-a-production-ready-event-store-with-postgresql/), [Practical Developer](https://the-practical-developer.online/posts/event-sourcing-postgres-pragmatic-approach/)).

### What single-writer fixes

- Cross-writer duplicate `position` assignment
- Writer-writer `Serializable` / SSI abort storms
- Idempotency recovery interleaving with concurrent appends

### What single-writer does NOT fix

- Partial commit within one append batch (still need atomic txn)
- Subscription visibility (read-side concern)
- Counter bug advancing before commit
- Index-link id collision ([EVALUATION.md](../EVALUATION.md) §1)

### Alternatives considered

| Alternative | Why rejected for v1 |
|---|---|
| Multiple writers + row locks | Requires sequence/OCC redesign; Marten complexity |
| `SELECT FOR UPDATE` on stream row | Holds lock for full txn including index links; caps throughput ([Derzhavets](https://timderzhavets.com/blog/building-a-production-ready-event-store-in-postgresql/)) |
| Postgres advisory lock only (no channel) | Channel still needed for in-process gRPC concurrency |

### Revisit when

- Phase 3 multi-stream commit needs cross-stream atomicity at higher throughput
- Measured single-connection ceiling blocks production

---

## Fixed decision 2: In-process position counter

### What we chose

Field `_nextPosition` on `Grpc.Streams` write loop:

| Event | Behavior |
|---|---|
| Startup (after lock) | `_nextPosition = COALESCE(MAX(position), 0)` |
| Start append txn | `local position = _nextPosition`; `++position` per insert |
| Commit | `_nextPosition = local position` |
| Rollback | `_nextPosition` unchanged (gaps OK) |

Remove `SELECT MAX(position)` from `GetOrCreateStreamHeader` ([`Streams.Append.cs`](../src/Grpc/Streams.Append.cs) lines 439–453). SQLite already does in-batch `++position` after the `MAX` fetch.

### Why

- Per-append `MAX(position)` is O(n) at millions of rows — performance blocker, not just convenience.
- Under single-writer, in-process counter is **correct** without DB coordination.
- Avoids Postgres `nextval()` non-transactional gap issues ([Marten #4749](https://github.com/JasperFx/marten/issues/4749), [#4765](https://github.com/JasperFx/marten/issues/4765)).

### Critical integrity rule

**Never advance `_nextPosition` before commit.** Gaps from failed txns are acceptable; duplicates are not. UNIQUE PK on `position` catches counter bugs.

### Alternatives considered

| Alternative | Why rejected |
|---|---|
| `GENERATED ALWAYS AS IDENTITY` on `position` | Conflicts with multi-row insert per batch assigning explicit positions; harder to keep atomic with index links |
| Postgres `SEQUENCE` / `nextval()` | Gaps on rollback; must check version before `nextval` anyway; counter is simpler under single-writer |
| Cached `MAX` on `streams.position` column | Column is per-stream last position, not global high-water — wrong semantic for `$all` |
| `pg_advisory_xact_lock` per append | Unnecessary with single-writer + channel |

### Revisit when

- Multi-writer needed → sequence or DB function ([Marten `mt_quick_append_events`](https://github.com/JasperFx/marten/blob/master/src/Marten/Events/Schema/QuickAppendEventFunction.cs))
- Gaps in `position` become problematic for consumers (unlikely — ESDB uses commit position similarly)

---

## Fixed decision 3: Session advisory lock

### What we chose

`pg_try_advisory_lock(fixed_bigint_key)` on dedicated write connection at startup. Held for life of connection. Second StreamStore process fails fast.

### Why

- In-process counter is per-process; two instances → duplicate positions without cross-process lock.
- Session lock correct for **long-held lease** on **dedicated non-pooled** connection ([Vlad Mihalcea](https://vladmihalcea.com/how-do-postgresql-advisory-locks-work/), [MonPG](https://monpg.app/blog/postgresql-advisory-locks)).
- Lock releases on connection drop (crash recovery) ([PostgreSQL explicit locking](https://www.postgresql.org/docs/current/explicit-locking.html)).

### Pitfalls (documented for ops)

| Pitfall | Mitigation |
|---|---|
| **PgBouncer transaction pooling** + session lock = lock inherited by next client ([Snowinch](https://www.snowinch.com/en/blog/postgres-advisory-lock-connection-pool-leak)) | Write connection bypasses PgBouncer or uses session pooling |
| Advisory lock **does not survive failover** ([MonPG](https://monpg.app/blog/postgresql-advisory-locks)) | On failover: reconnect, re-acquire lock, rehydrate counter |
| Blocking `pg_advisory_lock` forever | Use `pg_try_advisory_lock`; fail startup or HealthCheck |
| Lock without UNIQUE constraints | Constraints remain source of truth; lock is coordination only ([MonPG](https://monpg.app/blog/postgresql-advisory-locks)) |

### Alternatives considered

| Alternative | Why rejected for v1 |
|---|---|
| `pg_advisory_xact_lock` (transaction-scoped) | Writer lease spans many transactions |
| Lease table + `FOR UPDATE` | Extra schema; same semantics |
| `message-db` per-stream `pg_advisory_xact_lock(hashtext(stream))` ([Nordfjord](https://nordfjord.io/sql-event-store-maybe-not/)) | Multi-writer pattern; overkill with global single-writer |
| No DB lock (deploy discipline only) | Corruption risk if two instances misconfigured |

### Revisit when

- Active/passive HA with automatic failover — may need lease table with heartbeat for split-brain detection
- Read replicas with write forwarding

---

## Research area: Transaction isolation

### Decision

`READ COMMITTED` on write connection (Postgres default). Drop SQLite `IsolationLevel.Serializable` unless conformance tests fail.

### Expert sources

- [PostgreSQL §13.2 Transaction Isolation](https://www.postgresql.org/docs/current/transaction-iso.html) — RC default; each statement sees commits before statement began
- [Derzhavets: event store at scale](https://timderzhavets.com/blog/building-a-production-ready-event-store-with-postgresql/) — UNIQUE on `(stream_id, version)` is the OCC mechanism
- [Practical Developer: event sourcing Postgres](https://the-practical-developer.online/posts/event-sourcing-postgres-pragmatic-approach/) — append with expected version; catch `23505`
- [dba.stackexchange: RR vs Serializable](https://dba.stackexchange.com/questions/284744/postgres-repeatable-read-vs-serializable) — Serializable adds SSI overhead and `40001` retries

### Nuance

With single-writer + advisory lock, writer-writer anomalies are already impossible. `READ COMMITTED` minimizes lock duration. UNIQUE constraints are the corruption backstop.

`REPEATABLE READ` on **read** connections would **freeze snapshot** and break live subscriptions — do not use for subscription loops.

### Revisit when

- Test failure indicates phantom read affecting append expected-version check within multi-statement txn
- Cross-stream invariant needs serializable batch (Phase 3)

---

## Research area: Subscriptions and read visibility

### Decision

Long-lived read connection per subscription. Fresh `SELECT` per wake. `READ COMMITTED` (default). No SQLite WAL connection recycling on Postgres path.

### Expert sources

- [PostgreSQL MVCC](https://www.postgresql.org/docs/current/transaction-iso.html) — committed rows visible to next statement
- [Heroku: PostgreSQL concurrency](https://devcenter.heroku.com/articles/postgresql-concurrency) — readers don't block writers; xmin visibility after commit
- [subscription-live-delivery.md](subscription-live-delivery.md) — SQLite bug context (WAL snapshot pinning)

### Nuance

SQLite needed ReadWrite connections + per-catch-up connection refresh because ReadOnly SQLite connections freeze WAL snapshot. Postgres MVCC does not have this problem — porting the workaround would add churn without benefit.

`GetMaxLogPosition()` (`SELECT MAX(position)`) on read path for subscribe-from-end is acceptable at low frequency under single-writer.

### Fallback (only if tests fail)

- Periodic connection refresh (interval-based, not per-iteration)
- `LISTEN/NOTIFY` on append (likely overkill v1)

---

## Research area: Read-side scale and indexing

### Decision

Keep `messages.position` as `bigint PRIMARY KEY`. Keep `UNIQUE (stream_id_internal, stream_version)`. Optionally add `(stream_id_internal, type, stream_version DESC)` for metadata if benchmarks show need. Defer `(type, position)` unless filtered `$all` times out.

### Expert sources

- [kspeakman: event storage in Postgres](https://dev.to/kspeakman/event-storage-in-postgres-4dk2) — `SequenceNum` PK for global reads; `(StreamId, Version)` UNIQUE for stream reads
- [Derzhavets: production event store](https://timderzhavets.com/blog/building-a-production-ready-event-store-with-postgresql/) — `global_position BIGSERIAL PK`; index on `(stream_id, version)`
- [Marten optimizing.md](https://github.com/JasperFx/marten/blob/master/docs/events/optimizing.md) — `(type, seq_id)` index only when sparse filters timeout; adds write latency
- [dba.stackexchange: huge event logging](https://dba.stackexchange.com/questions/14393/huge-database-logging-of-event-type-rows-and-ways-to-optimize-it) — partitioning at high sustained ingest

### Row multiplication

Each user append → ~2–3 `messages` rows (`$et-`, optional `$ce-` link). 1M user events ≈ 2–3M rows. Design choice for ESDB parity, not SQLite artifact.

### Scale ops (not v1 code)

- Tune `autovacuum` on `messages` (monotonic PK bloat)
- Partitioning by `position` or time at tens of millions ([EventFabric partitioning doc](https://github.com/hi-mind-ltd/eventfabric/blob/main/docs/partitioning.md) as reference)
- `bytea` TOAST for large payloads — monitor p95 read latency

### Validation

`EXPLAIN (ANALYZE, BUFFERS)` at 1M–5M rows on `$all` forward and stream forward. Pass: index scan on `position` PK, not seq scan.

---

## Research area: Error mapping (`23505`)

### Decision

Catch `Npgsql.PostgresException`; route by `SqlState` and `ConstraintName`. Do not map all `23505` to `WrongExpectedVersion`.

### Expert sources

- [PostgreSQL error codes](https://www.postgresql.org/docs/current/errcodes-appendix.html) — `23505` = `unique_violation`; `ConstraintName` since 9.3
- [Npgsql PostgresException](https://www.npgsql.org/doc/api/Npgsql.PostgresException.html) — `SqlState`, `ConstraintName`
- [Haacked: specific DB exceptions](https://haacked.com/archive/2022/12/12/specific-db-exception/) — inspect constraint name, not catch-all
- [Krzywiec: event store part 2](https://wkrzywiec.is-a.dev/posts/053_event-store-part-2/) — UNIQUE on `(stream_id, version)`

### Mapping table

| Constraint | SQLSTATE | Handler |
|---|---|---|
| `uq_messages_stream_version` | `23505` | `WrongExpectedVersion` |
| `uq_messages_stream_event_id` | `23505` | Idempotency recovery |
| `messages_pkey` | `23505` | Internal error (counter bug) |
| FK on `stream_id_internal` | `23503` | Internal error |

### Known edge case

Same event id on two streams of same type → identical `$et-` link id → `uq_messages_stream_event_id` on index stream → surfaces as `WrongExpectedVersion` today ([EVALUATION.md](../EVALUATION.md) §1). Not fixed in Postgres port; document.

---

## Research area: Throughput and durability

### Decision

Accept single-connection write ceiling. Benchmark before production sizing. Keep `synchronous_commit = on`.

### Expert sources

- [Derzhavets](https://timderzhavets.com/blog/building-a-production-ready-event-store-with-postgresql/) — long-held locks cap writes/sec; batch per txn
- [Marten optimizing.md](https://github.com/JasperFx/marten/blob/master/docs/events/optimizing.md) — Quick append reduces round trips
- [Marten ScaleTesting](https://github.com/JasperFx/marten/blob/master/src/Marten.ScaleTesting/README.md) — benchmark methodology reference
- [PostgreSQL synchronous_commit](https://www.postgresql.org/docs/current/runtime-config-wal.html#GUC-SYNCHRONOUS-COMMIT) — `off` trades durability for speed

### Planning formula

```
user_events_per_sec ≈ commits_per_sec / avg_rows_per_user_event
avg_rows_per_user_event ≈ 2.0 – 2.5 (user + $et- + optional $ce-)
```

Order-of-magnitude: hundreds–low-thousands commits/sec per connection for small payloads (measure, don't assume).

### Integrity hierarchy (expert consensus)

1. Atomic transactions (all rows in batch or none)
2. UNIQUE constraints (OCC + idempotency)
3. `synchronous_commit = on` (durability)
4. Coordination (channel, counter, advisory lock) — enables safe RC, removes hot-path scans

---

## Marten reference (local repo)

Local path: `C:\Users\chris\code\repos\JasperFx\marten`

### Applied lessons

| Marten pattern | StreamStore mapping |
|---|---|
| `seq_id` PK + `(stream_id, version)` UNIQUE | `messages.position` PK + `(stream_id_internal, stream_version)` UNIQUE |
| `mt_streams.version` head | `streams.version` |
| UNIQUE-based OCC | Same |
| `EnableBigIntEvents` | Use `bigint` from day one |
| Optional `(type, seq_id)` index | Defer `(type, position)` |

### Rejected for v1

| Marten pattern | Why |
|---|---|
| `mt_quick_append_events` stored proc | Optimization post-port |
| JSONB `data` | Keep `bytea` for ESDB wire parity |
| `mt_event_progression` | gRPC subscription cursors, not Marten daemon |
| Per-tenant sequences / partitioning | Multi-writer / multi-tenant — out of scope |
| Bulk COPY append | Seeding only |

### GitHub issues reviewed

| Issue | Lesson | Applies to StreamStore? |
|---|---|---|
| [#4749](https://github.com/JasperFx/marten/issues/4749) | Sequence gaps after failed OCC stall consumers using `last_value` | **No** — no sequences; counter advanced on commit only |
| [#4765](https://github.com/JasperFx/marten/issues/4765) | Version check before `nextval` | **N/A** — no `nextval` |
| [#4705](https://github.com/JasperFx/marten/issues/4705) | Per-tenant sequences break global high-water | **N/A** — no per-tenant sequences |
| [#4665](https://github.com/JasperFx/marten/issues/4665) | Interleaved tenant seq_ids complicate catch-up | **N/A** |

### Key local files

- `src/Marten/Events/Schema/EventsTable.cs`
- `src/Marten/Events/Schema/StreamsTable.cs`
- `src/Marten/Events/Schema/QuickAppendEventFunction.cs`
- `docs/events/optimizing.md`
- `src/Marten.ScaleTesting/README.md`

---

## Other expert references

| Source | Topic | URL |
|---|---|---|
| PostgreSQL transaction isolation | RC, MVCC, SSI | https://www.postgresql.org/docs/current/transaction-iso.html |
| PostgreSQL explicit locking | Advisory locks | https://www.postgresql.org/docs/current/explicit-locking.html |
| PostgreSQL error codes | `23505`, etc. | https://www.postgresql.org/docs/current/errcodes-appendix.html |
| Npgsql PostgresException | `SqlState`, `ConstraintName` | https://www.npgsql.org/doc/api/Npgsql.PostgresException.html |
| MonPG | Advisory lock pitfalls | https://monpg.app/blog/postgresql-advisory-locks |
| Snowinch | PgBouncer + session locks | https://www.snowinch.com/en/blog/postgres-advisory-lock-connection-pool-leak |
| Vlad Mihalcea | Advisory locks | https://vladmihalcea.com/how-do-postgresql-advisory-locks-work/ |
| Derzhavets | Event store at scale | https://timderzhavets.com/blog/building-a-production-ready-event-store-with-postgresql/ |
| kspeakman | Event storage in Postgres | https://dev.to/kspeakman/event-storage-in-postgres-4dk2 |
| Practical Developer | Pragmatic event sourcing | https://the-practical-developer.online/posts/event-sourcing-postgres-pragmatic-approach/ |
| Nordfjord | SQL event store + advisory lock per stream | https://nordfjord.io/sql-event-store-maybe-not/ |
| Haacked | Constraint-specific catch | https://haacked.com/archive/2022/12/12/specific-db-exception/ |
| Krzywiec | Event store schema + OCC | https://wkrzywiec.is-a.dev/posts/053_event-store-part-2/ |

---

## Open items (validate during implementation)

- [ ] `READ COMMITTED` passes full conformance (escalate isolation only if test fails)
- [ ] Live subscription tests with long-lived read connection
- [ ] `EXPLAIN ANALYZE` at 1M–5M rows
- [ ] Throughput benchmark (commits/sec, user events/sec)
- [ ] Crash recovery + second-instance lock tests
- [ ] Metadata index needed? (profile `Streams.Metadata.cs` hot path)
- [ ] Index-link collision decision ([EVALUATION.md](../EVALUATION.md) §1) — separate from port

---

## Phase 3 items explicitly out of scope

- Marten-style integrated SQL read models
- `IStreamStoreConnection` v2 / multi-stream commit
- New protobuf definitions
- Table partitioning in application code
- Multi-writer Postgres (single database, single schema)
- Replacing `bytea` with JSONB

**See also:** [postgres-schema-partitioning-evaluation.md](postgres-schema-partitioning-evaluation.md) — register-first; max 32 active partitions; read pool per partition; default schema `default`.

These may reuse research in this document when evaluated later.
