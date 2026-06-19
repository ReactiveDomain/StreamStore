# PostgreSQL Implementation Plan

_Date: 2026-06-18. Scope: direct functional port of StreamStore SQLite persistence to PostgreSQL behind the existing gRPC `Streams` service. Research and rationale: [postgres-implementation-research.md](postgres-implementation-research.md)._

## Goal

Add PostgreSQL as a deploy-time storage backend for `Grpc.Streams`, preserving gRPC semantics and ReactiveDomain `IStreamStoreConnection` compatibility via `KurrentDBConnectionWrapper`. Target scale: **millions of events**, **tens of thousands of streams**.

## Fixed architecture decisions

| Decision | Specification |
|---|---|
| **Schema** | Keep `streams` + `messages` table shape (direct port from SQLite) |
| **Single-writer** | Capacity-1 write channel; one dedicated write `NpgsqlConnection`; `Pooling = false` on write |
| **Position counter** | In-process `_nextPosition` on write loop; advance **only on commit** |
| **Writer lock** | Session `pg_try_advisory_lock` on write connection at startup |
| **Isolation** | `READ COMMITTED` on write path (Postgres default) |
| **Integrity** | Named `UNIQUE` constraints; map `23505` by `ConstraintName` |
| **Subscriptions** | Long-lived read connections; **do not** port SQLite WAL workarounds |
| **Sequences** | **No** `nextval()` / `IDENTITY` for `position` — app assigns via counter |

## Write path contract

### Startup sequence

1. Open dedicated write `NpgsqlConnection` (no pool, no PgBouncer transaction pooling).
2. `SELECT pg_try_advisory_lock(@writerLockKey)` — if `false`, fail startup / refuse writes.
3. `SELECT COALESCE(MAX(position), 0) FROM messages` → set `_nextPosition`.
4. Start write loop on channel.

**Writer lock key:** fixed `bigint` constant (e.g. hash of `"StreamStore.Writer"`). Document in code.

### Per-append transaction

1. Dequeue from write channel (single consumer).
2. `BEGIN` (`READ COMMITTED`).
3. `GetOrCreateStreamHeader` — **no** `MAX(position)`; use local `position = _nextPosition`, then `++position` per insert (same as today in-batch).
4. Insert user event + `$et-` link + optional `$ce-` link; `UPDATE streams` version/position.
5. `COMMIT` on success → `_nextPosition = position` (final value from batch).
6. On rollback → `_nextPosition` unchanged.
7. Signal `_writeCompleted` for subscriptions.

### Error mapping

| Condition | Action |
|---|---|
| `23505` on `uq_messages_stream_version` | `RpcExceptions.WrongExpectedVersion` |
| `23505` on `uq_messages_stream_event_id` | Idempotency recovery (existing second-txn path) |
| `23505` on `messages_pkey` | Log + internal error (counter bug) |
| `23503` FK violation | Log + internal error |

## Read path contract

### Connections

- **Write:** one dedicated connection, holds advisory lock.
- **Read:** pooled `NpgsqlDataSource` or connection factory; `Pooling = true`.
- **No** `ReadWrite` workaround for reads (SQLite WAL-specific).

### Subscriptions

- Keep one long-lived read connection per subscription enumerator.
- Each catch-up pass: new `SELECT` (autocommit or short `READ COMMITTED` txn).
- **Do not** open fresh connection per catch-up iteration (SQLite-only fix).
- **Do not** use `REPEATABLE READ` on subscription read connections.

### Filters

- Prefix: `LIKE 'prefix%'` (unchanged).
- Regex: `subject ~ pattern` (Postgres operand order; SQLite UDF used `(pattern, input)`).

## Schema (Postgres DDL)

Mechanical port from [`src/Grpc/Streams.cs`](../src/Grpc/Streams.cs) `Initialize()`. Use `bigint` for version/position columns.

```sql
CREATE TABLE streams (
    id              text        NOT NULL,
    id_original     text        NOT NULL,
    id_internal     bigint      GENERATED ALWAYS AS IDENTITY PRIMARY KEY,
    version         bigint      NOT NULL DEFAULT -1 CHECK (version >= -1),
    position        bigint      NOT NULL DEFAULT -1,
    deleted         smallint    NOT NULL DEFAULT 0,
    max_age         bigint      NULL,
    max_count       bigint      NULL,
    CONSTRAINT uq_streams_id UNIQUE (id)
);

CREATE INDEX ix_id_original ON streams (id_original);

CREATE TABLE messages (
    event_id            bytea       NOT NULL CHECK (octet_length(event_id) = 16),
    stream_id_internal  bigint      NOT NULL REFERENCES streams (id_internal),
    stream_version      bigint      NOT NULL CHECK (stream_version >= 0),
    position            bigint      NOT NULL,
    created_utc         text        NOT NULL,
    type                varchar(128) NOT NULL,
    content_type        varchar(128) NOT NULL,
    data                bytea       NOT NULL,
    metadata            bytea       NOT NULL,
    CONSTRAINT messages_pkey PRIMARY KEY (position),
    CONSTRAINT uq_messages_stream_version UNIQUE (stream_id_internal, stream_version),
    CONSTRAINT uq_messages_stream_event_id UNIQUE (stream_id_internal, event_id)
);

-- Optional v1 additive index (metadata hot path):
-- CREATE INDEX ix_messages_stream_type_version
--   ON messages (stream_id_internal, type, stream_version DESC);
```

**Note:** `position` is **not** `GENERATED ALWAYS AS IDENTITY` — assigned by `_nextPosition` counter.

## Code changes (by file)

| File | Changes |
|---|---|
| [`StreamStore.csproj`](../src/StreamStore.csproj) | Add `Npgsql` package |
| [`Streams.cs`](../src/Grpc/Streams.cs) | Backend selection; `_nextPosition`; advisory lock; Postgres write/read factories; remove SQLite PRAGMAs for Postgres path |
| [`Streams.Append.cs`](../src/Grpc/Streams.Append.cs) | Remove per-append `MAX(position)` from `GetOrCreateStreamHeader`; `READ COMMITTED`; Postgres SQL + `23505` mapping |
| [`Streams.Read.cs`](../src/Grpc/Streams.Read.cs) | Postgres SQL; regex `~`; long-lived subscription connections; remove WAL connection recycling on Postgres path |
| [`Streams.Delete.cs`](../src/Grpc/Streams.Delete.cs) | Port SQL |
| [`Streams.Metadata.cs`](../src/Grpc/Streams.Metadata.cs) | Port SQL |
| [`Streams.Administration.cs`](../src/Grpc/Streams.Administration.cs) | `TakeBackupAsync` → not supported or documented deferral on Postgres |
| New: dialect split **or** `Streams.Postgres.cs` / `Streams.Sqlite.cs` partials | Mechanical SQL port; no hot-path abstraction interface required for v1 |

### Backend selection (ctor / options)

Support both backends at deploy time:

- **SQLite:** existing `FileInfo` database path (default for tests).
- **Postgres:** connection string; write connection bypasses PgBouncer transaction pool.

```csharp
// Illustrative — exact API TBD
new Grpc.Streams(StorageOptions.ForPostgres(connectionString), ...);
new Grpc.Streams(StorageOptions.ForSqlite(databaseFile), ...);
```

## Implementation sequence

| Step | Work | Automated gate | User review gate |
|---|---|---|---|
| 0 | Postgres DDL + Npgsql + backend switch skeleton | DDL smoke + SQLite regression | **Review:** schema DDL matches plan; SQLite ctor unchanged; `StorageOptions` API acceptable |
| 1 | Advisory lock + counter startup + append path | Append gRPC tests + lock/counter integration tests | **Review:** single-writer semantics; no per-append `MAX(position)` on Postgres; rollback behavior |
| 2 | Delete + metadata write paths | Delete/metadata gRPC tests on Postgres | **Review:** soft-delete + expected-version parity with SQLite |
| 3 | Read paths (stream, `$all`, links, filters) | Read gRPC suite on Postgres | **Review:** regex operand order; no WAL workarounds ported |
| 4 | Subscriptions (long-lived read connection) | Subscribe + live subscription tests | **Review:** subscription invariants per [subscription-live-delivery.md](subscription-live-delivery.md) |
| 5 | `23505` constraint routing + `READ COMMITTED` | WrongExpectedVersion + idempotency tests | **Review:** constraint-name routing table; error mapping matches gRPC contract |
| 6 | Fixtures, CI matrix, ops stubs, scale script | Full gRPC + RD suites on Postgres; grep gate | **Review:** sign-off checklist below; ops notes (PgBouncer, `pg_dump`) |

### Review gate protocol

After each layer's automated gate is green:

1. **Do not start layer N+1** until layer N user review is acknowledged.
2. Reviewer checks: scope stayed within the layer (no next-layer shortcuts), SQLite regression still green, Postgres gate tests green.
3. **File a formal stage review** using [postgres-stage-review-process.md](postgres-stage-review-process.md) → `docs/postgres-stage-reviews/stage-review-layer-NN-….md`.
4. Record approval in the PR / issue and update [postgres-stage-reviews/README.md](postgres-stage-reviews/README.md).

---

## Tests

Tests mirror deploy-time storage selection: each `StorageBackend` has a thin shell project; shared sources live under `tests/Conformance/`. See [`tests/README.md`](../tests/README.md).

### Conformance (per backend)

| Shell | Shared sources | Count (approx.) |
|---|---|---|
| `Conformance.Grpc.Sqlite` / `.Postgres` | `tests/Conformance/Grpc/` | 214 gRPC tests |
| `Conformance.ReactiveDomain.Sqlite` / `.Postgres` | `tests/Conformance/ReactiveDomain/` | 35 RD tests |

### Capabilities (backend-specific)

| Project | Covers |
|---|---|
| `Capabilities.Sqlite` | Backup, stop-accepting-writes, WAL probe, gRPC backup integration |
| `Capabilities.Postgres` | Advisory lock, counter recovery/rollback, DDL smoke, constraint routing |

### CI

| Job | Command |
|---|---|
| `test` | `dotnet test StreamStore.slnx` with GHA Postgres 16 + `STREAMSTORE_PG_CONNECTION` |
| `postgres-no-max-position-grep` | No `MAX(position)` in `Streams.Append.cs` |

Local Postgres: set `STREAMSTORE_PG_CONNECTION` or use Docker + Testcontainers (automatic when env unset).

### SQLite-only (not in Postgres shells)

- [`tests/Capabilities/Sqlite/wal_visibility_probe.cs`](../tests/Capabilities/Sqlite/wal_visibility_probe.cs)
- [`tests/Capabilities/Sqlite/take_backup.cs`](../tests/Capabilities/Sqlite/take_backup.cs)
- [`tests/Capabilities/Sqlite/`](../tests/Capabilities/Sqlite/) — direct SQLite backup surface

## Deferred (v1 out of scope)

| Item | v1 behavior |
|---|---|
| `TakeBackupAsync` | Not supported on Postgres; use `pg_dump` / ops backup |
| `BatchAppend` gRPC | Not implemented (same as SQLite today) |
| Table partitioning | Ops follow-up at tens of millions |
| `(type, position)` index | Add only if filtered `$all` benchmarks require it |
| Marten-style read models | Phase 3 |
| Multi-writer / connection pool writes | Rejected for v1 |
| Postgres `SEQUENCE` for position | Rejected — in-process counter |

## Deployment rules

1. **One StreamStore writer instance per Postgres database.**
2. Write connection: **direct to Postgres** or PgBouncer **session** pooling — never transaction pooling with session advisory lock.
3. `synchronous_commit = on` (Postgres default) — do not disable in production.
4. On HA failover: writer reconnects, re-acquires advisory lock, rehydrates counter from `MAX(position)`.

## Sign-off criteria

- [x] Dual-backend `StorageOptions` + Postgres DDL + test fixtures (`PostgresTests`, env-based gRPC/RD fixtures)
- [x] Advisory lock + in-process `_nextPosition` + append/delete/metadata/read/subscription paths ported
- [x] `23505` constraint routing by `ConstraintName`
- [x] `TakeBackupAsync` returns `Unimplemented` on Postgres; SQLite backup unchanged
- [x] SQLite regression: 219 gRPC + 35 RD + 7 backup tests green (default fixtures)
- [x] Postgres integration tests: lock, crash recovery, counter rollback, constraint routing, live subscription
- [x] CI matrix: `test-sqlite`, `test-postgres`, `postgres-no-max-position-grep` (`.github/workflows/ci.yml`)
- [x] Scale tooling: `scripts/postgres-explain-scale.ps1` + `tools/PostgresScaleSeed`
- [ ] **CI verification:** full gRPC + RD suites green on Postgres service container (merge gate)
- [ ] **Scale spot-check:** `EXPLAIN ANALYZE` at 1M–5M rows shows PK scan on `$all` forward
- [ ] Ops sign-off: PgBouncer session-only, `pg_dump` backup ([research doc](postgres-implementation-research.md))

## Related documents

- [postgres-stage-review-process.md](postgres-stage-review-process.md) — formal stage review template and workflow
- [postgres-stage-reviews/](postgres-stage-reviews/) — filed stage review records
- [postgres-implementation-research.md](postgres-implementation-research.md) — rationale, expert sources, alternatives considered
- [postgres-schema-partitioning-evaluation.md](postgres-schema-partitioning-evaluation.md) — future multi-schema extension (no cross-schema `$all`; max 500 schemas/DB)
- [subscription-live-delivery.md](subscription-live-delivery.md) — SQLite WAL bug (do not port workarounds to Postgres)
- [EVALUATION.md](../EVALUATION.md) — SQLite correctness baseline
