# Stage Review — Layers 0–6: Phase 2 PostgreSQL Port (Single-Schema)

| Field | Value |
|---|---|
| **Layer** | 0–6 (consolidated milestone) |
| **Title** | Phase 2 Postgres port — foundation through ops / sign-off |
| **Author** | Implementation agent (Cursor) |
| **Reviewer** | _pending — Chris Condron_ |
| **Review date** | 2026-06-19 |
| **Decision** | **Pending** |
| **Plan reference** | [postgres-implementation-plan.md](../postgres-implementation-plan.md) |
| **Scope** | Single-schema Postgres only; no multi-schema / PowerModels partitions |

## Summary

StreamStore now supports PostgreSQL as a deploy-time backend alongside SQLite. The port preserves gRPC semantics and ReactiveDomain compatibility via `StorageOptions`, dialect branching in `Grpc.Streams` partials, single-writer advisory locking, in-process `_nextPosition`, long-lived subscription read connections on Postgres (no SQLite WAL workarounds), and `23505` constraint routing. SQLite remains the default regression path; Postgres is gated by dedicated integration tests, env-based full-suite fixtures, and CI.

This review covers layers 0–6 delivered together. Reviewer should confirm each layer checklist below before marking **Approved**.

---

## Scope

### In scope (completed)

- [x] `StorageOptions` / `StorageBackend`; Npgsql; Postgres DDL (`streams`, `messages`)
- [x] Write path: advisory lock, `_nextPosition`, `READ COMMITTED`, append / delete / metadata
- [x] Read path: stream, `$all`, links, regex (`~`), pooled read connections
- [x] Subscriptions: long-lived Postgres read connection per enumerator
- [x] Integrity: `23505` by `ConstraintName`; idempotency recovery
- [x] Admin: `TakeBackupAsync` → `Unimplemented` on Postgres; `HealthCheck` → `SELECT 1`
- [x] Tests: `PostgresTests` (Testcontainers / `STREAMSTORE_PG_CONNECTION`); fixture parameterization
- [x] CI: `.github/workflows/ci.yml` (`test-sqlite`, `test-postgres`, grep gate)
- [x] Scale tooling: `scripts/postgres-explain-scale.ps1`, `tools/PostgresScaleSeed`

### Explicitly out of scope (verified absent)

- [x] Multi-schema / per-client partitions (Phase 2b/3)
- [x] `IEventStore` hot-path abstraction
- [x] SQLite WAL visibility / per-catch-up connection recycle on Postgres
- [x] `BatchAppend`, Marten read models, table partitioning
- [x] Postgres `SEQUENCE` / `IDENTITY` for global `position`

---

## Automated gate evidence

| Check | Command / artifact | Result | Date |
|---|---|---|---|
| SQLite gRPC suite | `dotnet test tests/GrpcApiTests --filter "Backend!=SqliteOnly"` | **219 passed** | 2026-06-19 |
| SQLite RD conformance | `dotnet test tests/StreamStoreConnection.Tests` | **35 passed** | 2026-06-19 |
| SQLite backup | `dotnet test tests/BackupTests` | **7 passed** | 2026-06-19 |
| Postgres integration | `dotnet test tests/PostgresTests` (Docker / Testcontainers) | **8 passed** | 2026-06-19 |
| Build | `dotnet build` | **Succeeded** | 2026-06-19 |
| No per-append `MAX(position)` | `rg "MAX\(position\)" src/Grpc/Streams.Append.cs` | **No matches** | 2026-06-19 |
| Full gRPC + RD on Postgres (CI) | `test-postgres` job with `STREAMSTORE_PG_CONNECTION` | **Not verified locally** — pending CI merge gate | — |
| Scale `EXPLAIN` spot-check | `scripts/postgres-explain-scale.ps1` | **Not run** | — |

---

## Layer-by-layer review checklist

### Layer 0 — Foundation

| Item | Result | Evidence |
|---|---|---|
| Schema DDL matches plan | Pass | `InitializePostgresSchema()` in `Streams.Storage.cs` |
| SQLite ctor path unchanged | Pass | `StorageOptions.ForSqlite`; 219 gRPC tests green |
| `StorageOptions` API acceptable | Pass | `StorageOptions.ForPostgres` / `ForSqlite` |
| DDL smoke | Pass | `postgres_ddl_smoke` |
| Fixture hosts gRPC on Postgres | Pass | `PostgresTestClient`, `PostgresTestSession` |

### Layer 1 — Write core

| Item | Result | Evidence |
|---|---|---|
| Advisory lock at startup | Pass | `AcquirePostgresWriterLock()`; `postgres_writer_lock_second_instance` |
| `_nextPosition` from `MAX(position)` once | Pass | `InitializeStorage()` Postgres branch |
| No per-append `MAX(position)` on Postgres | Pass | `GetOrCreateStreamHeader` uses `_nextPosition`; grep gate |
| Rollback leaves counter unchanged | Pass | `postgres_counter_rollback` (`MAX(position)` before/after failed append) |
| Crash recovery rehydrates counter | Pass | `postgres_counter_crash_recovery` |

### Layer 2 — Write mutations

| Item | Result | Evidence |
|---|---|---|
| Delete ported | Pass | `Streams.Delete.cs`; covered by gRPC delete tests on SQLite |
| Metadata ported | Pass | `Streams.Metadata.cs`; SQLite `stream_metadata*` green |
| Expected-version on delete/metadata | Pass | Same SQLite gRPC suite |

_Postgres-specific delete/metadata gRPC gate not run in isolation; full Postgres gRPC CI job pending._

### Layer 3 — Read stateless

| Item | Result | Evidence |
|---|---|---|
| Stream / `$all` reads | Pass | `Streams.Read.cs`; SQLite read suite green |
| Link resolution | Pass | SQLite `read_events_linked_to_deleted_stream`, `index_link_event_ids` |
| Regex `subject ~ @pattern` | Pass | `RegexFilterClause` in `Streams.Storage.cs` |
| No per-catch-up fresh connection on Postgres | Pass | `subscriptionConnection` reused when `_backend == Postgres` |

### Layer 4 — Subscriptions

| Item | Result | Evidence |
|---|---|---|
| Long-lived read connection per subscription | Pass | `Streams.Read.cs` Postgres branch |
| Catch-up + live on same connection | Pass | `postgres_live_subscription`, `postgres_grpc_gate` |
| SQLite WAL recycling not copied | Pass | Code review; SQLite-only branch unchanged |

### Layer 5 — Integrity

| Item | Result | Evidence |
|---|---|---|
| `23505` → `WrongExpectedVersion` by constraint | Pass | `IsStreamVersionConstraintViolation`; `postgres_constraint_routing` |
| Event-id idempotency path | Pass | `postgres_constraint_routing.duplicate_event_id_*` |
| `READ COMMITTED` on writes | Pass | `BeginWriteTransaction()` Postgres branch |

### Layer 6 — Ops hardening and sign-off

| Item | Result | Evidence |
|---|---|---|
| `TakeBackupAsync` stub on Postgres | Pass | `Streams.Administration.cs`; `take_backup` tagged `SqliteOnly` |
| Fixtures parameterized for Postgres | Pass | `STREAMSTORE_PG_CONNECTION`; `PostgresTestDatabase` unique DB per fixture |
| CI matrix | Pass | `.github/workflows/ci.yml` |
| Scale script present | Pass | `scripts/postgres-explain-scale.ps1`, `tools/PostgresScaleSeed` |
| Sign-off checklist | **Partial** | See open items below |

---

## Code and design notes

| Area | Location | Note |
|---|---|---|
| Backend selection | `StorageOptions.cs`, `Streams.cs` ctor | `FileInfo` ctor preserved for SQLite |
| Dialect SQL / lock / counter | `Streams.Storage.cs` | Consolidated partial; lock key = SHA256(`StreamStore.Writer`)[0:8] |
| Test isolation | `PostgresTestSession` | Unique database per test; avoids advisory-lock / position pollution |
| Env-based Postgres | `STREAMSTORE_PG_CONNECTION` | Used by gRPC/RD fixtures and optionally `PostgresTests` |
| Index links | Append path | Each user append may write 2–3 global rows (`$et-`, optional `$ce-`); tests must not assume position == event count |

---

## Risks and mitigations

| Risk | Severity | Mitigation / follow-up |
|---|---|---|
| Full gRPC/RD suite not yet green on Postgres in CI | Medium | Run `test-postgres` job before merge; fix failures if any |
| Scale not validated (`EXPLAIN` at 1M+ rows) | Medium | Run `postgres-explain-scale.ps1` before production |
| Single writer / session lock vs PgBouncer | High (ops) | Document session pooling only — [research doc](../postgres-implementation-research.md) |
| Subscription edge cases at load | Medium | Layer 4 SQLite live tests long-running; monitor Postgres live tests in CI |
| Consolidated review vs per-layer PRs | Low | Future changes use one review doc per layer per process |

---

## Conditions (if Approved with conditions)

1. **CI `test-postgres` must pass** on merge (219+ gRPC, 35 RD on Postgres fixture).
2. **Scale spot-check** — run `EXPLAIN ANALYZE` on `$all` forward at ≥1M rows; confirm PK scan on `messages(position)`.
3. **Ops sign-off** — confirm PgBouncer session mode and `pg_dump` backup runbook with platform team.

---

## Open items carried forward

- [ ] CI verification: full gRPC + RD on Postgres service container
- [ ] Scale spot-check: `EXPLAIN ANALYZE` at 1M–5M rows
- [ ] Ops sign-off: PgBouncer, `pg_dump`, autovacuum notes
- [ ] Reviewer decision recorded below

---

## Reviewer sign-off

**Decision:** _Pending_

**Reviewer:** _pending_

**Date:** _pending_

**Comments:**

> _Reviewer: confirm layer checklists, conditions, and open items. Mark **Approved** or **Approved with conditions** to unblock production sign-off tracking._
