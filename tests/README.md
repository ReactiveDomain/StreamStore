# StreamStore tests

Tests mirror how the product chooses storage at deploy time: each supported `StorageBackend` gets its own thin shell project; shared conformance sources are linked once per target.

## Layout

| Project | Role |
| --- | --- |
| `TestSupport/` | Shared hosts (`PostgresSharedGrpcHost`, `SqliteSharedGrpcHost`), `GrpcTestServer`, shared credentials |
| `Conformance/Grpc/` | Shared gRPC conformance sources |
| `Conformance/Grpc.Sqlite` / `Grpc.Postgres` | Shell: links `Conformance/Grpc`, sets `StorageTarget` |
| `Conformance/ReactiveDomain/` | Shared ReactiveDomain conformance sources |
| `Conformance/ReactiveDomain.Sqlite` / `.Postgres` | Shell: links RD sources, sets `StorageTarget` |
| `Capabilities/Sqlite/` | SQLite-only: backup, WAL probes, stop-accepting-writes (isolated DB) |
| `Capabilities/Postgres/` | Postgres-only: advisory lock, counter, DDL, constraint routing |

## Shared-host test architecture

Conformance tests on both backends hit **one shared gRPC host + one database** per test process (`PostgresSharedGrpcHost` / `SqliteSharedGrpcHost`). Isolation is at the **API/test-data layer** (unique stream names), not by creating a database per fixture.

| Tier | Filter | Host | CI job |
| --- | --- | --- | --- |
| **Fast** (default) | `Category!=LongRunning&Category!=PrivateServer&Category!=DedicatedDatabase` | Shared | `*-fast` (merge gate) |
| **PrivateServer** | `Category=PrivateServer` | Private host + isolated store | `*-private` |
| **DedicatedDatabase** | `Category=DedicatedDatabase` | Private host + isolated store | `*-dedicated` |
| **LongRunning** | `Category=LongRunning` | Shared | `*-long` (informational) |

`Capabilities/*` always uses an isolated store (backup/WAL/lock mechanics).

Private-server tests use **private host + isolated database/file** (`RequiresPrivateTestServer`) — stop/restart, custom limits, dual-server.

## Scenarios, commands, and status

### Prerequisites

| Backend | Requirement |
| --- | --- |
| **Sqlite** | None — shared temp file per process, in-process host |
| **Postgres (CI)** | `STREAMSTORE_PG_CONNECTION` set (GHA Postgres 16 service) |
| **Postgres (local)** | Docker running **or** set `STREAMSTORE_PG_CONNECTION` to an admin-capable connection string. If unset, Testcontainers starts Postgres 16 on first use. |

Do not pipe `dotnet test` through `Select-Object -Last` on Windows — it buffers all output and looks hung.

**Benchmarks, slow tests, and known Sqlite failures:** [benchmarks-and-failures.md](benchmarks-and-failures.md) (updated 2026-06-19).

**Why tests leave the shared fast path (intrinsic blockers, root patterns):** [shared-fast-path-blockers.md](shared-fast-path-blockers.md).

---

### Scenario: local dev loop (~30s)

**When:** iterating on core gRPC/RD behavior.

```bash
dotnet test tests/Conformance/Grpc.Sqlite
dotnet test tests/Conformance/Grpc.Postgres
dotnet test tests/Conformance/ReactiveDomain.Sqlite
dotnet test tests/Conformance/ReactiveDomain.Postgres
dotnet test tests/Capabilities/Sqlite
dotnet test tests/Capabilities/Postgres
```

Shell default filter: `Category!=LongRunning&Category!=PrivateServer&Category!=DedicatedDatabase`. One shared host + one DB per backend for the run.

---

### Scenario: private-server tests (~45s)

**When:** stop/restart, custom append/event size limits, dual-server link-id determinism.

```bash
dotnet test tests/Conformance/Grpc.Sqlite /p:VSTestTestCaseFilter="Category=PrivateServer"
dotnet test tests/Conformance/Grpc.Postgres /p:VSTestTestCaseFilter="Category=PrivateServer"
```

---

### Scenario: dedicated-database tests (~10s)

**When:** empty-store edge cases (e.g. `$all` subscribe on a database with no user events).

```bash
dotnet test tests/Conformance/Grpc.Sqlite /p:VSTestTestCaseFilter="Category=DedicatedDatabase"
dotnet test tests/Conformance/Grpc.Postgres /p:VSTestTestCaseFilter="Category=DedicatedDatabase"
```

---

### Scenario: long-running tests (~30s)

**When:** large aggregate reads / writes (ReactiveDomain only on gRPC long tier).

Runs on the **shared host** (ReactiveDomain) or isolated store as appropriate.

```bash
dotnet test tests/Conformance/Grpc.Sqlite /p:VSTestTestCaseFilter="Category=LongRunning"
dotnet test tests/Conformance/Grpc.Postgres /p:VSTestTestCaseFilter="Category=LongRunning"
dotnet test tests/Conformance/ReactiveDomain.Sqlite /p:VSTestTestCaseFilter="Category=LongRunning"
dotnet test tests/Conformance/ReactiveDomain.Postgres /p:VSTestTestCaseFilter="Category=LongRunning"
```

---

### Scenario: full suite (all tiers)

```bash
dotnet test tests/Conformance/Grpc.Sqlite /p:VSTestTestCaseFilter=
dotnet test tests/Conformance/Grpc.Postgres /p:VSTestTestCaseFilter=
```

---

### Scenario: CI (GitHub Actions)

| Job | What it runs | Gate |
| --- | --- | --- |
| `sqlite-fast` | Sqlite fast tier (gRPC + RD + capabilities) | **Required** |
| `sqlite-private` | `Category=PrivateServer` | **Required** |
| `sqlite-dedicated` | `Category=DedicatedDatabase` | **Required** |
| `sqlite-long` | LongRunning tier | Informational |
| `postgres-fast` | Postgres fast tier (gRPC + RD + capabilities) | **Required** |
| `postgres-private` | `Category=PrivateServer` | **Required** |
| `postgres-dedicated` | `Category=DedicatedDatabase` | **Required** |
| `postgres-long` | LongRunning tier | Informational |
| `postgres-no-max-position-grep` | No `MAX(position)` in append path | **Required** |

---

### Quick reference

| Goal | Command |
| --- | --- |
| Fast feedback (either backend) | `dotnet test tests/Conformance/Grpc.{Sqlite\|Postgres}` |
| After changing empty-store subscriptions | `… /p:VSTestTestCaseFilter="Category=DedicatedDatabase"` |
| After changing large-volume RD tests | `… /p:VSTestTestCaseFilter="Category=LongRunning"` |
| After changing server restart/limits | `… /p:VSTestTestCaseFilter="Category=PrivateServer"` |

## Adding tests

- **Behavior that must hold on every backend** → `Conformance/Grpc` or `Conformance/ReactiveDomain` (runs in both Sqlite and Postgres shells).
- **Backend-specific mechanics** → `Capabilities/Sqlite` or `Capabilities/Postgres`.
- **Needs private host** (stop/restart, custom limits, dual-server) → `[Trait("Category", "PrivateServer")]` + `RequiresPrivateTestServer` on fixture.
- **Needs isolated empty store** (empty-database edge cases) → `[Trait("Category", "DedicatedDatabase")]` + `RequiresDedicatedDatabase` on fixture.
