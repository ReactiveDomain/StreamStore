# StreamStore tests

Tests mirror how the product chooses storage at deploy time: each supported `StorageBackend` gets its own thin shell project; shared API sources are linked once per target.

## Layout

| Project | Role |
| --- | --- |
| `TestSupport/` | Shared hosts (`PostgresSharedGrpcHost`, `SqliteSharedGrpcHost`, `SqliteMultiSharedGrpcHost`), `GrpcTestServer`, shared credentials |
| `API/Grpc/` | Shared gRPC API sources |
| `API/Grpc.Sqlite` / `Grpc.SqliteMulti` / `Grpc.Postgres` / `Grpc.KurrentDB` | Shell: links `API/Grpc`, sets `StorageTarget`. `Grpc.SqliteMulti` runs the suite against the multi-database host bound to a non-default id: clients stamp the partition header and stream names carry the `{id}.` prefix on the wire |
| `API/ReactiveDomain/` | Shared ReactiveDomain API sources |
| `API/ReactiveDomain.Sqlite` / `.Postgres` / `.KurrentDB` | Shell: links RD sources, sets `StorageTarget` |
| `Application/Sqlite/` | SQLite-only: backup, WAL probes, stop-accepting-writes, multi-database host routing/isolation (isolated DB) |
| `Application/Postgres/` | Postgres-only: advisory lock, counter, DDL, constraint routing |

## Shared-host test architecture

API tests on both backends hit **one shared gRPC host + one database** per test process (`PostgresSharedGrpcHost` / `SqliteSharedGrpcHost`). Isolation is at the **API/test-data layer** (unique stream names), not by creating a database per fixture.

| Tier | Filter | Host | CI job |
| --- | --- | --- | --- |
| **Main** (default) | `Category!=LongRunning&Category!=PrivateServer&Category!=DedicatedDatabase` | Shared | `*-main` (merge gate) |
| **PrivateServer** | `Category=PrivateServer` | Private host + isolated store | `*-private` |
| **DedicatedDatabase** | `Category=DedicatedDatabase` | Private host + isolated store | `*-dedicated` |
| **LongRunning** | `Category=LongRunning` | Shared | `*-long` |

`Application/*` always uses an isolated store (backup/WAL/lock mechanics).

Private-server tests use **private host + isolated database/file** (`RequiresPrivateTestServer`) — stop/restart, custom limits, dual-server.

## Scenarios, commands, and status

### Prerequisites

| Backend | Requirement |
| --- | --- |
| **Sqlite** | None — shared temp file per process, in-process host |
| **Postgres (CI)** | `STREAMSTORE_PG_CONNECTION` set (GHA Postgres 16 service) |
| **Postgres (local)** | Docker running **or** set `STREAMSTORE_PG_CONNECTION` to an admin-capable connection string. If unset, Testcontainers starts Postgres 16 on first use. |
| **KurrentDB (local/CI)** | Docker running **or** set `STREAMSTORE_KURRENTDB_CONNECTION`. If unset, tests start `docker.kurrent.io/kurrent-latest/kurrentdb:latest` via Testcontainers in insecure single-node mode. |

Do not pipe `dotnet test` through `Select-Object -Last` on Windows — it buffers all output and looks hung.

**Benchmarks, slow tests, and known Sqlite failures:** [benchmarks-and-failures.md](benchmarks-and-failures.md) (updated 2026-06-19).

**Why tests leave the shared main path (intrinsic blockers, root patterns):** [shared-main-path-blockers.md](shared-main-path-blockers.md).

---

### Scenario: local dev loop (~30s)

**When:** iterating on core gRPC/RD behavior.

```bash
dotnet test tests/API/Grpc.Sqlite
dotnet test tests/API/Grpc.Postgres
dotnet test tests/API/Grpc.KurrentDB
dotnet test tests/API/ReactiveDomain.Sqlite
dotnet test tests/API/ReactiveDomain.Postgres
dotnet test tests/API/ReactiveDomain.KurrentDB
dotnet test tests/Application/Sqlite
dotnet test tests/Application/Postgres
```

Shell default filter: `Category!=LongRunning&Category!=PrivateServer&Category!=DedicatedDatabase`. One shared host + one DB per backend for the run.

---

### Scenario: private-server tests (~45s)

**When:** stop/restart, custom append/event size limits, dual-server link-id determinism.

```bash
dotnet test tests/API/Grpc.Sqlite /p:VSTestTestCaseFilter="Category=PrivateServer"
dotnet test tests/API/Grpc.Postgres /p:VSTestTestCaseFilter="Category=PrivateServer"
```

---

### Scenario: dedicated-database tests (~10s)

**When:** empty-store edge cases (e.g. `$all` subscribe on a database with no user events).

```bash
dotnet test tests/API/Grpc.Sqlite /p:VSTestTestCaseFilter="Category=DedicatedDatabase"
dotnet test tests/API/Grpc.Postgres /p:VSTestTestCaseFilter="Category=DedicatedDatabase"
```

---

### Scenario: long-running tests (~30s)

**When:** large aggregate reads / writes (the ReactiveDomain projects only; the gRPC projects have none, and a filter that matches no test fails the run).

Runs on the **shared host** (ReactiveDomain) or isolated store as appropriate.

```bash
dotnet test tests/API/ReactiveDomain.Sqlite /p:VSTestTestCaseFilter="Category=LongRunning"
dotnet test tests/API/ReactiveDomain.Postgres /p:VSTestTestCaseFilter="Category=LongRunning"
```

---

### Scenario: full suite (all tiers)

```bash
dotnet test tests/API/Grpc.Sqlite /p:VSTestTestCaseFilter=
dotnet test tests/API/Grpc.Postgres /p:VSTestTestCaseFilter=
```

---

### Scenario: CI (GitHub Actions)

The release workflow runs the same jobs before publishing, except the informational KurrentDB ones.

| Job | What it runs | Gate |
| --- | --- | --- |
| `sqlite-main` | Sqlite main tier (gRPC + RD + Application) and LocalDataStore | **Required** |
| `sqlite-private` | `Category=PrivateServer` | **Required** |
| `sqlite-dedicated` | `Category=DedicatedDatabase` | **Required** |
| `sqlite-long` | ReactiveDomain `Category=LongRunning` | Informational; must pass for a release |
| `postgres-main` | Postgres main tier (gRPC + RD + Application) | **Required** |
| `postgres-private` | `Category=PrivateServer` | **Required** |
| `postgres-dedicated` | `Category=DedicatedDatabase` | **Required** |
| `postgres-long` | ReactiveDomain `Category=LongRunning` | Informational; must pass for a release |
| `postgres-no-max-position-grep` | No `MAX(position)` in append path | **Required** |
| `kurrentdb-grpc-main` | KurrentDB gRPC compatibility tier (external target) | Informational |
| `kurrentdb-reactivedomain-main` | KurrentDB ReactiveDomain compatibility tier (external target) | Informational |

---

### Quick reference

| Goal | Command |
| --- | --- |
| Fast feedback (either backend) | `dotnet test tests/API/Grpc.{Sqlite\|Postgres}` |
| After changing empty-store subscriptions | `… /p:VSTestTestCaseFilter="Category=DedicatedDatabase"` |
| After changing large-volume RD tests | `… /p:VSTestTestCaseFilter="Category=LongRunning"` |
| After changing server restart/limits | `… /p:VSTestTestCaseFilter="Category=PrivateServer"` |

## Postgres schema partitioning

The Postgres backend can route each request to a dedicated schema by the **`streamstore-partition` gRPC header** (set
per connection by `PartitionInterceptor`; one connection = one partition). No header → the default `public` schema; a
valid new partition is **auto-created** on first use; an invalid identifier is rejected (`InvalidArgument`). Each
partition is a self-contained, isolated StreamStore — its own `streams`/`messages` tables, position sequence,
`$ce-`/`$et-`/`$all` indexes, and its own **parallel writer** (writers for different schemas commit concurrently).

- Inside a schema, names are stored **prefix-free** (`order-{id}`, `$ce-order`) and reconstructed for the client
  (`tenanta.order-{id}`), so a shard's `$et`/`$all`/categories are fully addressable. The contract: a partition-bound
  connection must send names prefixed with its partition (which ReactiveDomain's `PrefixedCamelCaseStreamNameBuilder`
  does when `prefix == partition`).
- The feature is **inert by default**: with no header the server stays on `public`, identical to the single-schema
  backend — so the conformance suites are unaffected. SQLite ignores the header.
- Tests:
  - gRPC-level partition mechanics → `Application/Postgres/postgres_schema_partitioning.cs` and
    `partition_prefix_resolver.cs` (normalize/denormalize units).
  - Full ReactiveDomain stack through a partition → `API/ReactiveDomain.Postgres/postgres_partition_round_trip.cs`.
  - **Whole RD conformance suite, both ways:** the suite runs against `public` by default, and against a dedicated
    schema when `STREAMSTORE_TEST_PARTITION=unittest` is set (every conformance stream uses the `UnitTest` prefix, so
    it routes cleanly). Both runs are green — literal public/partition parity:
    ```
    dotnet test tests/API/ReactiveDomain.Postgres                              # public
    STREAMSTORE_TEST_PARTITION=unittest dotnet test tests/API/ReactiveDomain.Postgres   # partition
    ```

## Adding tests

- **Behavior that must hold on every backend** → `API/Grpc` or `API/ReactiveDomain` (runs in both Sqlite and Postgres shells).
- **Backend-specific mechanics** → `Application/Sqlite` or `Application/Postgres`.
- **Needs private host** (stop/restart, custom limits, dual-server) → `[Trait("Category", "PrivateServer")]` + `RequiresPrivateTestServer` on fixture.
- **Needs isolated empty store** (empty-database edge cases) → `[Trait("Category", "DedicatedDatabase")]` + `RequiresDedicatedDatabase` on fixture.
