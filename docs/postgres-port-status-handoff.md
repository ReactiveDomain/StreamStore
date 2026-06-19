# PostgreSQL Port — Status Handoff

**Date:** 2026-06-19 (updated after shared-host test setup)  
**Related docs:** [tests/README.md](../tests/README.md), [postgres-implementation-plan.md](postgres-implementation-plan.md)

---

## Postgres test setup (current)

Conformance uses **one shared gRPC host + one Postgres database** per test run (`PostgresSharedGrpcHost` in `TestSupport/`). Tests are tiered by xunit category; the default shell filter runs the **fast** tier only.

| Tier | Command | Tests | CI job | Status |
|---|---|---:|---|---|
| **Fast** (merge gate) | `dotnet test tests/Conformance/Grpc.Postgres` | 99 gRPC + 33 RD + 6 capabilities | `postgres-fast` | **Green (~30s)** |
| **PrivateServer** | `… /p:VSTestTestCaseFilter="Category=PrivateServer"` | 6 | `postgres-private` | **Green (~42s)** |
| **LongRunning** | `… /p:VSTestTestCaseFilter="Category=LongRunning&Category!=IsolatedStore"` | 109 | `postgres-long` | **64 pass / 45 fail** (shared `$all` + timing; re-enable incrementally) |
| **IsolatedStore** | `… /p:VSTestTestCaseFilter="Category=IsolatedStore"` | 26 | `postgres-isolated` | **Product bugs** (`deleted_stream` soft-delete on Postgres) |

### Key files

| Purpose | Path |
|---|---|
| Shared host | `tests/TestSupport/PostgresSharedGrpcHost.cs`, `GrpcTestServer.cs` |
| gRPC fixture | `tests/Conformance/Grpc/EventStoreClientFixtureBase.cs` |
| RD fixture | `tests/Conformance/ReactiveDomain/WebDbConnectionFixture.cs` |
| Subscription serial collection | `tests/Conformance/Grpc/PostgresSubscriptionCollection.cs` |
| Default fast filter | `tests/Conformance/Grpc.Postgres/Conformance.Grpc.Postgres.csproj` |

### Remaining test-setup work

1. **LongRunning tier** — fix `$all`/subscription assertions for shared host, or mark more tests `IsolatedStore`.
2. **IsolatedStore tier** — fix Postgres product semantics in `deleted_stream` (`Streams.Delete.cs`), then re-enable.
3. **RD LongRunning** — `CanHandleLargeNumberOfEventsInOneTransaction`, `can_read_stream_backward_multiple_slices` (batch size / load).

### Do not

- Create a database per conformance fixture (old model).
- Run full 214 tests as a dev loop — use tiers.
- Pipe `dotnet test` through `Select-Object -Last` (buffers output; looks hung).

---

## Product state (unchanged)

Postgres backend is implemented via `StorageOptions.ForPostgres`. See [postgres-implementation-plan.md](postgres-implementation-plan.md) for write path, advisory lock, and sign-off checklist.
