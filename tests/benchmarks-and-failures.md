# Test benchmarks and known failures

Measured **2026-06-19** on Windows, .NET 10, Docker Desktop (Postgres via Testcontainers when `STREAMSTORE_PG_CONNECTION` unset). Times are xUnit **Total time** / per-test `[Ns]` from `dotnet test … --verbosity normal`.

## How to run

```bash
# Fast tier (default csproj filter)
dotnet test tests/Conformance/Grpc.Sqlite --verbosity normal
dotnet test tests/Conformance/Grpc.Postgres --verbosity normal

# Other tiers
dotnet test tests/Conformance/Grpc.{Sqlite|Postgres} /p:VSTestTestCaseFilter="Category=PrivateServer" --verbosity normal
dotnet test tests/Conformance/Grpc.{Sqlite|Postgres} /p:VSTestTestCaseFilter="Category=LongRunning" --verbosity normal
dotnet test tests/Conformance/ReactiveDomain.{Sqlite|Postgres} --verbosity normal
dotnet test tests/Capabilities/{Sqlite|Postgres} --verbosity normal
```

Run only missing tiers after a change. See `.cursor/rules/test-execution.mdc`.

---

## Tier wall-clock (typical)

| Tier | Sqlite | Postgres | Notes |
| --- | ---: | ---: | --- |
| gRPC fast | **~1s** (99) | **~6s** (99) | PG includes Testcontainers cold start ~3s first tier in process |
| gRPC private | **~38s** (6) | **~42s** (6) | Dominated by `reconnection` (~32s) |
| gRPC long | **~32s** (109) | **~43s** (109) | Dominated by one implicit-create test (~30s); subscriptions serial via `SharedSubscription` |
| ReactiveDomain | **~5s** (33) | **~25s** (33) | |
| Capabilities | **~1s** (9) | **~10s** (6) | Isolated store per run |

**Full Postgres conformance (fast + private + long + RD + cap): ~2 min.**  
**Full Sqlite conformance (same tiers): ~1 min** (excluding informational long failures).

---

## Slow tests (≥5s per xUnit)

| Test | Time | Tier | Why |
| --- | ---: | --- | --- |
| `reconnection.when_the_connection_is_lost` | **32s** | PrivateServer | Stop/start server + client rediscovery within timeout budget |
| `appending_to_implicitly_created_stream.sequence_0em1_0any_idempotent` | **30s** | LongRunning | Intentional delay / retry path in implicit-create idempotency sequence |
| `EventStoreRepositoryIntegrationTests.CanGetLatestVersionById` | **5s** | RD | Large aggregate / paging |

Near threshold: `append_to_stream_retry.can_retry` (~4s), `StreamReaderTests.can_cancel_long_read` (~4s).

---

## Current pass matrix

| | Fast | Private | Long | RD | Cap |
| --- | --- | --- | --- | --- | --- |
| **Postgres** | 99/99 | 6/6 | 109/109 | 33/33 | 6/6 |
| **Sqlite** | 99/99 | 6/6 | **107/109** | 33/33 | 9/9 |

---

## Sqlite long-tier failures (2)

Both are **shared conformance tests** that pass on Postgres with the same shared-host model. Do **not** weaken or fork tests for Sqlite only.

### 1. `subscribe_to_all.subscribe_to_empty_database`

| | |
| --- | --- |
| **Assertion** | `Assert.False(appeared.Task.IsCompleted)` — no user events before dispose |
| **Setup** | `SubscribeToAllAsync(FromAll.Start)` on shared DB |
| **Likely cause** | Prior tests in the LongRunning tier (same process, shared DB) have already written user events to `$all`. Sqlite subscription catch-up delivers them **before** the assert; Postgres may complete the assert window first (timing) or differ in read/subscription connection behavior. |
| **Fix constraints** | Do not change the test to use `FromAll.After(tail)` while Postgres passes without understanding the divergence. Prefer: Sqlite product/subscription path parity investigation, or test **infrastructure** (e.g. tier ordering, serial scope) — not shared test source edits. |

### 2. `read_all_events_forward.return_partial_slice_if_not_enough_events`

| | |
| --- | --- |
| **Assertion** | `Assert.True(events.Length < maxCount)` after reading `$all` forward from `afterLast` with `maxCount: 4` |
| **Setup** | Appends one marker event, reads from position immediately after it; expects **no further events** (empty tail). |
| **Likely cause** | Shared DB contains events from **other LongRunning fixture classes** at higher global positions (LongRunning tier is only serial within `[Collection("SharedSubscription")]`, not globally). Forward read returns 4 events → `4 < 4` fails. |
| **Fix constraints** | Do not change assertion or use isolated DB without Postgres parity plan. Prefer: infra (broader serial collection for LongRunning on shared store), or Sqlite-specific visibility bug if Postgres truly never sees extra events under same parallelism. |

---

## Fix principles (shared-host migration)

1. **Postgres green + Sqlite red on the same shared source** → treat as Sqlite infra or product gap, not a license to edit conformance tests.
2. **Unique stream names** (`GetStreamName()`, fixture GUIDs) — required for parallel fast tier; already applied where fixed names collided (e.g. `index_category_streams`).
3. **Product fix example (done):** Sqlite soft-delete used stale `_nextPosition` in `DeleteStreamInternal`; fixed via `GetLastUsedGlobalPosition(command)` (Postgres uses tracked `_nextPosition`).
4. **Capabilities** stay on **isolated** DB/files — do not move to shared host.
5. **PrivateServer** stays on **isolated** store + private host — stop/restart, custom limits, dual-server.

---

## CI jobs

| Job | Gate |
| --- | --- |
| `sqlite-fast`, `sqlite-private`, `postgres-fast`, `postgres-private`, `postgres-no-max-position-grep` | Required |
| `sqlite-long`, `postgres-long` | Informational |
