# Test benchmarks and known failures

Measured **2026-06-19** on Windows, .NET 10, Docker Desktop (Postgres via Testcontainers when `STREAMSTORE_PG_CONNECTION` unset). Times are xUnit **Total time** / per-test `[Ns]` from `dotnet test … --verbosity normal`.

## How to run

```bash
# Fast tier (default csproj filter)
dotnet test tests/Conformance/Grpc.Sqlite --verbosity normal
dotnet test tests/Conformance/Grpc.Postgres --verbosity normal

# Other tiers
dotnet test tests/Conformance/Grpc.{Sqlite|Postgres} /p:VSTestTestCaseFilter="Category=PrivateServer" --verbosity normal
dotnet test tests/Conformance/Grpc.{Sqlite|Postgres} /p:VSTestTestCaseFilter="Category=DedicatedDatabase" --verbosity normal
dotnet test tests/Conformance/Grpc.{Sqlite|Postgres} /p:VSTestTestCaseFilter="Category=LongRunning" --verbosity normal
dotnet test tests/Conformance/ReactiveDomain.{Sqlite|Postgres} --verbosity normal
dotnet test tests/Capabilities/{Sqlite|Postgres} --verbosity normal
```

Run only missing tiers after a change. See `.cursor/rules/test-execution.mdc`.

---

## Tier wall-clock (typical)

| Tier | Sqlite | Postgres | Notes |
| --- | ---: | ---: | --- |
| gRPC fast | **~7s** (205) | **~22s** (205) | PG includes Testcontainers cold start ~3s first tier in process |
| gRPC private | **~38s** (6) | **~42s** (6) | Dominated by `reconnection` (~32s) |
| gRPC dedicated | **~5s** (2) | **~10s** (2) | Isolated store; empty `$all` subscribe edge cases |
| gRPC long | — (0) | — (0) | No gRPC LongRunning tests; RD long tier unchanged |
| ReactiveDomain | **~5s** (33) | **~25s** (33) | |
| Capabilities | **~1s** (9) | **~10s** (6) | Isolated store per run |

**Full Postgres conformance (fast + private + long + RD + cap): ~2 min.**  
**Full Sqlite conformance (same tiers): ~1 min.**

---

## Slow tests (≥5s per xUnit)

| Test | Time | Tier | Why |
| --- | ---: | --- | --- |
| `reconnection.when_the_connection_is_lost` | **32s** | PrivateServer | Stop/start server + client rediscovery within timeout budget |
| `EventStoreRepositoryIntegrationTests.CanGetLatestVersionById` | **5s** | RD | Large aggregate / paging |

Near threshold: `append_to_stream_retry.can_retry` (~4s), `StreamReaderTests.can_cancel_long_read` (~4s).

---

## Current pass matrix

| | Fast | Private | Dedicated | Long (gRPC) | RD | Cap |
| --- | --- | --- | --- | --- | --- | --- |
| **Postgres** | 205/205 | 6/6 | 2/2 | 0 | 33/33 | 6/6 |
| **Sqlite** | 205/205 | 6/6 | 2/2 | 0 | 33/33 | 9/9 |

---

## Shared-host migration (2026-06-19)

83 formerly LongRunning tests moved to the shared fast path. Key assertion fixes:

1. **`$all` reads/subscribes** — tail anchoring via `AllReadTestSetup` / `SubscriptionTestSetup`, filter with `AllTestResults`, dedicated `$et-{guid}` event types for link-resolve subscription tests.
2. **Partial-slice** — `return_partial_slice_if_not_enough_events` uses `ReadStreamAsync` on a dedicated 3-event stream with `maxCount=256` (not `$all`).
3. **Fixed stream names** — GUID suffixes in linkto and subscription tests.
4. **`FromStream.After(Start)` bug** — `EventTypeIndexSubscribeFrom` uses `FromStream.Start` when the `$et-` index is empty.

See `tests/shared-fast-path-blockers.md` for the full blocker analysis and remaining intrinsic exclusions.

---

## Fix principles (shared-host migration)

1. **Postgres green + Sqlite red on the same shared source** → treat as Sqlite infra or product gap, not a license to edit conformance tests.
2. **Unique stream names** (`GetStreamName()`, fixture GUIDs) — required for parallel fast tier.
3. **Product fix example (done):** Sqlite soft-delete used stale `_nextPosition` in `DeleteStreamInternal`; fixed via `GetLastUsedGlobalPosition(command)` (Postgres uses tracked `_nextPosition`).
4. **Capabilities** stay on **isolated** DB/files — do not move to shared host.
5. **PrivateServer** stays on **isolated** store + private host — stop/restart, custom limits, dual-server.

---

## CI jobs

| Job | Gate |
| --- | --- |
| `sqlite-fast`, `sqlite-private`, `sqlite-dedicated`, `postgres-fast`, `postgres-private`, `postgres-dedicated`, `postgres-no-max-position-grep` | Required |
| `sqlite-long`, `postgres-long` | Informational (RD LongRunning only) |
