# Test suite effective load analysis

**Date:** 2026-06-19  
**Method:** Code inspection of conformance sources + storage append path; runtimes from recorded `dotnet test` on Windows (.NET 10, Postgres via Testcontainers/Docker Desktop). **No new instrumentation or test runs.**

**Scope:** Default fast tiers only — `Conformance.Grpc.{Sqlite|Postgres}` (205 tests) and `Conformance.ReactiveDomain.{Sqlite|Postgres}` (33 tests).

---

## Step 1 — Event shape and storage write amplification

### Client event payload (gRPC conformance default)

From `KurrentDBClientFixture.CreateTestEvent` (`EventStoreClientFixtureBase.cs`):

| Field | Typical value | Size |
| --- | --- | ---: |
| `data` | `{"x":N}` UTF-8 | ~8 B |
| `metadata` | `"$"` (`metadataSize = 1`) | ~3 B |
| `type` | `"-"` (`TestEventType`) | 1 B |
| **Payload total** | | **~12 B** |

Variants: `metadataSize` up to 1 MB removed from `$all` pagination fixtures; `sending_and_receiving_large_messages` uses ~16 MB (rejected); RD tests use JSON-serialized domain events (~40–120 B each).

### Storage write amplification (`Streams.Append.cs`)

Each **successful logical event** in an append batch writes:

| Layer | Rows / ops | Notes |
| --- | --- | --- |
| User stream | 1 `messages` row + 1 `streams` UPDATE | Per event in loop |
| `$et-{eventType}` index | 1 link row + UPDATE | Always |
| `$ce-{category}` index | 1 link row + UPDATE | Only if `OriginalName` contains `'-'` |
| Transaction | 1 COMMIT per `AppendToStreamAsync` batch | Whole batch |
| Header lookups | 2–3 `SELECT streams` per event | Main + `$et` (+ `$ce`) stream headers |

**Amplification factor (message rows per logical client event):**

| Stream naming pattern | Factor | Examples in tests |
| --- | ---: | --- |
| No hyphen in name | **2.0×** | `GetStreamName()` → `append_to_stream.writing_with_no_stream` |
| Hyphen in name | **3.0×** | `stream-{guid}`, `wev-{guid}`, `ReadTest-{guid}`, RD aggregate streams |

Estimated stored row size (small test event): **~150–250 B** per `messages` row (columns + indexes), ×2–3 for amplification → **~300–750 B persisted per logical event**.

---

## Step 2 — Concurrency model

| Project | Parallelism | Shared store | Effect on load |
| --- | --- | --- | --- |
| **gRPC fast** | xUnit default (≈ CPU core count) | One host + one DB per process | **High concurrent** append/read/subscribe; Postgres advisory writer lock serializes commits |
| **RD fast** | `[Collection(WebDbCollection)]` **`DisableParallelization = true`** | Same shared gRPC host | **Strictly serial**; DB grows monotonically across 33 tests |

Excluded from fast tier (not counted here): `PrivateServer`, `DedicatedDatabase`, `LongRunning`, `Network` trait still runs in gRPC fast for `append_to_stream`/`reconnection` cs — reconnection is PrivateServer only.

In-process tests on fast tier (separate SQLite, not shared host): `idempotency_cold_path` (6), `subscription_drains_before_sleep` (1) — negligible vs 205 gRPC host tests.

---

## Step 3 — Per-test inventory (exact counts from code)

### gRPC fast — heaviest tests (client logical events written)

| Test | Writes (logical) | Reads (logical rows requested) | Notes |
| --- | ---: | ---: | --- |
| `subscribe_to_all_filtered.reads_all_existing_events` × **4 filters** | 256 + 20 = **276** | 20 via `$all` subscribe | ×2 theory methods → **2,208** writes across 8 cases |
| `subscribe_to_all_filtered_live.*` × 4 filters | 20 + 10 filtered-out | live `$all` | 4 cases |
| `subscribe_to_all_filtered_with_position.*` × 4 filters | 256 + 20 | position + subscribe | 4 cases |
| `read_all_*_messages` fixtures | **32** (fixture) | 32 slice reads | forward + backward classes |
| `read_stream_*_messages` fixtures | **32 / 64** | paginated stream reads | |
| `read_all_events_forward` fixture | **22** | up to **22 × 9** `$all` slice reads (one test reads one-by-one) | shared `IClassFixture` |
| `read_all_events_backward` fixture | **22** | similar | |
| `append_to_stream_with_timeout.*` | **100** each (2 tests) | timeout path | |
| `append_to_stream` (100-event case) | **100** | read back | |
| `read_stream_forward/backward` large theory | **2 × 1 MB** | 2 events | metadataSize 1 MB — CPU/IO heavy |
| `appending_to_implicitly_created_stream` (17 tests) | **1–6** each | mostly version checks | ~**55** total |
| `soft_deleted_stream` (9 tests) | **2–5** per test | stream + `$all` reads | |
| `subscribe_resolve_link_to` (3) | **20** each | `$all` + link resolve | |
| `index_stream_subscription_resolve` | **4** | `$et-` index subscribe | |
| `idempotency_cold_path` (in-process) | **~25** total | stream reads | not shared Postgres |

**Typical micro test** (~120 cases): **1–3** writes, **1–5** reads (append + read stream).

### gRPC fast — aggregate estimate (client logical events)

| Category | Tests (approx) | Writes | Reads |
| --- | ---: | ---: | ---: |
| Micro (1–3 events) | 120 | 240 | 600 |
| Small (10–20) | 55 | 825 | 1,650 |
| Medium (22–64, fixtures) | 20 | 700 | 3,500 |
| Heavy (filtered, 100+, large) | 10 | 3,500 | 2,000 |
| **Total estimated** | **205** | **~5,300** | **~7,800** |

With **2.0×** storage amplification (most `GetStreamName()` streams): **~10,600 message rows written**.

`$all` reads return **all message rows** in DB (including link rows and parallel test pollution), so effective read volume on shared host is **higher than test-local writes** — by end of suite shared DB may hold **~12k–20k rows**, and `$all`/subscribe tests scan/deliver a fraction of that.

### ReactiveDomain fast — per-test (exact)

| Test | Writes | Reads (events loaded) |
| --- | ---: | ---: |
| `CanGetLatestVersionById` | **3,001** (3000 + Created) | **~3,000** full aggregate |
| `CanGetSpecificVersionFromFirstPageById` | 101 | ~65 |
| `CanGetSpecificVersionFromSubsequentPageById` | 501 | ~126 |
| `CanSaveExistingAggregate` | 152 | 150 |
| `CanCallSaveMultipleTimes` | 202 | 200 |
| `CanSaveMultiplesOfWritePageSize` | **1,501** | 1,500 |
| `ClearsEventsFromAggregateOnceCommitted` | 11 | minimal |
| `ThrowsOnRequestingSpecificVersionHigherThanExists` | 11 | failed get |
| `GetsEventsFromCorrectStreams` | 152 | 150 |
| `ThrowsOnGetNonExistentAggregate` | 0 | 0 |
| `ThrowsOnGetDeletedAggregate` | 11 | 0 |
| **StreamReaderTests** ctor (shared) | 10 | — |
| `can_read_forward_updating_stream` | **100** | variable (race) |
| `can_cancel_long_read` | **1,000** | 202 |
| `can_read_count_events` | **1,550** | **~3,190** (multiple full/partial reads) |
| `can_read_from_projection` | 16 | ~19 category reads |
| Other StreamReaderTests (7) | 1 | 10–20 each |
| **StreamStoreSubscriptionTests** ctor | 10 | — |
| 5 subscription tests | ~20 | live delivery |
| **StreamStoreReadTests** ctor | 10 | — |
| `can_read_stream_forward/backward` | 1 | ~30 slice reads |
| **WrongExpectedVersionTests** (2) | 4 | 0 |

**RD fast totals:** **~8,200 logical writes**, **~12,000–15,000 logical reads** (dominated by `CanGetLatestVersionById` + `can_read_count_events`).

RD aggregate streams use hyphenated GUID-based names → **~3.0×** storage row amplification → **~24,600 message rows** equivalent.

---

## Step 4 — Recorded runtimes (2026-06-19, Windows)

| Project | Tests | xUnit time | Wall clock | Avg / test (xUnit) |
| --- | ---: | ---: | ---: | ---: |
| Grpc.Sqlite fast | 205 | **1.6 s** | 3.3 s | **7.8 ms** |
| Grpc.Postgres fast | 205 | **14.6 s** | 16.1 s | **71 ms** |
| ReactiveDomain.Sqlite fast | 33 | **6.4 s** | 9.7 s | **194 ms** |
| ReactiveDomain.Postgres fast | 33 | **25.0 s** | 27.8 s | **758 ms** |

**Backend ratios (xUnit):** Postgres / Sqlite = **9.1×** (gRPC), **3.9×** (RD).

**Setup vs execution (gRPC):** Wall − xUnit ≈ **1.5–2 s** on both backends once Postgres container is warm → **~10%** of Postgres wall; **~50%** of Sqlite wall (build + host). The gap is **not** primarily Docker startup after the first Postgres project.

**Slowest individual tests (from prior runs / docs):**

| Test | Sqlite (approx) | Postgres (approx) |
| --- | ---: | ---: |
| `CanGetLatestVersionById` | ~1 s | **~5 s** |
| `can_read_count_events` | ~1 s | **~3–4 s** |
| `CanSaveMultiplesOfWritePageSize` | ~0.5 s | ~2 s |
| `append_to_stream_retry.can_retry` | ~4 s | ~4 s |
| Filtered `$all` subscribe (×4) | ~50–200 ms each | ~200–800 ms each |

---

## Step 5 — Derived throughput

Using **Step 3 estimates** and **Step 4 xUnit times** (execution only):

### gRPC fast tier

| Metric | Sqlite | Postgres |
| --- | ---: | ---: |
| Logical events written / s | 5,300 / 1.6 ≈ **3,300/s** | 5,300 / 14.6 ≈ **360/s** |
| Storage rows written / s (2×) | **6,600/s** | **730/s** |
| Logical read rows / s | 7,800 / 1.6 ≈ **4,900/s** | 7,800 / 14.6 ≈ **530/s** |
| Data written (est. 400 B/logical) | **~1.3 MB/s** | **~0.14 MB/s** |
| Effective gRPC+DB **transactions** (append batches ≈ 2,500) | **~1,600/s** | **~170/s** |

### RD fast tier (serial)

| Metric | Sqlite | Postgres |
| --- | ---: | ---: |
| Logical events written / s | 8,200 / 6.4 ≈ **1,280/s** | 8,200 / 25 ≈ **328/s** |
| Storage rows / s (3×) | **3,800/s** | **980/s** |
| Logical read rows / s | 13,000 / 6.4 ≈ **2,000/s** | 13,000 / 25 ≈ **520/s** |

### Combined fast conformance (gRPC + RD)

| Metric | Sqlite | Postgres |
| --- | ---: | ---: |
| Total xUnit time | **8.0 s** | **39.6 s** |
| Logical writes (est.) | **~13,500** | same |
| **Aggregate write throughput** | **~1,700/s** | **~340/s** |
| Postgres / Sqlite | | **~5×** combined |

---

## Step 6 — Comparison to Postgres baselines

Reference ranges for **small row INSERT + COMMIT** workloads (OLTP-style, indexed table, fsync on):

| Environment | Typical sustained single-row commits | Notes |
| --- | ---: | --- |
| Postgres on **metal** (local NVMe, tuned) | **2,000–8,000/s** | pgbench-like, minimal app logic |
| Postgres in **Docker Desktop (WSL2)** | **500–2,000/s** | 2–4× penalty vs metal common |
| **App with 2–3 inserts + selects per unit** | **200–800 logical units/s** | Matches StreamStore append loop |
| **Parallel clients + single writer lock** | Contention-limited | See below |

**Observed Postgres gRPC fast:** **~360 logical events/s** (parallel tests) → **~730 storage rows/s**.

**Observed Postgres RD fast:** **~328 logical events/s** (serial) → **~980 storage rows/s**.

### Interpretation

| Observation | vs baseline |
| --- | --- |
| RD serial **328/s** logical on Docker | **Low end** of “app with per-event index maintenance” (200–800) — plausible but worth optimizing |
| gRPC parallel **360/s** with **9×** Sqlite gap | Sqlite is in-process; Postgres adds TCP + Npgsql + Docker. **9× exceeds typical Docker penalty (2–4×)** → product path cost likely |
| gRPC **parallel slower per-row than RD serial** on Postgres | Suggests **lock/contention** (Postgres `pg_advisory_lock` + single write connection) under parallel xUnit |
| Two tests dominate RD time | `CanGetLatestVersionById` (3000 read), `can_read_count_events` (1550 write + heavy read) — **volume tests**, not latency outliers |

---

## Step 7 — Summary and root-cause hypotheses

### Effective load these suites represent

The fast conformance tiers are **moderate OLTP load**, not stress tests:

- **~13.5k logical events** written per full fast run (both backends)
- **~20k–28k storage rows** after index amplification
- **~20k+ logical reads**
- **~2.5k append transactions**
- **Payload:** mostly tiny (~12 B); a few **multi-MB** reads/writes in stream forward/backward theories
- **Concurrency:** gRPC **parallel** (biggest difference vs RD); RD **serial**

They are absolutely **defacto load tests** for a shared store under CI-like conditions, especially **gRPC Postgres with parallel fixtures**.

### Is Postgres “too slow”?

| Factor | Share of gap (estimate) | Evidence |
| --- | ---: | --- |
| Sqlite in-process vs Postgres over TCP/Docker | **30–40%** | Capabilities Postgres 4× slower on isolated DB too |
| **Per-event index writes** (`$et`/`$ce` links, 2–3 rows/event) | **25–35%** | Append loop issues 2–3 `ExecuteNonQuery` per event |
| **Parallel tests vs single writer lock** (Postgres advisory lock) | **20–30%** | gRPC parallel ≈ RD serial throughput on Postgres |
| Header **SELECT per event per stream** | **10–15%** | `GetOrCreateStreamHeader` in hot loop |
| Testcontainers / WSL2 (first run only) | **~10%** of wall | Warm run: xUnit ≈ wall − 1.5 s |

### Recommended root-cause investigations (next step)

1. **Postgres writer serialization** — profile wait time on advisory lock when xUnit runs 205 tests parallel on one DB.
2. **Append hot loop** — batch `$et`/`$ce` link writes; reduce `GetOrCreateStreamHeader` round trips (cache stream ids in transaction).
3. **Read path** — `$all` backward/forward at scale (`scripts/postgres-explain-scale.ps1` already seeds 100k rows); compare to test suite’s ~20k row shared DB.
4. **RD heavy tests** — `CanGetLatestVersionById` / `can_read_count_events` dominate Postgres RD time; paging efficiency in repository read path.
5. **CI vs local** — re-benchmark on GHA Postgres **service** (no Testcontainers) to separate Docker from product cost.

### What not to do

- Do **not** treat full conformance timing as a perf regression gate — load is heterogeneous and shared-DB polluted.
- Do **not** infer from Sqlite speed; in-process WAL is not comparable to Postgres deployment.

---

## Appendix — Default event size reference

```csharp
// EventStoreClientFixtureBase.cs
data: Encoding.UTF8.GetBytes($@"{{""x"":{index}}}"),      // ~8 bytes
metadata: Encoding.UTF8.GetBytes("\"" + new string('$', metadataSize) + "\""),  // metadataSize+2
type: type ?? TestEventType,  // "-"
```

```csharp
// Streams.Append.cs — per logical event in batch
// 1× INSERT user stream + 1× INSERT $et link [+ 1× $ce link if '-' in name]
// Each INSERT paired with streams UPDATE in same ExecuteNonQuery
```
