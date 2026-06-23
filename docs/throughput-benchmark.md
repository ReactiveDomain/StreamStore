# Throughput benchmark — SQLite vs Postgres

_How fast can StreamStore read and write, on each backend, and how much does the **deployment topology**
matter? The short answer: a lot — the network position of the store decides which backend is faster._

This is **throughput** (events/sec under a mixed read+write load), distinct from
[`tests/benchmarks-and-failures.md`](../tests/benchmarks-and-failures.md), which is about **test-suite wall
clock**.

## What's measured

A mixed workload: **4 concurrent writers** appending in batches + **8 concurrent readers** streaming a
seeded stream, events sized at **1440 B** (15× a serialized ReactiveDomain "woftam" event), ≥10k events
pushed through. Metric: events/sec end-to-end (write, read, combined).

Three topologies, because they give different answers:

| Topology | What it is | Harness |
|---|---|---|
| **Storage-layer** | In-process `Grpc.Streams`, no gRPC/network. Isolates the engine. | `tests/API/Grpc/throughput_benchmark.cs` |
| **E2E in-process** | Real gRPC, but the store is co-located with the client (loopback). The "embedded" deployment. | `tests/API/ReactiveDomain/end_to_end_throughput.cs` |
| **Containerized** | Host + storage run as **network services** in containers; client connects over the network. The Azure deployment. | `host/StreamStore.Host` + `tools/Benchmark` + `docker-compose.benchmark.yml` |

All three are `[Category=Benchmark]` / excluded from CI; run them explicitly (below).

## Headline result

**Write throughput, events/sec, by batch size:**

| | Storage-layer (in-proc) | | E2E in-process (loopback) | | **Containerized (over network)** | |
|---:|---:|---:|---:|---:|---:|---:|
| batch | SQLite | Postgres | SQLite | Postgres | **SQLite** | **Postgres** |
| 10 | ~3,500 | ~3,000 | 3,490 | 976 | 4,023 | 3,381 |
| 65 | ~3,800 | ~12,000 | 4,040 | 4,700 | 3,572 | **10,688** |
| 1000 | 3,602 | 32,632 | ~4,300 | ~30,000 | 3,809 | **14,534** |

**Read throughput** stays comparable across backends (~125k–340k events/sec depending on topology),
slightly favoring SQLite (local file vs Postgres-over-network). Reads are not the differentiator.

### Findings

1. **SQLite write throughput is flat (~3,500–4,000/s) regardless of batch size.** It's engine/CPU- and
   fsync-bound, not round-trip-bound — bigger batches don't help it.
2. **Postgres write throughput scales steeply with batch size** (it's round-trip-bound): each batch commits
   as one `unnest`-based array insert, so fewer round-trips per event ⇒ more events/sec. ~8× across the
   sweep.
3. **The deployment topology decides the winner:**
   - **Co-located / embedded** (store in the same process as the client, no network): SQLite wins at small
     batches; the crossover is ~batch 65.
   - **Network service** (the Azure topology — store in a container, clients over gRPC): the crossover drops
     to **~batch 10–15**, and Postgres pulls away (3× at batch 65, ~3.8× at batch 1000). The client→host
     network hop gates SQLite (whose writes were otherwise cheap) but barely touches Postgres, whose
     host→DB hop is fast container-to-container.
4. **The in-process numbers flatter SQLite for a topology that won't exist in production.** If the store is
   deployed as a network service, **Postgres is the better write backend at any realistic batch size.**
   SQLite only wins when embedded in the client's process.

## Reproduce

### Containerized (the meaningful comparison)

```bash
docker compose -f docker-compose.benchmark.yml up --build -d   # SQLite host :8080, Postgres host :8081, KurrentDB :2113
pwsh scripts/throughput-benchmark.ps1 -Batches 10,65,1000      # warmed-up sweep, StreamStore backends
pwsh scripts/throughput-benchmark.ps1 -Batches 10,65,1000 -IncludeKurrentDB  # add standard KurrentDB docker node
docker compose -f docker-compose.benchmark.yml down -v
```

`scripts/throughput-benchmark.ps1` runs `tools/Benchmark` (an ESDB gRPC client) against both hosts. Tune
with `-Writers`, `-Readers`, `-PerWriter`, `-Seed`, `-EventSize`, `-Batches`, or the corresponding env vars
on `tools/Benchmark` directly (`TARGET`, `BATCH`, `EVENT_SIZE`, …).

> On Docker Desktop / Windows, target **`127.0.0.1`, not `localhost`**: `localhost` resolves to `::1` and can
> hit a stale WSL port relay after a container recreate, hanging the gRPC handshake. The defaults already use
> `127.0.0.1`.

### In-process (storage-layer and loopback e2e)

```bash
dotnet test tests/API/Grpc.Sqlite       --filter "Category=Benchmark"   # storage-layer, SQLite
dotnet test tests/API/Grpc.Postgres     --filter "Category=Benchmark"   # storage-layer, Postgres
dotnet test tests/API/ReactiveDomain.Sqlite   --filter "Category=Benchmark"   # e2e loopback
dotnet test tests/API/ReactiveDomain.Postgres --filter "Category=Benchmark"
```

The in-process backend follows the shell (`.Sqlite` vs `.Postgres`); the containerized backend follows the
host's env (`STREAMSTORE_PG_CONNECTION` set ⇒ Postgres).

## Caveats

- **Indicative, single-run, one machine** (Windows 11, .NET 10, Docker Desktop / WSL2). Treat the *shape* of
  the curves as the result, not the absolute numbers.
- **Windows ↔ Docker boundary**: the client→host hop crosses docker-proxy/WSL2, which is slower than a native
  Linux/Azure network. Both backends would post higher absolute numbers on Azure (Linux throughout, faster
  disks), but the relative story — SQLite flat/RTT-bound, Postgres scaling — is fundamental.
- **SQLite fsync in a container** also drags its writes; faster Azure storage helps it somewhat but doesn't
  change the scaling behavior.
- **Single writer** by design (capacity-1 write channel): concurrent writers serialize through one write
  loop, so they don't scale writes — they show queueing.
