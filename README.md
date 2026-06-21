# StreamStore

A wire-compatible KurrentDB / EventStoreDB event store: the gRPC `Streams` service over an embeddable
storage engine, with **two interchangeable backends — SQLite and PostgreSQL** — selected at deploy time.
Clients talk to it with the standard [`KurrentDB.Client`](https://www.nuget.org/packages/KurrentDB.Client).

> Namespace note: the code still lives under `PowerModels.Persistence` (it was extracted from
> PowerModels.Backend). See [`EVALUATION.md`](EVALUATION.md) and [`MIGRATION-PLAN.md`](MIGRATION-PLAN.md).

## Backends

Storage is chosen via `StorageOptions`:

```csharp
new Grpc.Streams(StorageOptions.ForSqlite(new FileInfo("events.db")), clock, logger);
new Grpc.Streams(StorageOptions.ForPostgres(connectionString),        clock, logger);
```

Both implement the same gRPC/ESDB semantics (expected-version, soft/hard delete, `$tb`/`$maxCount`,
metastreams, `$et-`/`$ce-` index links, link resolution, filtered `$all`, live subscriptions). The write
path is **single-writer** (a capacity-1 channel + one write connection; Postgres also holds a session
advisory lock); reads use a pooled connection path. See
[`docs/postgres-implementation-plan.md`](docs/postgres-implementation-plan.md).

## Layout

| Path | What |
|---|---|
| `src/` | `StreamStore.csproj` — the library: `Grpc.Streams` service + storage engine |
| `host/StreamStore.Host/` | Minimal runnable gRPC host (Kestrel + h2c) + `Dockerfile` |
| `tools/Benchmark/` | Standalone gRPC throughput client |
| `tools/PostgresScaleSeed/` | Postgres scale-seeding tool (for `EXPLAIN` work) |
| `tests/` | Conformance (gRPC + ReactiveDomain) and Capabilities suites — see [`tests/README.md`](tests/README.md) |
| `docs/` | Design, the Postgres port, and the [throughput benchmark](docs/throughput-benchmark.md) |

## Run the host

The host serves `Grpc.Streams` over **plaintext HTTP/2 (h2c)** — clients connect with `tls=false`. SQLite by
default; set `STREAMSTORE_PG_CONNECTION` for Postgres.

| Env | Default | Meaning |
|---|---|---|
| `PORT` | `8080` | listen port |
| `STREAMSTORE_PG_CONNECTION` | _(unset)_ | if set → Postgres; otherwise SQLite |
| `DATA_DIR` | `/data` | SQLite database directory |
| `MAX_APPEND_SIZE` | `16777216` | max append size in bytes (16 MiB) |

```bash
# Local (SQLite)
DATA_DIR=./data PORT=8080 dotnet run --project host/StreamStore.Host

# Docker (SQLite)
docker build -f host/StreamStore.Host/Dockerfile -t streamstore-host .
docker run -p 8080:8080 streamstore-host

# Docker (Postgres)
docker run -p 8080:8080 -e STREAMSTORE_PG_CONNECTION="Host=…;Database=…;Username=…;Password=…" streamstore-host
```

Connect a client at `esdb://127.0.0.1:8080?tls=false`.

> This is a **minimal** host (storage service only — no TLS/auth/cold-storage). A production deployment adds
> those around it (e.g. PowerModels.Backend's worker host wraps it with Azure blob cold storage + a global
> lock).

## Tests

Conformance runs against **both backends** via thin shell projects; Postgres uses Testcontainers (Docker) or
`STREAMSTORE_PG_CONNECTION`. Tests are tiered (fast / private / dedicated / long). Full details and the CI
matrix: [`tests/README.md`](tests/README.md).

```bash
# Fast tier (merge gate), per backend
dotnet test tests/Conformance/Grpc.Sqlite
dotnet test tests/Conformance/Grpc.Postgres
dotnet test tests/Conformance/ReactiveDomain.Sqlite
dotnet test tests/Conformance/ReactiveDomain.Postgres
dotnet test tests/Capabilities/Sqlite
dotnet test tests/Capabilities/Postgres

# Other tiers
dotnet test tests/Conformance/Grpc.Sqlite --filter "Category=PrivateServer"
dotnet test tests/Conformance/Grpc.Sqlite --filter "Category=DedicatedDatabase"
dotnet test tests/Conformance/Grpc.Sqlite --filter "Category=LongRunning"
```

## Throughput benchmark

Which backend is faster depends on **deployment topology** (embedded vs network service) and **batch size**.
Reproducible setup, results, and analysis: **[`docs/throughput-benchmark.md`](docs/throughput-benchmark.md)**.

```bash
docker compose -f docker-compose.benchmark.yml up --build -d   # SQLite :8080, Postgres :8081
pwsh scripts/throughput-benchmark.ps1 -Batches 10,65,1000
docker compose -f docker-compose.benchmark.yml down -v
```

TL;DR: SQLite write throughput is flat (~4k events/s, batch-independent); Postgres scales with batch size
and, once both run as **containerized network services** (the deployed shape), Postgres is the faster write
backend above ~batch 10–15.
