# StreamStore

[![CI](https://github.com/ReactiveDomain/StreamStore/actions/workflows/ci.yml/badge.svg?branch=main)](https://github.com/ReactiveDomain/StreamStore/actions/workflows/ci.yml)
[![Release](https://github.com/ReactiveDomain/StreamStore/actions/workflows/release.yml/badge.svg)](https://github.com/ReactiveDomain/StreamStore/actions/workflows/release.yml)
[![Packages](https://img.shields.io/github/v/tag/ReactiveDomain/StreamStore?sort=semver&label=packages)](https://github.com/ReactiveDomain/StreamStore/actions/workflows/release.yml)

A wire-compatible ESDB event store: the gRPC `Streams` service over an embeddable
storage engine, with **two interchangeable backends — SQLite and PostgreSQL** — selected at deploy time.
Clients talk to it with the standard [`KurrentDB.Client`](https://www.nuget.org/packages/KurrentDB.Client).

Distributed as **NuGet packages** on the ReactiveDomain GitHub Packages feed, and as a **Docker image** on GHCR.

## Disclaimer and caution
This tool is designed to support development activities by teams that understand and are prepared to actively support the tool *when* things break.
It is not certified for any use and users assume all risk.
For production cases we strongly recommend [KurrentDB](https://kurrentdb.kurrent.io/kurrentdb)

## Releases

The packages badge above shows the latest version, cut by the [release workflow](.github/workflows/release.yml) on every `v*` tag; the
`main` [CI badge](https://github.com/ReactiveDomain/StreamStore/actions/workflows/ci.yml) above reflects the
last run on merge to `main`.

- **NuGet:** `ReactiveDomain.StreamStore`, `.Sqlite`, `.Postgres` on the ReactiveDomain GitHub Packages feed — see [Consume as NuGet packages](#consume-as-nuget-packages).
- **Docker:** `ghcr.io/reactivedomain/streamstore:<version>` (also `:<major>.<minor>` and `:latest`).

## Packages

| Package | Description |
|---|---|
| `ReactiveDomain.StreamStore` | Core — gRPC service, protos, `IStorageEngine` SPI |
| `ReactiveDomain.StreamStore.Sqlite` | SQLite backend (`SqliteStorageEngine` + DI extension) |
| `ReactiveDomain.StreamStore.Postgres` | PostgreSQL backend (`PostgresStorageEngine` + DI extension) |

## Consume as NuGet packages

Add the ReactiveDomain GitHub Packages feed to your `nuget.config`:

```xml
<packageSources>
  <add key="nuget.org" value="https://api.nuget.org/v3/index.json" />
  <add key="ReactiveDomain" value="https://nuget.pkg.github.com/ReactiveDomain/index.json" />
</packageSources>
<packageSourceCredentials>
  <ReactiveDomain>
    <add key="Username" value="USERNAME" />
    <add key="ClearTextPassword" value="%GITHUB_PACKAGES_TOKEN%" />
  </ReactiveDomain>
</packageSourceCredentials>
<packageSourceMapping>
  <packageSource key="ReactiveDomain">
    <package pattern="ReactiveDomain.StreamStore*" />
  </packageSource>
</packageSourceMapping>
```

### Embed in-process (SQLite)

```csharp
var builder = WebApplication.CreateBuilder();
builder.WebHost.ConfigureKestrel(k => k.ListenAnyIP(5080, o => o.Protocols = HttpProtocols.Http2));
builder.Services.AddGrpc();
builder.Services.AddStreamStoreSqlite(new FileInfo("events.db"));

var app = builder.Build();
_ = app.Services.GetRequiredService<ReactiveDomain.StreamStore.Grpc.Streams>(); // eager init
app.MapGrpcService<ReactiveDomain.StreamStore.Grpc.Streams>();
app.Run();
// Connect: esdb://127.0.0.1:5080?tls=false
```

## Run as a container (GHCR)

```bash
docker pull ghcr.io/reactivedomain/streamstore:<version>

# SQLite
docker run -p 8080:8080 -v streamstore-data:/data ghcr.io/reactivedomain/streamstore:<version>

# Postgres
docker run -p 8080:8080 \
  -e STREAMSTORE_PG_CONNECTION="Host=pg;Database=events;Username=app;Password=secret" \
  ghcr.io/reactivedomain/streamstore:<version>
```

Connect: `esdb://127.0.0.1:8080?tls=false`

### Docker Compose (Postgres consumer)

Run StreamStore against a Postgres instance and reach it from another service on the same Compose
network by its service name:

```yaml
services:
  postgres:
    image: postgres:16
    environment:
      POSTGRES_USER: app
      POSTGRES_PASSWORD: secret
      POSTGRES_DB: events
    healthcheck:
      test: ["CMD-SHELL", "pg_isready -U app -d events"]
      interval: 5s
      timeout: 5s
      retries: 5

  streamstore:
    image: ghcr.io/reactivedomain/streamstore:<version>
    environment:
      STREAMSTORE_PG_CONNECTION: "Host=postgres;Database=events;Username=app;Password=secret"
    depends_on:
      postgres:
        condition: service_healthy
    ports:
      - "8080:8080"
```

From another service on this network, connect with `esdb://streamstore:8080?tls=false` (use the
`streamstore` service name as the host). From the host machine, use `esdb://127.0.0.1:8080?tls=false`.

## Backends

Storage is chosen via DI extensions provided by the backend packages:

```csharp
// SQLite (ReactiveDomain.StreamStore.Sqlite)
builder.Services.AddStreamStoreSqlite(new FileInfo("events.db"));

// SQLite, multi-database: one endpoint serving a directory of {id}.db files (see below)
builder.Services.AddStreamStoreSqliteMultiDb(new DirectoryInfo("data"));

// Postgres (ReactiveDomain.StreamStore.Postgres)
builder.Services.AddStreamStorePostgres(connectionString, schemaPrefixes);
```

Both implement the same gRPC/ESDB semantics (expected-version, soft/hard delete, `$tb`/`$maxCount`,
metastreams, `$et-`/`$ce-` index links, link resolution, filtered `$all`, live subscriptions). The write
path is **single-writer** (a capacity-1 channel + one write connection; Postgres also holds a session
advisory lock); reads use a pooled connection path. See
[`docs/postgres-implementation-plan.md`](docs/postgres-implementation-plan.md).

## Layout

| Path | What |
|---|---|
| `src/` | `StreamStore.csproj` — Core library: `Grpc.Streams` service + `IStorageEngine` SPI |
| `src/StreamStore.Sqlite/` | SQLite backend package |
| `src/StreamStore.Postgres/` | PostgreSQL backend package |
| `host/StreamStore.Host/` | Minimal runnable gRPC host (Kestrel + h2c) + `Dockerfile` |
| `tools/Benchmark/` | Standalone gRPC throughput client |
| `tools/PostgresScaleSeed/` | Postgres scale-seeding tool (for `EXPLAIN` work) |
| `tests/` | API (gRPC + ReactiveDomain) and Application suites — see [`tests/README.md`](tests/README.md) |
| `docs/` | Design, the Postgres port, and the [throughput benchmark](docs/throughput-benchmark.md) |

## Run the host

The host serves `Grpc.Streams` over **plaintext HTTP/2 (h2c)** — clients connect with `tls=false`. SQLite by
default; set `STREAMSTORE_PG_CONNECTION` for Postgres.

| Env | Default | Meaning |
|---|---|---|
| `PORT` | `8080` | listen port |
| `STREAMSTORE_PG_CONNECTION` | _(unset)_ | if set → Postgres; otherwise SQLite |
| `DATA_DIR` | `/data` | SQLite data directory: one `{id}.db` per database (default `streamstore.db`) |
| `STREAMSTORE_SQLITE_DBS` | _(unset)_ | comma-separated database ids to provision at startup; others appear on first use |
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
> those around it (e.g. ReactiveDomain.Backend's worker host wraps it with Azure blob cold storage + a global
> lock).

### Multi-database SQLite

On SQLite the host serves **many databases behind the one endpoint**, selected per connection by the
`streamstore-partition` gRPC header (client side: `PartitionInterceptor`) — the SQLite analog of the Postgres
schema partitioning, mapping an id to a **dedicated file + engine** instead of a schema:

- Each id is a self-contained store — its own `{id}.db` under `DATA_DIR` with its own `$all`, position
  sequence, writer, and index links; writes to different ids never serialize against each other.
- An unknown id is **provisioned on first use**; `STREAMSTORE_SQLITE_DBS` pre-provisions a set at startup.
- **No header → `streamstore.db`**, byte-for-byte the single-database host behavior.
- Name semantics match a Postgres schema shard exactly: a leading `{id}.` is stripped going in and re-added
  going out, so the file stores prefix-free names ("ship the file" hands over a clean store) while clients see
  their prefixed names — including in stream-name filters and link payloads.
- Ids follow the partition grammar (`[a-z][a-z0-9_]*`; `public`, `pg_*`, and `streamstore` reserved) and double
  as the file name.

This is the dev-sidecar shape for multi-context consumers: the app opens one connection per context, stamped
with the context id, and the host provisions and routes — the same client seam the hosted backend uses.

```csharp
var settings = KurrentDBClientSettings.Create("esdb://127.0.0.1:8080?tls=false");
settings.Interceptors = [new PartitionInterceptor("tenant_a")]; // one connection = one database
```

## Tests

API runs against **both backends** via thin shell projects; Postgres uses Testcontainers (Docker) or
`STREAMSTORE_PG_CONNECTION`. Tests are tiered (main / private / dedicated / long). Full details and the CI
matrix: [`tests/README.md`](tests/README.md).

Building needs the .NET 11 SDK, and the tests also need the .NET 10 runtime: they run on both frameworks. To run one,
add `-p:LibTargetFrameworks=net11.0 -p:TestTargetFrameworks=net11.0`.

```bash
# Main tier (merge gate), per backend
dotnet test tests/API/Grpc.Sqlite
dotnet test tests/API/Grpc.Postgres
dotnet test tests/API/ReactiveDomain.Sqlite
dotnet test tests/API/ReactiveDomain.Postgres
dotnet test tests/Application/Sqlite
dotnet test tests/Application/Postgres

# Other tiers
dotnet test tests/API/Grpc.Sqlite --filter "Category=PrivateServer"
dotnet test tests/API/Grpc.Sqlite --filter "Category=DedicatedDatabase"
dotnet test tests/API/Grpc.Sqlite --filter "Category=LongRunning"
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
