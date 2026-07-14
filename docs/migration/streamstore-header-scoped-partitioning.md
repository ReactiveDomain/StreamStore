# Header-scoped partitioning + per-schema parallel writers

> **Status: Implemented on this branch** (`condron/plugin-model`, PR #4). This document describes how
> the shipped feature works and why it is shaped the way it is; it is no longer a forward-looking plan.
>
> **Related work:** The downstream consumer — routing each PowerModels business to a dedicated Postgres
> schema via the `streamstore-partition` header — is described in
> [powermodels-data-storage-migration.md](powermodels-data-storage-migration.md) and lives in the
> sibling `event-systems/PowerModels` repo (still to be done).

## Context

An earlier iteration partitioned the Postgres backend by a prefix **parsed out of the stream name**
(`tenanta.order-{id}` → schema `tenanta`), with a single serialized write loop. That model had two limits:

1. A shard's `$et-Type` / `$all` were unreachable per-partition (those names carry no prefix to route on), and
   category streams had to stay `$ce-tenanta.order` rather than a clean `$ce-order` — because the prefix in the
   name was the only routing signal.
2. All writes serialized through one connection/loop, so partitions could not write concurrently.

The current implementation moves partition selection **off the stream name and onto a per-connection gRPC
header**, stores clean (prefix-stripped) names inside each schema, and gives each schema its **own independent
writer** so partitions commit in parallel. The isolated-shard data model (per-schema position sequence /
`$all` / indexes) is what makes parallel writers safe — there is no shared global sequence to serialize on.

How it behaves:
- **Header is the sole partition selector.** A request carries `streamstore-partition: <name>` (set by a client
  interceptor). No header → `public`. A header naming a new (valid) partition **auto-creates** its schema on
  first use; an invalid identifier is rejected. (Strict allow-list rejection is deferred to a later phase.)
  Name-derived prefix routing has been **removed**.
- **Clean in-schema names.** The server strips the partition prefix on write (stores `order-{id}`, `$ce-order`,
  `$$order-{id}`; `$et-Type`/`$all` are already prefix-free) and re-adds it on read so clients still see
  `tenanta.order-{id}`. This makes `$et`/`$all`/categories fully addressable within a shard.
- **Per-schema parallel writers** (Postgres). One writer = one schema = one pinned connection + loop + advisory
  lock + header cache + position counter. Serialized **within** a schema, concurrent **across** schemas. SQLite
  keeps its single writer (one "public" writer).

## Routing + name normalization

A header constant `streamstore-partition` is resolved once per gRPC call from `context.RequestHeaders`
(every method — `Append`, `Read`, `Delete`, `Tombstone` — receives `ServerCallContext`):
- **absent →** `public`.
- **present →** validated as a safe schema identifier (`^[a-z][a-z0-9_]*$`, not `public`/`pg_*`; invalid →
  `InvalidArgument`), then the partition is **auto-created** on first use: its schema + tables + function and its
  `PartitionWriter` are ensured (idempotent), and the call routes to it. There is **no allow-list rejection** in
  this phase — any valid new partition is provisioned on demand. (A later phase can re-enable
  `RpcExceptions.UnknownPartitionPrefix` to gate against a configured allow-list; the validation and
  ensure-provision plumbing here is what that toggle would sit on top of.)

`EnsurePartition(name)` is the single idempotent provisioning entry point used by both reads and writes: under one
provisioning lock, `CREATE SCHEMA IF NOT EXISTS` + the schema-object DDL, then build/seed the `PartitionWriter` and
add it to `_writers`. Concurrent first-touches of the same new partition race into one creation; a read of a
brand-new partition just provisions an empty schema and returns nothing.

Two pure helpers replaced the name-derived router:
- `NormalizeForStorage(name, partition)` — for non-`public`, strips a leading `{partition}.` that sits right after
  any system marker: `$ce-tenanta.x`→`$ce-x`, `$$tenanta.x`→`$$x`, `tenanta.x`→`x`; `$et-…`, `$all`, and names
  without the prefix pass through. Applied **once** at gRPC method entry, so every downstream name (category via
  `streamName.Category`, `$et-{type}`, link payloads `{rev}@{name}`, storage) is naturally clean.
- `DenormalizeForClient(name, partition)` — inverse; re-adds `{partition}.` after the marker. Applied where a
  client-facing `StreamIdentifier` is built for returned events (`ToRecordedEvent` / the `$all` read row → both the
  link and the resolved event), so RD sees exactly the names it sent.

`SetSearchPath` for reads is keyed off the call's resolved partition (threaded through `Enumerate`/the read methods)
instead of being re-derived from the stream name. `$all` reads use the call's partition, not hardcoded `public`.

## Per-schema parallel writers

`PartitionWriter` (`src/Grpc/Streams.PartitionWriter.cs`) owns all per-schema write state, replacing the former
singletons on [Streams.cs](../../src/Grpc/Streams.cs) and [Streams.Storage.cs](../../src/Grpc/Streams.Storage.cs):

| Per-writer (was singleton) | Shared on `Streams` |
| --- | --- |
| pinned write `DbConnection` (search_path set **once** at open) | `_postgresDataSource`, `_readConnectionFactory` |
| advisory lock, keyed by schema: `pg_advisory_lock(hash("StreamStore.Writer:" + schema))` | `_schemaPrefixes`, `_logger`, `_systemClock`, size limits |
| `Channel<WriteMessage> Writes` + its write loop | `_cts`, `OnActivity` |
| header cache `Dictionary<string,StreamHeaderCacheEntry>` (key = plain hash; per-writer isolation drops `ScopedCacheKey`) | `_backend` |
| `long NextPosition` (seeded from this schema's `MAX(position)`) | |
| `ConcurrentDictionary<Guid,SemaphoreSlim> Subscriptions` (woken only by **this** writer's commits) | |

`Streams` holds `ConcurrentDictionary<string,PartitionWriter> _writers`. `public` (and any prefixes pre-seeded via
`STREAMSTORE_PG_SCHEMAS`) are provisioned at startup; everything else is created lazily by `EnsurePartition` on first
header use. SQLite gets a single `public` writer and ignores the header. Per-schema-keyed advisory locks mean two
processes could own disjoint schema sets (multi-process sharding); a lock conflict on a schema this instance owns
still throws, preserving the `second_streams_instance_fails_advisory_lock` behavior.

The write SQL stays where it was; only state access was re-homed. The write methods —
`AppendToStreamCore`/`BuildAppendBatchPlan`/`Execute*AppendBatch` ([Streams.AppendBatch.cs](../../src/Grpc/Streams.AppendBatch.cs)),
`GetOrCreateStreamHeader`/`LoadStreamHeaderFromDb` ([Streams.Append.cs](../../src/Grpc/Streams.Append.cs)),
`DeleteStreamInternal`/`TombstoneStreamInternal` ([Streams.Delete.cs](../../src/Grpc/Streams.Delete.cs)),
`WriteMetadataEvent` ([Streams.Metadata.cs](../../src/Grpc/Streams.Metadata.cs)), and the
[Streams.WriteCache.cs](../../src/Grpc/Streams.WriteCache.cs) helpers — take a `PartitionWriter writer` parameter and
use `writer.Connection` / `writer.HeaderCache` / `writer.NextPosition` instead of instance fields. The loop runs once
per writer; after each committed message it releases **its own** subscriptions (folding in the former
`_writeCompleted`/`WriteCompletedLoop`) and signals `OnActivity`. `_currentWriteSchema`, the `NextPosition` property,
`_nextPositionBySchema`, `PrepareWriteSchema`, and the per-op write `SetSearchPath` are gone — each writer's connection
is pinned to its schema for life.

gRPC write methods ([Streams.Append.cs](../../src/Grpc/Streams.Append.cs#L75),
[Streams.Delete.cs](../../src/Grpc/Streams.Delete.cs#L21)) resolve the partition from the header, normalize the stream
name, enqueue on `_writers[schema].Writes`, and await the TCS. Subscriptions register their semaphore with
`_writers[schema].Subscriptions`. `Dispose` tears down every writer (complete channel, release lock, close connection)
then `_cts`/`_postgresDataSource`.

## Client interceptor + ReactiveDomain wiring

- `PartitionInterceptor : Grpc.Core.Interceptors.Interceptor` adds `streamstore-partition: <value>` to every call (the
  `ConnectionNameInterceptor` pattern from KurrentDB.Client). Installed via `KurrentDBClientSettings.Interceptors`
  (connection-wide — per-call custom headers aren't exposed, which matches "one connection = one partition").
- **ReactiveDomain**: [ESDBConnectionWrapper](../../tests/API/ReactiveDomain/ESDBConnectionWrapper.cs) (and the product
  connection factory) installs the interceptor when a partition is configured. RD keeps its
  `PrefixedCamelCaseStreamNameBuilder` (the server strips/reconstructs), so the only RD-side change is threading the
  prefix to the connection so the interceptor can send it.

## Files

- New: `src/Grpc/Streams.PartitionWriter.cs`; `src/Grpc/PartitionInterceptor.cs` + header constant (shared client/server location).
- Reworked: `Streams.cs` (writer map, dispatch, dispose), `Streams.Storage.cs` (per-writer provisioning/seed/lock; dropped position-dict + `_currentWriteSchema`), `Streams.Partitioning.cs` (header resolve + normalize/denormalize; name-router removed), `Streams.Read.cs` (partition threaded through; denormalized outputs), and the write methods above (added `writer` param).
- `Program.cs` keeps `STREAMSTORE_PG_SCHEMAS`; the RD connection factory + `ESDBConnectionWrapper` add the interceptor.

## Tests

`PostgresTestSession` / `PostgresTestClient` gained a partition-header client helper
(`KurrentDBClientSettings.Interceptors = [new PartitionInterceptor("tenanta")]`).
`postgres_schema_partitioning.cs` covers header routing; `partition_prefix_resolver.cs` covers
`NormalizeForStorage`/`DenormalizeForClient` as unit tests.

- **Header routing + clean names**: a client with the `tenanta` header writes `tenanta.order-{id}` → the row lands in `tenanta`, and raw `SELECT id_original FROM tenanta.streams` shows the **stripped** `order-{id}` / `$ce-order`; the read-back `StreamId` is the reconstructed `tenanta.order-{id}`.
- **Per-shard `$et`/`$all` reachable**: with the `tenanta` header, reading `$all` and `$et-Type` returns that shard's events (and only those).
- **Gating + auto-create**: a no-header client sees `public` only and cannot read tenant data; a header naming a brand-new partition **auto-provisions** an empty schema (no rejection this phase); an invalid identifier is rejected with `InvalidArgument`.
- **Parallel writers**: concurrent appends to several schemas all succeed with independent position sequences; within one schema, expected-version/position ordering still holds. The restart-rehydrates-per-schema-counter and writer-lock tests run per-writer.
- **Backward compat**: `API.Grpc.Postgres`, `API.ReactiveDomain.Postgres`, `API.Grpc.Sqlite` run with no prefixes / no header → everything `public`, unchanged.

Full Postgres + SQLite conformance suites are green in CI (Testcontainers `postgres:16` / `STREAMSTORE_PG_CONNECTION`).
