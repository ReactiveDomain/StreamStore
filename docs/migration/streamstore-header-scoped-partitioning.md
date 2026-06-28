# Header-scoped partitioning + per-schema parallel writers

> **Related plan:** This is the StreamStore server-side feature consumed by
> [powermodels-data-storage-migration.md](powermodels-data-storage-migration.md), which routes each
> PowerModels business to a dedicated Postgres schema via the `streamstore-partition` header and
> per-schema writers described here.

## Context

Phase 1 (already implemented and merged on this branch) made the Postgres backend partition by a prefix **parsed
out of the stream name** (`tenanta.order-{id}` → schema `tenanta`), with a single serialized write loop. That model
has two limits the user wants fixed:

1. A shard's `$et-Type` / `$all` are unreachable per-partition (those names carry no prefix to route on), and category
   streams must stay `$ce-tenanta.order` rather than a clean `$ce-order` — because the prefix in the name is the only
   routing signal.
2. All writes serialize through one connection/loop, so partitions can't write concurrently.

**This phase** moves partition selection **off the stream name and onto a per-connection gRPC header**, stores clean
(prefix-stripped) names inside each schema, and gives each schema its **own independent writer** so partitions commit
in parallel. The isolated-shard data model from phase 1 (per-schema position sequence / `$all` / indexes) is what makes
parallel writers safe — there is no shared global sequence to serialize on.

Decisions locked with the user:
- **Header is the sole partition selector.** Request carries `streamstore-partition: <name>` (set by a client
  interceptor). No header → `public`. A header naming a new (valid) partition **auto-creates** its schema on first use;
  an invalid identifier is rejected. (Strict allow-list rejection is deferred to a later phase.) Name-derived prefix
  routing from phase 1 is **removed**.
- **Clean in-schema names.** The server strips the partition prefix on write (stores `order-{id}`, `$ce-order`,
  `$$order-{id}`; `$et-Type`/`$all` are already prefix-free) and re-adds it on read so clients still see
  `tenanta.order-{id}`. This makes `$et`/`$all`/categories fully addressable within a shard.
- **Per-schema parallel writers** (Postgres). One writer = one schema = one pinned connection + loop + advisory lock +
  header cache + position counter. Serialized **within** a schema, concurrent **across** schemas. SQLite keeps its single
  writer (one "public" writer).

## Routing + name normalization (the "fix")

Add a header constant `streamstore-partition` and resolve the partition once per gRPC call from `context.RequestHeaders`
(every method — `Append`, `Read`, `Delete`, `Tombstone` — already receives `ServerCallContext`):
- **absent →** `public`.
- **present →** validate it is a safe schema identifier (`^[a-z][a-z0-9_]*$`, not `public`/`pg_*`; invalid → `InvalidArgument`),
  then **auto-create** the partition on first use: ensure its schema + tables + function and its `PartitionWriter` exist
  (idempotent), and route to it. There is **no allow-list rejection this phase** — any valid new partition is provisioned
  on demand. (Next phase re-enables `RpcExceptions.UnknownPartitionPrefix` to gate against a configured allow-list; the
  validation and ensure-provision plumbing added here is what that toggle will sit on top of.)

`EnsurePartition(name)` is the single idempotent provisioning entry point used by both reads and writes: under one
provisioning lock, `CREATE SCHEMA IF NOT EXISTS` + the schema-object DDL, then build/seed the `PartitionWriter` and add it
to `_writers`. Concurrent first-touches of the same new partition race into one creation; a read of a brand-new partition
just provisions an empty schema and returns nothing.

Two pure helpers (replace the name-derived `ResolvePartitionSchema`/`ExtractPrefix` router; `ExtractPrefix` logic is
repurposed only to locate the marker boundary):
- `NormalizeForStorage(name, partition)` — for non-`public`, strip a leading `{partition}.` that sits right after any
  system marker: `$ce-tenanta.x`→`$ce-x`, `$$tenanta.x`→`$$x`, `tenanta.x`→`x`; `$et-…`, `$all`, and names without the
  prefix pass through. Applied **once** at gRPC method entry, so every downstream name (category via `streamName.Category`,
  `$et-{type}`, link payloads `{rev}@{name}`, storage) is naturally clean.
- `DenormalizeForClient(name, partition)` — inverse; re-adds `{partition}.` after the marker. Applied where a
  client-facing `StreamIdentifier` is built for returned events (`ToRecordedEvent` / the `$all` read row → both the link
  and the resolved event), so RD sees exactly the names it sent.

`SetSearchPath` for reads is keyed off the call's resolved partition (passed down through `Enumerate`/the read methods)
instead of being re-derived from the stream name. `$all` reads use the call's partition, not hardcoded `public`.

## Per-schema parallel writers

Introduce `PartitionWriter` (new `src/Grpc/Streams.PartitionWriter.cs`) owning all per-schema write state, replacing the
singletons in [Streams.cs](../../src/Grpc/Streams.cs) and
[Streams.Storage.cs](../../src/Grpc/Streams.Storage.cs):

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
processes could own disjoint schema sets (multi-process sharding); a lock conflict on a schema this instance owns still
throws, preserving the `second_streams_instance_fails_advisory_lock` behavior.

Refactor pattern for the write SQL (keep the SQL where it is; re-home only state access): the existing write methods —
`AppendToStreamCore`/`BuildAppendBatchPlan`/`Execute*AppendBatch` ([Streams.AppendBatch.cs](../../src/Grpc/Streams.AppendBatch.cs)),
`GetOrCreateStreamHeader`/`LoadStreamHeaderFromDb` ([Streams.Append.cs](../../src/Grpc/Streams.Append.cs)),
`DeleteStreamInternal`/`TombstoneStreamInternal` ([Streams.Delete.cs](../../src/Grpc/Streams.Delete.cs)),
`WriteMetadataEvent` ([Streams.Metadata.cs](../../src/Grpc/Streams.Metadata.cs)), and the
[Streams.WriteCache.cs](../../src/Grpc/Streams.WriteCache.cs) helpers — take a
`PartitionWriter writer` parameter and use `writer.Connection` / `writer.HeaderCache` / `writer.NextPosition` instead of
the instance fields. The loop runs once per writer; after each committed message it releases **its own** subscriptions
(folding in today's `_writeCompleted`/`WriteCompletedLoop`) and signals `OnActivity`. Drop `_currentWriteSchema`,
`NextPosition` property, `_nextPositionBySchema`, `PrepareWriteSchema`, and the per-op write `SetSearchPath` — each writer's
connection is pinned to its schema for life.

gRPC write methods ([Streams.Append.cs](../../src/Grpc/Streams.Append.cs#L75),
[Streams.Delete.cs](../../src/Grpc/Streams.Delete.cs#L21)): resolve partition from header,
normalize the stream name, enqueue on `_writers[schema].Writes`, await the TCS. Subscriptions register their semaphore with
`_writers[schema].Subscriptions`. `Dispose` tears down every writer (complete channel, release lock, close connection)
then `_cts`/`_postgresDataSource`.

## Client interceptor + ReactiveDomain wiring

- `PartitionInterceptor : Grpc.Core.Interceptors.Interceptor` adds `streamstore-partition: <value>` to every call (the
  proven `ConnectionNameInterceptor` pattern in KurrentDB.Client). Installed via `KurrentDBClientSettings.Interceptors`
  (connection-wide — per-call custom headers aren't exposed, which matches "one connection = one partition").
- **ReactiveDomain**: [ESDBConnectionWrapper](../../tests/API/ReactiveDomain/ESDBConnectionWrapper.cs)
  (and the product connection factory) installs the interceptor when a partition is configured. RD keeps its
  `PrefixedCamelCaseStreamNameBuilder` (server strips/reconstructs), so the only RD-side change is threading the prefix to
  the connection so the interceptor can send it — surface a `Prefix` on the builder / pass it to the connection factory.

## Files

- New: `src/Grpc/Streams.PartitionWriter.cs`; `PartitionInterceptor.cs` + header constant (shared client/server location).
- Rework: `Streams.cs` (writer map, dispatch, dispose), `Streams.Storage.cs` (per-writer provisioning/seed/lock; drop position-dict + `_currentWriteSchema`), `Streams.Partitioning.cs` (header resolve + normalize/denormalize; remove name-router), `Streams.Read.cs` (thread partition through; denormalize outputs), and the write methods listed above (add `writer` param).
- `Program.cs` keeps `STREAMSTORE_PG_SCHEMAS`; RD connection factory + `ESDBConnectionWrapper` add the interceptor.

## Testing

Reuse `PostgresTestSession` / `PostgresTestClient`; add a partition-header client helper (`KurrentDBClientSettings.Interceptors = [new PartitionInterceptor("tenanta")]`). Rewrite `postgres_schema_partitioning.cs` for header routing and replace `partition_prefix_resolver` with `NormalizeForStorage`/`DenormalizeForClient` unit tests.

- **Header routing + clean names**: client with `tenanta` header writes `tenanta.order-{id}` → row lands in `tenanta`, and raw `SELECT id_original FROM tenanta.streams` shows the **stripped** `order-{id}` / `$ce-order`; read-back `StreamId` is the reconstructed `tenanta.order-{id}`.
- **Per-shard `$et`/`$all` reachable**: with the `tenanta` header, reading `$all` and `$et-Type` returns that shard's events (and only those).
- **Gating + auto-create**: a no-header client sees `public` only and cannot read tenant data; a header naming a brand-new partition **auto-provisions** an empty schema (no rejection this phase); an invalid identifier is rejected with `InvalidArgument`.
- **Parallel writers**: concurrent appends to several schemas all succeed with independent position sequences (correctness/independence assertion); within one schema, expected-version/position ordering still holds. Keep the restart-rehydrates-per-schema-counter and writer-lock tests (now per-writer).
- **Backward compat (gate)**: `API.Grpc.Postgres`, `API.ReactiveDomain.Postgres`, `API.Grpc.Sqlite` run with no prefixes / no header → everything `public`, unchanged.

## Verification

1. `dotnet build` the solution.
2. `dotnet test` the rewritten `Application/Postgres` tests (Testcontainers `postgres:16` or `STREAMSTORE_PG_CONNECTION`); full Postgres + SQLite conformance suites stay green.
3. Manual: run the host with `STREAMSTORE_PG_SCHEMAS=tenanta,tenantb`, drive a client whose interceptor sends `streamstore-partition: tenanta`, then in psql confirm `tenanta.streams.id_original` holds clean names and `public` is untouched; a no-header client sees nothing in `tenanta`.
