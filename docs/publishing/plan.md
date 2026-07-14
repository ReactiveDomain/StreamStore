# StreamStore: split into Core/Sqlite/Postgres packages and distribute via GitHub Packages + GHCR

## Context

StreamStore is currently a single unpackaged .NET 10 library (`src/StreamStore.csproj`) containing both the SQLite and Postgres backends, selected at runtime via `StorageOptions` (`src/Grpc/StorageOptions.cs`). The old distribution plan (`MIGRATION-PLAN.md`: source-copy into ReactiveDomain.Backend) is superseded — there are now three consumers:

- **powermodels.backend** and **shoebox** — embed the library in-process with SQLite
- **a third project** — uses Postgres, consuming StreamStore.Host as a standalone container via `KurrentDB.Client`

**Decisions made (with user):** split into three packages (Core + Sqlite + Postgres) so SQLite consumers don't pull Npgsql; distribute as NuGet on the ReactiveDomain GitHub Packages feed; publish the host Docker image to GHCR; supersede MIGRATION-PLAN.md.

## Target shape

| Project | PackageId | Deps |
|---|---|---|
| `src/StreamStore/` (moved from `src/`) | `ReactiveDomain.StreamStore` | Grpc.AspNetCore.Server, Google.Protobuf, Google.Api.CommonProtos, Grpc.Tools (private), KurrentDB.Client, FrameworkReference AspNetCore.App |
| `src/StreamStore.Sqlite/` | `ReactiveDomain.StreamStore.Sqlite` | Core + Microsoft.Data.Sqlite + SQLitePCLRaw.bundle_e_sqlite3 |
| `src/StreamStore.Postgres/` | `ReactiveDomain.StreamStore.Postgres` | Core + Npgsql |

Not packed: `StreamStore.Host` (ships as `ghcr.io/reactivedomain/streamstore`), `src.LocalDataStore` (temporary fork, must not be fossilized), tools, tests.

Note: KurrentDB.Client is a real runtime dep of Core (wire types used throughout `src/Grpc/Streams.*.cs`, `RpcExceptions.cs`) — it stays and surfaces transitively; that's fine since consumers use it as their client anyway.

## The seam (survey result)

29 `StorageBackend` branch sites across 9 files; ~95% of SQL and all gRPC/write-loop/cache logic is shared. The right cut is a **single storage-engine strategy interface**, not duplicated methods. New `IStorageEngine` in Core (`ReactiveDomain.StreamStore.Storage` namespace, **public SPI** — a public `Streams` ctor can't take an internal parameter type):

- Capability flags: `SupportsPartitions`, `SupportsBackup`, `MaintainsWriterPositionCounter` (the pg in-memory position counter vs sqlite `MAX([position])` re-read — the subtlest divergence, guarded by the CI grep job), `ReusesSubscriptionCycleConnection`
- Connections/partitions: `CreateWriteConnection`, `OpenReadConnection` (sqlite registers `regexp()` + `RegexLruCache`), `PreparePartitionConnection` (pg `SET search_path`), `ProvisionPartition` (DDL: sqlite PRAGMAs+tables vs pg schema+tables+`streamstore_append_batch` plpgsql fn), `AcquireWriterLock`/`ReleaseWriterLock` (pg advisory lock)
- Transactions: `BeginWriteTransaction` (Serializable vs default), `BeginReadTransaction` (ReadCommitted vs deferred)
- Dialect fragments: `PositionColumn`, `RegexFilterClause`, `VisibilityFloorExpr`, `SelectGlobalMaxPositionSql`, `InsertStreamReturningIdSql`
- Bulk append: `ExecuteAppendBatch(cmd, AppendBatchPlan, log)` — `AppendBatchPlan` hoisted from private nested class in `Streams` to public-readonly top-level type; shared `BuildAppendBatchPlan` stays in Core
- Error classification: `IsUniqueConstraintViolation` / `IsStreamVersionConstraintViolation` / `IsStreamEventIdConstraintViolation` (pg `ConstraintName` vs `SqliteException` code 19)
- Admin: `Backup(...)` (sqlite `BackupDatabase`; pg throws Unimplemented)

**Stays in Core:** all `Streams` partial classes, protos, `PartitionWriter`/single-writer channel, header LRU cache, all shared SQL bodies, `DbCommandExtensions`, `PartitionInterceptor` (provider-free), `src/Logging`.
**Moves to Sqlite:** `SqliteStorageEngine`, `SqliteCommandExtensions.cs`, `RegexLruCache`, sqlite DDL, sqlite batch executor, backup body.
**Moves to Postgres:** `PostgresStorageEngine` (owns `NpgsqlDataSource`), pg DDL + plpgsql fn, pg batch executor, advisory lock, search_path.

**Registration:** delete `StorageOptions`/`StorageBackend` from Core. Backend packages provide `new SqliteStorageEngine(FileInfo)` / `new PostgresStorageEngine(connectionString)` plus DI sugar `AddStreamStoreSqlite(...)` / `AddStreamStorePostgres(...)`; Core's `Streams` ctor takes `IStorageEngine`. Delete the legacy `Streams(FileInfo, ...)` convenience ctor.

## Execution phases

### Phase 0 — commit this plan into the repo
Copy this plan document to `docs/publishing/plan.md` (new directory) so it lives with the other design docs and can be updated as phases land.

### Phase A — pre-work (small, independent)
1. Add `LICENSE` at repo root (MIT, matching ReactiveDomain org; confirm with user if proprietary preferred).
2. Remove `<EnablePreviewFeatures>true</EnablePreviewFeatures>` from `src/StreamStore.csproj` and `host/StreamStore.Host/StreamStore.Host.csproj` — it emits `[assembly: RequiresPreviewFeatures]` which makes CA2252 error in every consumer. Likely vestigial (nothing in source needs it); verify with a full build+test. If genuinely needed, document consumer opt-in instead.

### Phase B — carve the seam in place (src stays one project; ~5 green commits)
Add `src/Grpc/Storage/IStorageEngine.cs`, `AppendBatchPlan.cs`, `SqliteStorageEngine.cs`, `PostgresStorageEngine.cs`; `Streams` ctor maps `StorageOptions` → engine. Then migrate categories incrementally, running the full sqlite+postgres test matrix after each commit:
1. Dialect strings + error mapping (mostly `src/Grpc/Streams.Storage.cs`)
2. Transactions + position-counter policy (`Streams.Storage.cs`, `Streams.PartitionWriter.cs`, `Streams.Append.cs:235-242`)
3. Connection factories, DDL, advisory lock, search_path, capability flags (`Streams.cs` ctor lines 67–106, 144–153)
4. Append-batch executors + backup + subscription-cycle flag (`Streams.AppendBatch.cs`, `Streams.Administration.cs`, `Streams.Read.cs:662-812`)

### Phase C — the split (one atomic PR; unavoidable because StorageOptions references both engines)
1. Create three csprojs; move `src/**` → `src/StreamStore/**`, engine files → `src/StreamStore.Sqlite/`, `src/StreamStore.Postgres/`. Strip driver PackageReferences from Core; delete `StorageOptions`/`StorageBackend`; add DI extensions. Keep pg append execution in its own file (`PostgresAppendBatch.cs`) for the grep guard.
2. Update `InternalsVisibleTo` in Core: prune stale `GrpcApiTests`/`PostgresTests`; keep `API.Grpc.Sqlite`, `API.Grpc.Postgres`, `Application.Postgres`; add the two backend assemblies if any internals remain shared.
3. Tests: `tests/TestSupport` ProjectReferences **both** backend projects (isolation only matters for NuGet consumers); recreate a test-side `StorageBackend`/`StorageOptions`-shaped selector with `CreateEngine()` in `tests/TestSupport` so shared test sources (`GrpcTestServer`, `InProcessStreamsHarness`, fixtures, per-shell `StorageTarget.cs`) need only `using` swaps. Repoint the 10 shell csprojs' ProjectReference to the new Core path.
4. Update `host/StreamStore.Host/Program.cs` (env switch → `AddStreamStorePostgres`/`AddStreamStoreSqlite`), `tools/PostgresScaleSeed` (→ Postgres package). `tools/Benchmark` and `src.LocalDataStore` are unaffected. Update `StreamStore.slnx`, Dockerfile COPY paths if they name `src/`.
5. CI: update `postgres-no-max-position-grep` paths → `src/StreamStore/Grpc/Streams.Append.cs` + `src/StreamStore.Postgres/PostgresAppendBatch.cs` (whitelist the legitimate startup `COALESCE(MAX(position),0)`).

### Phase D — packaging + release pipeline
1. New root `Directory.Build.props`: Authors/RepositoryUrl/PackageLicenseExpression/PackageReadmeFile, `PublishRepositoryUrl`+`EmbedUntrackedSources` (SourceLink is built into .NET 8+ SDK), `<DebugType>embedded</DebugType>` (GitHub Packages has **no symbol server** — embedded PDBs, not snupkg), `IsPackable=false` default, `ContinuousIntegrationBuild` when `GITHUB_ACTIONS`, MinVer PackageReference (`PrivateAssets=All`) + `MinVerTagPrefix=v`.
   - **Must** chain-import from `tests/Directory.Build.props` (`$([MSBuild]::GetPathOfFileAbove(...))`) or it's shadowed for the tests tree.
2. Per packable csproj: `IsPackable=true`, `PackageId`, `Description`, README packing.
3. **Versioning: MinVer** — single repo-wide version from git tags (`v1.2.3`), zero config files, prerelease versions computed automatically on untagged commits. No tags exist yet; first release tags `v0.1.0`.
4. New `.github/workflows/release.yml`, triggered on `v*` tag push, `permissions: packages: write`:
   - `test` job: re-run the Main-tier sqlite+postgres tests (same postgres:16 service block as ci.yml)
   - `pack-and-push` job: `fetch-depth: 0` (MinVer), `dotnet pack -c Release`, `dotnet nuget push` to `https://nuget.pkg.github.com/ReactiveDomain/index.json` with `GITHUB_TOKEN`, `--skip-duplicate`
   - `docker` job: docker/login-action + metadata-action (semver tags + latest) + build-push-action, context `.` (Dockerfile requires root context), image `ghcr.io/reactivedomain/streamstore`
5. Add `.dockerignore` (tests/, tools/, docs/, **/bin, **/obj).

### Phase E — docs + consumer wiring
1. `README.md`: add "Consume as NuGet packages" (feed URL, nuget.config with env-var `packageSourceCredentials` — PAT with `read:packages` for local dev, `GITHUB_TOKEN` in consumer Actions; packageSourceMapping for `ReactiveDomain.StreamStore*`) and "Run as a container" (GHCR pull + auth) sections. Include the copy-paste in-process embedding snippet mirroring `host/StreamStore.Host/Program.cs`: Kestrel h2c endpoint, `AddGrpc()`, `AddStreamStoreSqlite(new FileInfo(dbPath))`, eager resolve of `Streams` after `Build()`, `MapGrpcService<Streams>()`, then connect in-process via `KurrentDB.Client` at `esdb://127.0.0.1:<port>?tls=false`.
2. `MIGRATION-PLAN.md`: banner marking it SUPERSEDED (2026-07) by the NuGet/GHCR distribution; keep for history.
3. Postgres consumer doc: compose snippet with `image: ghcr.io/reactivedomain/streamstore:<ver>`, `STREAMSTORE_PG_CONNECTION`, client at `esdb://streamstore:8080?tls=false`.

## Key risks
- **Position-tracking policy (worst interleaving):** wrong `MaintainsWriterPositionCounter` polarity gives pg stale positions or reintroduces per-append `MAX(position)` scans — guarded by `tests/Application/Postgres/postgres_writer_lock_and_counter.cs` + the grep guard.
- **`regexp()` registration** must ride every sqlite read connection (incl. `resolveConnection`s in `Streams.Read.cs`).
- **pg plpgsql function DDL and `ExecutePostgresAppendBatch` must move together** (signature ↔ parameter arrays).
- **Assembly rename** (`StreamStore` → `ReactiveDomain.StreamStore`) breaks IVT strings — update in the same commit.
- The dual-backend test matrix (identical shared test sources per shell) is the safety net: run both matrices after every Phase B commit.

## Verification
1. After each Phase B commit and after Phase C: `dotnet test` for all six main shells (Grpc.Sqlite/Postgres, ReactiveDomain.Sqlite/Postgres, Application.Sqlite/Postgres); Postgres via local container or Testcontainers.
2. After Phase D: `dotnet pack -c Release -o ./nupkgs` locally; inspect the three nupkgs — Sqlite package must NOT reference Npgsql, Core must carry the AspNetCore `frameworkReference`, PDBs embedded, README packed. `dotnet nuget push` dry run.
3. End-to-end: tag `v0.1.0`, confirm packages on the org feed + image on GHCR; then wire one consumer (shoebox suggested) against the real feed: restore with a PAT, embed sqlite in-process, append+read a stream via KurrentDB.Client. For the Postgres project: `docker run ghcr.io/reactivedomain/streamstore` against a pg instance, connect with `esdb://...?tls=false`, append+read.
4. CI on the split PR must stay fully green including the updated grep-guard job and informational KurrentDB compat jobs.

## Size estimate
~45 files touched, ~1,000 LOC relocated, ~150 LOC new (SPI + DI extensions + props + workflow).
