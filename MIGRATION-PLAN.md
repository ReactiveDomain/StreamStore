# Migration plan — database component as an in-repo library in ReactiveDomain.Backend

> **SUPERSEDED (2026-07)** — This plan is replaced by the NuGet package / GHCR distribution model.
> See [`docs/publishing/plan.md`](docs/publishing/plan.md) for the current approach.
> Kept here for historical context only.

_Date: 2026-06-16. This is the authoritative plan (it supersedes the earlier, master-based back-port notes)._

## Why

`StreamStore` was extracted from `ReactiveDomain.Backend/app/components/database` and has since gained the fixes
and features the original lacks: the subscription live-delivery fix, link resolution + `Streams.Metadata.cs`,
and three correctness fixes (backup execution, `$et-`/`$ce-` index-link id generation, event-size error value)
— all guarded by tests (see `EVALUATION.md`). This migration carries that work back into ReactiveDomain.Backend.

Chosen shape (per decisions below): **copy the StreamStore source into ReactiveDomain.Backend and consume it as an
in-repo class library** (project reference), rather than a NuGet package or a cross-repo reference. The
duplication between the two repos is accepted; there is no link to StreamStore or the Kurrent repos after
cutover.

## Decisions (fixed inputs)

1. **`Streams` is made `public`** (done in StreamStore — `src/Grpc/Streams.cs`). Required because the hosts
   will reference the component as a separate assembly, not compile it as source.
2. **Copy the StreamStore source into ReactiveDomain.Backend and accept the duplication.** No cross-repo
   reference; the two copies will drift independently from here on.
3. **After cutover, the StreamStore, Kurrent (KurrentDB), and Kurrent client repos are NOT available to
   ReactiveDomain / ReactiveDomain.Backend.** Therefore ReactiveDomain may depend only on (a) code copied into its own
   tree and (b) restorable **NuGet packages** — never a `ProjectReference` or source path into those repos.
4. This document is the plan.
5. **Branch: use a new branch** (see "Branch" section).

## Baseline: `et-phone-home`, not `master`

This migration targets the **`et-phone-home`** branch — the lineage StreamStore was extracted from (confirmed:
its database component is much closer to StreamStore than `master`'s). Re-verified against `et-phone-home`,
which **shrinks the work** vs the earlier master-based read:

- **The `Streams` ctor already takes `ISystemClock`** — `Streams(FileInfo, ISystemClock, ILogger<Streams>,
  int maxAppendSize = 16*1024*1024, int maxEventSize = 1024*1024)`. Both hosts **already pass
  `new SystemClock()`** (`router/app/Program.cs:46`, `worker/app/Program.cs:50`). So **no host ctor
  call-site edits are needed.** The *only* ctor delta is the default `maxAppendSize`: et-phone-home 16 MB vs
  StreamStore 4 MB.
- **`DeterministicGuidGenerator.cs` already exists and is byte-identical** to StreamStore's — copy is a no-op.
- **Protos are identical**; **`Streams.Metadata.cs` is the only genuinely new file**; logging differs only in
  `SerilogLikeFormatter.cs` (6 lines).
- Source still diverges meaningfully where the real work lives: `Streams.Read.cs` ~557 changed lines (carries
  the subscription live-delivery fix + link resolution — **absent** on et-phone-home), `Streams.Append.cs`
  ~298, `Streams.Delete.cs` ~102, `Streams.cs` ~53, `Constants.cs` ~28. `RpcExceptions.cs`/`Unit.cs` identical.
- Test delta is small: `test/` already has ~44 files; StreamStore has ~51 (the +7 include the read/subscribe/
  metadata/link additions and the 3 new fix-guarding tests).

## Current state of the target (verified, structure unchanged on et-phone-home)

- The component lives at `app/components/database/` and is compiled **as shared source**: `Directory.Build.props`
  globs `<Compile Include="../../src/**/*.cs">` into every project, and `OutputType=exe` is set there too.
- Three host/test projects each **also compile the protos** (`<Protobuf>` items in `router/app/app.csproj`,
  `worker/app/app.csproj`, `test/tests.csproj`), so the service + generated gRPC types are built 3×.
- Hosts: `router/app/app.csproj`, `worker/app/app.csproj`. Tests: `test/tests.csproj` and
  `worker/test/LocalDataStore.Tests/LocalDataStore.Tests.csproj`. Solution: `reactivedomain.backend.slnx`.
- External deps already come from NuGet (`KurrentDB.Client` 1.2.0, `Microsoft.Data.Sqlite`, `Grpc.*`,
  `Google.Protobuf`, `SQLitePCLRaw`, etc.) — **no** source dependency on the Kurrent repos today. The Kurrent
  repos were only reference material; nothing builds against them. Constraint #3 is therefore satisfiable.
- The only component type the hosts reference that isn't already `public` is `Streams` itself — `internal` on
  et-phone-home; the copied StreamStore version is `public` (decision #1), so this resolves on copy.

## Target shape

A single class-library project owns the component; hosts and tests reference it.

```
app/components/database/
  src/
    Database.csproj          <-- NEW: OutputType=Library, compiles Grpc/**, Logging/**, protos/**
    Grpc/ ... Logging/ ... protos/   (copied from StreamStore, verbatim)
  router/app/app.csproj      <-- ProjectReference src/Database.csproj; drop <Protobuf> + src glob
  worker/app/app.csproj      <-- ProjectReference src/Database.csproj; drop <Protobuf> + src glob
  test/tests.csproj          <-- ProjectReference src/Database.csproj; drop <Protobuf> + src glob
  worker/test/LocalDataStore.Tests/...  <-- rewire if it consumed src/protos
  Directory.Build.props       <-- drop the src glob + OutputType=exe; keep only truly-common props
```

---

## Plan

### Phase 0 — Branch & baseline
- From `et-phone-home`: `git switch -c database-as-project` (branch **off et-phone-home** — see Branch section).
- Build + run the existing database tests on the untouched branch to capture a green baseline
  (`dotnet test app/components/database/test/tests.csproj` and the worker tests). Record pass counts.

### Phase 1 — Copy the source in (decision #2)
- Copy from StreamStore into `app/components/database/src/`, overwriting/adding:
  - `Grpc/`: `Streams.cs`, `Streams.Append.cs`, `Streams.Read.cs`, `Streams.Delete.cs`,
    `Streams.Administration.cs`, `Streams.Metadata.cs` (**new**), `DeterministicGuidGenerator.cs` (**new**),
    `Constants.cs`, `SqliteCommandExtensions.cs`, `RpcExceptions.cs`, `Unit.cs`.
  - `Logging/`: `SerilogLikeFormatter.cs` (the rest are identical — copying all is harmless).
  - `protos/`: identical already; copy to be safe (`api/*.proto`, `storage/Storage.proto`).
- Confirm `Streams` is `public` in the copied `Streams.cs` (it is, from decision #1).
- Reverse-diff gate: before overwriting, `diff -ru` the existing `src` against StreamStore and read every
  ReactiveDomain-only hunk. Expectation: none in `src` (all ReactiveDomain-specific code is under `router/`/`worker/`).
  Fold in anything that turns up.

### Phase 2 — Create the library project
- Add `app/components/database/src/Database.csproj`:
  - `<OutputType>Library</OutputType>` (overrides the inherited exe), `TargetFramework net10.0`,
    `RootNamespace ReactiveDomain.StreamStore`, `Nullable enable`, `ImplicitUsings enable`,
    `EnablePreviewFeatures true` (the `extension` syntax in `SqliteCommandExtensions` needs it).
  - Move the **component** package refs here: `Google.Protobuf`, `Google.Api.CommonProtos`,
    `Grpc.AspNetCore.Server`, `Grpc.Tools`, `KurrentDB.Client`, `Microsoft.Data.Sqlite`,
    `SQLitePCLRaw.bundle_e_sqlite3`. Add `FrameworkReference Microsoft.AspNetCore.App` (the service uses
    ASP.NET hosting/gRPC types and `ISystemClock`).
  - Add the `<Protobuf Include="protos/api/*.proto" GrpcServices="Server" ProtoRoot="protos/api"
    AdditionalImportDirs="$(PkgGoogle_Api_CommonProtos)/content/protos;protos/api/" />` item (moved out of
    the hosts).
  - Add `<InternalsVisibleTo Include="tests" />` (and `LocalDataStore.Tests` if it needs internals) as a
    safety net for any internal helper a test touches; the public `Streams` covers the main surface.
  - **Decide TreatWarningsAsErrors for this project.** ReactiveDomain uses `true` repo-wide; StreamStore's source
    built under `false`. Either (a) set `<TreatWarningsAsErrors>false</TreatWarningsAsErrors>` *in
    Database.csproj only* to ring-fence the copied code, or (b) keep `true` and clean the warnings first.
    Recommend (a) initially to unblock, with a follow-up to clean and flip to `true`.

### Phase 3 — Rewire Directory.Build.props
- Remove the `<Compile Include="../../src/**/*.cs">` glob (it must no longer pull source into hosts/tests).
- Remove `OutputType=exe` from the props; set `OutputType=Exe` explicitly in the two host `app.csproj`s
  (test projects default fine). The new library sets `Library`.
- Leave shared props (TFM, Nullable, ImplicitUsings, preview, etc.) and host-only package refs
  (`Microsoft.AspNetCore.Authentication.JwtBearer`, `OpenTelemetry.Api`, `Polly`) at the props level, or move
  them down to the hosts — either works; minimal change is to leave them.

### Phase 4 — Point hosts/tests at the library
- In `router/app/app.csproj`, `worker/app/app.csproj`, `test/tests.csproj`:
  - Add `<ProjectReference Include="..\..\src\Database.csproj" />` (adjust relative depth per project).
  - **Remove the `<Protobuf>` items** (protos now compile only in Database.csproj — otherwise duplicate
    generated types).
  - Remove any now-redundant component package refs that the ProjectReference provides transitively.
- **Preserve the 16 MB append limit — no host ctor edits needed.** On et-phone-home both hosts already pass
  `new SystemClock()` and rely on the ctor's default `maxAppendSize`. The cleanest fix is to **edit the copied
  `Streams.cs` ctor default back to `16 * 1024 * 1024`** (StreamStore ships 4 MB). That keeps both call sites
  untouched and avoids the silent 16→4 MB regression. (Alternative: pass `maxAppendSize: 16*1024*1024` at both
  call sites — but editing the default is less churn and matches et-phone-home's prior behavior.)
- `worker/test/LocalDataStore.Tests`: if it referenced the worker app or src directly, repoint it at the
  worker app project and/or `Database.csproj` so it still resolves the types.

### Phase 5 — Bring the tests over
- Copy StreamStore's expanded `tests/*.cs` into `app/components/database/test/`, overwriting older equivalents
  and adding the new ones (read/subscribe/metadata/link suites + `take_backup.cs`, `index_link_event_ids.cs`,
  `append_to_stream_event_size_limit.cs`).
- Port the fixture additions into the ReactiveDomain test fixture: the `MaxEventSize` override threaded into the
  host builder, the `Streams` accessor (now a `public`-typed property since `Streams` is public), and the
  `RestartableServer.Services` accessor. Update the test host builder to pass `new SystemClock()` and
  `maxEventSize: MaxEventSize`.
- The test project references `Database.csproj` (and gets `Microsoft.Data.Sqlite` transitively for the backup
  test).

### Phase 6 — Solution + build + verify
- Add `Database.csproj` to `reactivedomain.backend.slnx`.
- `dotnet build reactivedomain.backend.slnx`. Then `dotnet test` the database test project and the worker tests.
  Target: the full ported suite green (StreamStore baseline: 211) plus the existing worker tests.
- Smoke-test: boot the worker and router locally; confirm the gRPC service maps (`MapGrpcService<Streams>()`)
  and a basic append/read round-trips.

### Phase 7 — Constraint #3 audit (no forbidden repo deps)
- Grep the whole component for any `ProjectReference`/path that escapes `ReactiveDomain.Backend` or points at
  StreamStore/Kurrent source: there must be none. All external types must resolve from NuGet.
- Confirm `KurrentDB.Client` (and the rest) restore from ReactiveDomain' configured feed(s) with the Kurrent
  repos absent. `dotnet restore --force` from a clean `obj/` to prove no source-repo leakage.

### Phase 8 — Land
- One PR. Suggested commit slicing for review:
  1. Add `Database.csproj` + copy source (no host changes yet).
  2. Rewire Directory.Build.props + host/test csproj references + ctor call sites.
  3. Bring over tests + fixture.
- PR description: notes the duplication is intentional (decision #2), the 16 MB limit is preserved, and the
  component is now a referenced library.

---

## Branch (item 5)

**Use (c) a new branch, taken off `et-phone-home`** (not `master`). Now that we know `et-phone-home` is the
lineage StreamStore was extracted from, it — not `master` — is the correct base: its database component
already carries the matching ctor and `DeterministicGuidGenerator`, so diffs are clean and the work is the
intended continuation of that line.

- **Not (a) `master`:** it's an older baseline (bigger, noisier diffs) and you'd never do a multi-project
  restructuring directly on a protected branch anyway.
- **Not (b) `et-phone-home` directly:** keep that branch reviewable — do the structural change on a child
  branch and PR it back into `et-phone-home`.
- **Recommended:** `git switch -c database-as-project` **from `et-phone-home`**, PR **into `et-phone-home`**.
  (If `et-phone-home` later merges to `master`, this rides along with it.)

---

## Execution outcome (2026-06-16)

Executed on branch `database-as-project` (off `et-phone-home`). **Result: 211 passed / 0 failed / 0 skipped** —
matches the StreamStore baseline (the component went from ~99 failing on et-phone-home to fully green).

Done: copied `src/Grpc` + `src/Logging` (16 MB ctor default preserved), added `src/Database.csproj`
(Library, `FrameworkReference Microsoft.AspNetCore.App`, the proto item, the global `<Using>`s the Web SDK
used to supply), dropped the `Compile` glob from `Directory.Build.props`, pointed router/worker/test at the
library via `ProjectReference` (removed their `<Protobuf>` items), copied the full StreamStore test suite, and
added `Database.csproj` to `reactivedomain.backend.slnx`. Hosts (router + worker) build clean; component restores
without the Kurrent repos; no `ProjectReference` escapes the repo.

Two enabler changes surfaced during the build (beyond the plan):
- **`LoggingBuilderExtensions` made `public`** (PM + StreamStore) — the hosts call `ConfigureLogging`, which is
  no longer visible across the new assembly boundary while `internal`.
- **`Database.csproj` and `test/tests.csproj` ring-fenced to `TreatWarningsAsErrors=false`** — the copied code
  builds warnings-clean only under non-strict; the test project tripped `xUnit1031` (blocking calls in the
  diagnostic probes) under the repo-wide `true`. Tracked as cleanup debt (rework probes to async, then flip).

Not done / explicitly out of scope:
- **Host runtime smoke test** — both hosts compile and `MapGrpcService<Streams>()` resolves, but a live boot
  needs the deployment environment (router → Consul, worker → Azure blob cold storage, config/data dir), so it
  wasn't run here. Validate in a deployable environment.
- **`LocalDataStore.Tests`** (worker-domain test) was **already broken on et-phone-home** — its
  `ProjectReference` to `worker.csproj` is dangling (that file isn't tracked in git) and it has a duplicate
  `coverlet.collector` ref. Untouched by this migration; flagged for a separate fix.
- **Nothing committed** — changes left in the working tree for review.

### Production data migration (carry-over from the schema diff)

StreamStore adds a `deleted` column to the `streams` table (and writes `$et-`/`$ce-` link events). `CREATE
TABLE IF NOT EXISTS` does **not** alter an existing table, so any pre-existing `tenant-*.db` files need an
`ALTER TABLE streams ADD COLUMN deleted integer NOT NULL DEFAULT 0` (and a strategy for back-filling index-link
events if `$all`/link reads are relied on) before this code runs against them. Tests use fresh DBs and are
unaffected. **Decide the prod-data path before deploy.**

## Risk register

- **Duplicate generated proto types** if a host keeps its `<Protobuf>` items after referencing the library →
  remove them (Phase 4). Symptom: CS0101/“type defined in multiple” at build.
- **Append-size default regression** 16 MB → 4 MB (StreamStore default) → mitigated by editing the copied
  ctor default back to 16 MB (Phase 4); no host edits otherwise needed on et-phone-home.
- **Warnings-as-errors mismatch** (ReactiveDomain `true` vs copied code built under `false`) → ring-fence
  Database.csproj to `false` initially, clean later (Phase 2).
- **Internal access in tests** → `Streams` is public; add `InternalsVisibleTo` for any internal helper a test
  still touches (Phase 2).
- **Hidden ReactiveDomain-only logic in `src`** → reverse-diff gate (Phase 1).
- **`OutputType` inheritance** — the props-level `exe` must not apply to the library → override in
  Database.csproj and set host exe explicitly (Phases 2–3).
- **NuGet feed availability** for `KurrentDB.Client` et al. once the Kurrent repos are gone → Phase 7 restore
  audit proves packages resolve without any source repo.
```
