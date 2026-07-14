# Plan: Use StreamStore Postgres partitions as the PowerModels per-business store

> **Related plan:** Depends on the StreamStore server-side feature in
> [streamstore-header-scoped-partitioning.md](streamstore-header-scoped-partitioning.md)
> (header-scoped Postgres schema partitioning + per-schema parallel writers). That plan delivers
> the `streamstore-partition` header routing this migration relies on.
>
> **Note on paths:** StreamStore links below are relative to this repo. PowerModels links point to
> the sibling `event-systems/PowerModels` repo and are informational (they do not resolve on GitHub).

## Context

Today PowerModelsAccounting creates a **physical on-disk store per business**. Every business
connection runs through [`LocalConnection`](../../../../event-systems/PowerModels/src/ModelServer/SpreadsheetAdapter/LocalConnection.cs),
whose `Connection` getter builds `DataStore.OnDisk(_file, dataStoreDirectory, _file)` and wraps it
in a `ConfiguredConnection` with an **un-prefixed** `PrefixedCamelCaseStreamNameBuilder()` — physical
isolation per business file.

StreamStore now supports **header-scoped Postgres schema partitioning**: a gRPC connection carrying
the `streamstore-partition` header routes all reads/writes to a dedicated Postgres schema. The schema
is the unit of isolation (its own `streams`/`messages` tables, position counter, projections). Inside
a partition, names are stored prefix-free; the client prefixes wire names with `<schema>.` and the
server strips/re-adds the prefix. New schemas auto-create on first use (`EnsurePartition`), so no
provisioning step is needed. See [`Streams.Partitioning.cs`](../../src/Grpc/Streams.Partitioning.cs)
and the round-trip test [`postgres_partition_round_trip.cs`](../../tests/API/ReactiveDomain.Postgres/postgres_partition_round_trip.cs).

**Goal:** replace the per-business on-disk file with a per-business Postgres **partition**, with the
lowest possible blast radius.

### Decisions (confirmed)
- **Rollout:** config-flag opt-in. File/disk mode stays the default and fallback.
- **Partition key:** derived from the business **DisplayName** (same identity model as today's filename).
- **Existing data:** **new businesses only** — no migration tooling. Pre-existing on-disk businesses
  are not visible in Postgres mode (documented limitation).
- **Scope:** route **all** `LocalConnection` usage through the backend (achieved automatically, because
  the switch lives inside `LocalConnection` and every call site goes through `LocalConnection.Connection`).

## Approach (lowest impact)

Put the entire switch **inside `LocalConnection`**, gated by an ambient config flag. All ~12 call sites
keep calling `new LocalConnection(displayName, directory, logger)` unchanged. When the flag is `Postgres`,
the `Connection` getter builds a partition-bound gRPC connection instead of an on-disk `DataStore`.

Two things must agree for partition routing (per the round-trip test):
1. the gRPC connection carries `partition: <schema>` (sets the `streamstore-partition` header), **and**
2. the `ConfiguredConnection` uses `new PrefixedCamelCaseStreamNameBuilder(<schema>)` so wire names are
   prefixed with `<schema>.`.

The same derived `<schema>` string feeds both.

## Changes — PowerModels (`SpreadsheetAdapter` project, in PowerModelsAccounting.slnx)

1. **New `PartitionInterceptor.cs`** — port verbatim from
   [`StreamStore/src/Grpc/PartitionInterceptor.cs`](../../src/Grpc/PartitionInterceptor.cs)
   (the `Interceptor` that stamps every call with the `streamstore-partition` header, plus the
   `PartitionHeaders.Partition = "streamstore-partition"` constant).

2. **Modify `KurrentDBConnectionWrapper.cs`** — add an optional `string? partition = null` constructor
   parameter. When non-null, install `settings.Interceptors = [new PartitionInterceptor(partition)]`
   before constructing the `KurrentDBClient` (mirrors the StreamStore-side `ESDBConnectionWrapper`
   pattern). No other call sites change because the parameter is optional.

3. **New `LocalStoreOptions.cs`** — ambient config + partition-name derivation:
   - `enum StorageProvider { Disk, Postgres }`
   - `LocalStoreOptions { StorageProvider Provider; string? StreamStoreUri; string? BearerToken; }`
   - a `static LocalStoreOptions Current` set once at startup (LocalConnection is `new`ed without DI,
     so a static ambient is the minimal bridge).
   - `static string ToPartition(string displayName, string? storeType)` — normalize to a valid
     Postgres schema: lowercase, replace any char outside `[a-z0-9_]` with `_`, ensure a leading
     letter (prefix `b` if needed), prepend `storeType` discriminator (e.g. `sandbox_`) when present,
     truncate to 63 chars. Must satisfy StreamStore's `^[a-z][a-z0-9_]*$` (and not `public`/`pg_*`).
     Model the shape on the existing [`RemoteConnection.ToPrefix`](../../../../event-systems/PowerModels/src/ModelServer/SpreadsheetAdapter/RemoteConnection.cs#L95)
     but tighten to the schema rule.

4. **Modify `LocalConnection.cs`**:
   - Add optional `string? storeType = null` ctor param (sandbox discriminator). Today sandbox-ness is
     encoded by the *directory* (`Sandboxes` subdir); partitions have no directory, so the discriminator
     must fold into the schema name. Optional → only sandbox call sites change.
   - In the `Connection` getter, branch on `LocalStoreOptions.Current.Provider`:
     - **Disk (default):** existing `DataStore.OnDisk(...)` + `PrefixedCamelCaseStreamNameBuilder()` path, unchanged.
     - **Postgres:** `var partition = LocalStoreOptions.ToPartition(displayName, storeType);`
       `var conn = new KurrentDBConnectionWrapper(_file, new Uri(opts.StreamStoreUri), opts.BearerToken, logger, partition);`
       `conn.Connect();`
       `_configuredConnection = new ConfiguredConnection(conn, new PrefixedCamelCaseStreamNameBuilder(partition), new JsonMessageSerializer());`
   - Keep `File`/`ToFileName` as-is (still used by disk mode and the clone path).

5. **Pass `storeType` at the sandbox call sites** — the sandbox branches in
   [`ClientWorkspaceContext.cs`](../../../../event-systems/PowerModels/src/ModelServer/SpreadsheetAdapter/Services/ClientWorkspaceContext.cs#L135)
   (lines ~135, 211, 292, 367) and
   [`ClientWorkspaceContextService.cs`](../../../../event-systems/PowerModels/src/ModelServer/SpreadsheetAdapter/Services/ClientWorkspaceContextService.cs)
   pass `storeType: "sandbox"` (non-sandbox sites stay on the default `null`). This mirrors how
   `RemoteConnection` already distinguishes sandboxes.

## Changes — startup / config (PowerModels.App)

6. **Read config and set the ambient** in
   [`HostConfiguration.cs`](../../../../event-systems/PowerModels/src/CustomUI/PowerModels.App/Services/HostConfiguration.cs) /
   `App.xaml.cs`: bind a new `PowerModels:Storage` appsettings section to `LocalStoreOptions` and assign
   `LocalStoreOptions.Current`. Default `Provider = Disk` so behavior is unchanged unless explicitly opted in.

   ```json
   "PowerModels": {
     "Storage": {
       "Provider": "Postgres",
       "StreamStoreUri": "esdb://localhost:2113/?tlsVerifyCert=false",
       "BearerToken": null
     }
   }
   ```

## Deployment prerequisite (StreamStore.Host)

The StreamStore gRPC host must run with the Postgres backend, e.g.
`StorageOptions.ForPostgres(connectionString)` in
[`StreamStore.Host/Program.cs`](../../host/StreamStore.Host/Program.cs)
(already modified on this branch). No `schemaPrefixes` needed — partitions auto-create on first write.

## Known limitations (call out in PR)

- **Existing on-disk businesses are invisible in Postgres mode** (no migration, by decision). Enabling
  the flag targets fresh/Postgres-created businesses. `GetAccountingSystemId` will throw on a
  previously-on-disk business opened against an empty partition — acceptable per "new businesses only".
- **Clone-by-file is disk-only.** `NewLocalBusinessWithModelsRequested` with `CopyEntireBusiness`
  does `local.File.CopyTo(...)` ([ClientWorkspaceContext.cs:370-376](../../../../event-systems/PowerModels/src/ModelServer/SpreadsheetAdapter/Services/ClientWorkspaceContext.cs#L370)).
  Guard this path behind `Provider == Disk`; in Postgres mode either skip the copy or replay the
  template partition's events (follow-up — not required for the core switch).

## Verification

1. **Unit (`SpreadsheetAdapter.Tests`):**
   - `ToPartition` produces schema-valid identifiers for representative names, sandboxes, leading-digit
     and punctuation cases (assert each matches `^[a-z][a-z0-9_]*$`, length ≤ 63, ≠ `public`, no `pg_`).
   - In `Provider = Postgres`, `LocalConnection.Connection` yields a `ConfiguredConnection` whose
     stream namer prefixes with the derived partition (parallels the round-trip test's
     `PrefixedCamelCaseStreamNameBuilder(Prefix)`).
   - Regression: `Provider = Disk` leaves existing on-disk tests green.

2. **Integration (end-to-end):**
   - Start `StreamStore.Host` against Postgres (StreamStore repo compose). Set
     `PowerModels:Storage:Provider = Postgres` + `StreamStoreUri`.
   - Create two new businesses with distinct names; exercise a model write on each.
   - Query Postgres: each business's events land in **its own schema** (`<schema>.streams` /
     `<schema>.messages`), names stored prefix-free, and `public` stays empty — mirroring
     [`postgres_schema_partitioning.cs`](../../tests/Application/Postgres/postgres_schema_partitioning.cs).
   - Reopen each business; confirm aggregates reload (round-trips through the same partition).
   - Confirm a business written to partition A is invisible when opened as partition B.
