# PostgreSQL Schema-per-Prefix Design Evaluation

_Date: 2026-06-18. Builds on [postgres-implementation-plan.md](postgres-implementation-plan.md) and [postgres-implementation-research.md](postgres-implementation-research.md)._

## Question

ReactiveDomain supports **virtual partitions** via stream name prefixes. Stream naming convention:

```
[prefix].[aggregate]-[id]
```

Example: `acme.Order-a1b2c3` where virtual partition prefix might be `acme` or `acme.Order` depending on RD configuration.

**Can StreamStore extend the Postgres storage architecture to map prefixes → Postgres schemas**, assuming an interface extension that declares schemas and provisions required tables?

**Follow-on questions:**
1. Would this allow **a writer per schema** without undoing the single-writer + counter + advisory-lock approach?
2. What would this support for **data isolation, security, and encryption**?

## Fixed decisions

| Decision | Value |
|---|---|
| **Cross-schema `$all`** | **No** — `$all` is scoped to a single schema/partition only. No shared global log across schemas. No global index table. |
| **Max schemas per database** | **500** — hard cap on registered partitions per DB instance. |
| **Prefix → schema rule (v1)** | **First dot segment** — `acme.Order-id` → schema `acme`. No configured map in v1. |
| **No-prefix streams** | Route to **`default`** schema. **Fail** if `default` schema is not provisioned (missing schema/tables). |
| **DB roles per schema** | **v2** — v1 uses single privileged connection; schema-qualified SQL + app router only. |
| **Active partition connections** | **Max 32** partitions with open connections (lazy open). **LRU eviction drops the whole partition** — writer + **read pool** closed together. |
| **Schema provisioning** | **Register-first only** — explicit registration + DDL before any I/O; no auto-provision on first append. |
| **Readers per partition** | **Multiple** — per-partition read connection pool (concurrent reads/subscriptions within schema). |

These decisions simplify the design: per-schema `position`, per-schema subscriptions, no federation layer.

### Prefix routing (v1)

```
Stream name                    → Schema
─────────────────────────────────────────
acme.Order-uuid                → acme     (first dot segment)
contoso.Invoice-uuid           → contoso
$et-SomeEventType              → default  (no dot — system/index stream)
$$mystream                      → default  (no dot before aggregate pattern)
```

**Extraction algorithm:**

1. If `id_original` contains `.`, schema = sanitize(segment before first `.`).
2. Else schema = **`default`** (fixed schema name).
3. If target schema is not **registered and provisioned**, **fail** (no lazy `CREATE SCHEMA` on append).

**Sanitize:** map to valid Postgres identifier (`[a-z_][a-z0-9_]*`, max 63 chars); hash or reject invalid prefixes at registration time.

### Default schema (fixed)

| Aspect | Value |
|---|---|
| **Name** | `default` (Postgres schema `"default"` — quote identifier if keyword) |
| **Provisioning** | Required at startup if any no-dot streams are used |
| **Missing** | Fail fast on append/read/subscribe for no-dot streams |
| **Cap** | Counts toward **500** registered schemas if explicitly registered |

### Partition connection cache (fixed: max 32, LRU evicts all)

A **partition** is the unit of connection caching — not writer-only.

| Component per active partition | Contents |
|---|---|
| Write path | One dedicated connection, `pg_advisory_lock`, `_nextPosition`, write channel consumer |
| Read path | **Read connection pool** (multiple pooled connections, schema-qualified) |
| LRU | Touch order updated on any read or write to partition |

**Register-first (fixed):** partitions are registered via interface/admin **before** use. Registration creates schema + tables. Append/read/subscribe to an unknown or unregistered prefix → **fail** with clear error.

| Event | Behavior |
|---|---|
| Registration | `CREATE SCHEMA` + `streams`/`messages` DDL; counts toward 500 cap |
| First I/O to registered schema | Open partition: writer + read pool, lock, rehydrate counter |
| Concurrent reads in partition | Multiple connections from per-partition read pool |
| **> 32 active partitions** | Evict LRU partition entirely |
| On evict | Unlock writer, **dispose read pool**, close all connections |
| Re-access | Cold open partition |

**Subscription impact:** eviction disposes the partition read pool — all subscription read connections for that schema are dropped. On next catch-up wake, **re-open partition** (new read pool; may evict another LRU entry).

**Integrity on eviction:** writer counter rehydrates from `MAX(position)` on reopen. No duplicate positions if eviction protocol closes write conn before another instance acquires lock.

---

## Current architecture (baseline)

| Concept | Today (SQLite / planned Postgres) |
|---|---|
| Stream identity | `streams.id_original` = full name; `streams.id` = SHA1 hash |
| Category (`$ce-`) | Segment before **last** `-` ([`Streams.Read.cs`](../src/Grpc/Streams.Read.cs)) — e.g. `acme.Order-a1b2` → `acme.Order` |
| Prefix filters | `s.id_original LIKE 'prefix%'` on shared tables |
| Global log | `messages.position` monotonic **across entire store** |
| `$all` | Ordered by global `position` across all streams |
| Writer model | One write channel, one connection, one advisory lock, one `_nextPosition` |

**After multi-schema extension:**

| Concept | Multi-schema Postgres |
|---|---|
| Global log | `messages.position` monotonic **within each schema only** |
| `$all` | **Per-schema only** — ordered by that schema's `position`; **no cross-schema `$all`** |
| Cross-schema read | **Rejected** — append/read/subscribe must target one partition |
| Writer model | One channel + counter + lock **per schema** (max **500** per DB) |
| Schema cap | **500** registered partitions per database; reject registration above cap |

---

## Proposal: prefix → Postgres schema

### Mapping model

Each registered virtual partition prefix maps to a **Postgres schema** containing the same table pair:

```
{schema}.streams
{schema}.messages
```

Example:

| RD prefix | Postgres schema | Example stream |
|---|---|---|
| `acme` | `acme` (sanitized) | `acme.Order-uuid` |
| `contoso` | `contoso` | `contoso.Invoice-uuid` |

**Prefix extraction (v1 — fixed):** **Rule A — first dot segment** only. `acme.Order-id` → schema `acme`. Rules B/C deferred.

| Rule | Schema key | v1 status |
|---|---|---|
| **A — first dot segment** | `acme` from `acme.Order-id` | **v1 default** |
| **B — category (before last `-`)** | `acme.Order` | Deferred |
| **C — configured map** | Interface declares `prefix → schema` | Deferred |

No-dot stream names → **default schema** (must exist or fail).

### Schema naming

- Sanitize prefix to valid Postgres identifier (`[a-z_][a-z0-9_]*`, max 63 chars).
- Quote or hash if prefix contains invalid characters.
- System/index streams (`$et-`, `$ce-`, `$$`) live **inside the same schema** as the user streams they index (per-partition projections).

### Interface extension (illustrative)

Assumes Phase 3 or parallel `IStreamStoreConnection` v2 extension:

```csharp
// Illustrative — not implemented
interface IStreamStoreConnectionV2 : IStreamStoreConnection {
    IReadOnlyList<StreamPartition> Partitions { get; }
    Task EnsurePartitionAsync(string prefix, CancellationToken ct = default);
}

record StreamPartition(string Prefix, string SchemaName, bool IsProvisioned);
```

Host startup / admin (register-first):

1. Register partitions explicitly (prefix list + **`default`** required if no-dot streams used).
2. For each registration: `CREATE SCHEMA` + `streams`/`messages` DDL (max **500**).
3. **No** schema creation on first append — unregistered prefix → fail at router.
4. Partition connections (writer + read pool) open **lazily** on first I/O; LRU max **32** active.

```csharp
// Illustrative — v1 multi-schema config (fixed values)
record MultiSchemaOptions {
    string DefaultSchema { get; init; } = "default";
    int MaxRegisteredSchemas { get; init; } = 500;
    int MaxActivePartitions { get; init; } = 32;
    int ReadPoolSizePerPartition { get; init; } = 8;  // multiple readers per active partition
}
```

### DDL per schema

Same as [postgres-implementation-plan.md](postgres-implementation-plan.md) but schema-qualified:

```sql
CREATE SCHEMA IF NOT EXISTS acme;
CREATE SCHEMA IF NOT EXISTS "default";

CREATE TABLE acme.streams ( ... );
CREATE TABLE "default".streams ( ... );
```

---

## Architectural diagram

```mermaid
flowchart TB
  subgraph rd [ReactiveDomain]
    App[Application]
    Prefixes["Virtual partitions: acme, contoso, ..."]
  end

  subgraph streamstore [StreamStore gRPC]
    Router["Router: first-dot → schema; no-dot → default"]
    Cache["Partition LRU cache max 32"]
    P1["Partition acme writer + readers"]
    P2["Partition contoso writer + readers"]
    Router --> Cache
    Cache --> P1
    Cache --> P2
  end

  subgraph pg [PostgreSQL]
    S1[acme.streams / acme.messages]
    S2[contoso.streams / contoso.messages]
    D[default.streams / default.messages]
  end

  App --> Router
  Prefixes --> Router
  P1 --> S1
  P2 --> S2
  Cache -.->|no-dot| D
```

Eviction closes **all** connections for a partition (writer lock released + readers dropped). Re-open on next access to that schema.

---

## Follow-on 1: Writer per schema — does it undo our approach?

### Short answer

**No.** It **extends** single-writer from **one writer per database** to **one writer per schema**. Within each schema, the same invariants hold:

| Invariant | Per schema |
|---|---|
| Capacity-1 write channel | Yes — one channel per schema (or global router dispatching to per-schema serialized path) |
| In-process `_nextPosition` | Yes — per schema, rehydrated from `{schema}.messages MAX(position)` |
| Session `pg_try_advisory_lock` | Yes — **different lock key per schema** |
| `READ COMMITTED` + UNIQUE constraints | Yes — unchanged |
| Advance counter only on commit | Yes — unchanged |

### Advisory lock keys

Use distinct keys per schema, e.g.:

```sql
SELECT pg_try_advisory_lock(hashtextextended('StreamStore.Writer.' || :schema_name, 0));
```

- Instance A can hold lock for `acme` while instance B holds lock for `contoso`.
- Two instances claiming the **same** schema still fail try-lock — correct.

### Parallelism gained

| Dimension | Single-schema plan | Multi-schema extension |
|---|---|---|
| Writes to same schema | Serialized | Serialized (unchanged) |
| Writes to different schemas | Serialized (shared channel) | **Can parallelize** — one writer connection per schema |
| Read throughput | Pooled readers | Same; route query to correct schema |

### Implementation options

| Option | Description | Complexity |
|---|---|---|
| **1 — Single process, writer pool** | One `Streams` host; `Dictionary<schema, SchemaWriter>` each with channel+conn+counter+lock | Medium |
| **2 — Process per schema** | Deploy N StreamStore instances; each configured with allowed schema list | Ops complexity |
| **3 — Single global writer (status quo)** | All schemas through one channel — simplest; no cross-schema write parallelism | Low |

**Recommendation for v1 of multi-schema:** Option **1** inside one process — preserves operational simplicity while enabling cross-schema write parallelism.

### `$all` and position semantics (fixed)

**Decision: no shared `$all` between schemas.**

| Behavior | Specification |
|---|---|
| `$all` subscribe/read | Must include **partition/schema context**; scans `{schema}.messages` only |
| `position` / `CommitPosition` | **Schema-local** — comparable only within the same partition |
| Filtered `$all` with multiple prefixes | **Rejected** — client opens one subscription per partition |
| Cross-schema union / global index | **Out of scope** — options B/C below are not pursued |

~~Global `$all` alternatives~~ — closed by decision:

| Approach | Status |
|---|---|
| **A — Per-schema `$all` only** | **Selected** |
| **B — Global `event_index` table** | Rejected |
| **C — Materialized union view** | Rejected |

**gRPC implication:** `$all` requests must resolve to a single schema (from stream context, connection partition binding, or explicit partition option in interface v2). Requests without partition context on a multi-schema deployment **fail** with a clear error.

### Verdict on question 1

**Writer per schema is compatible with and a natural extension of the planned approach.** It replicates channel + counter + advisory lock **per schema**. With no cross-schema `$all`, there is no federation design cost — only per-schema routing.

### Capacity: 500 schemas per database

**Decision: max 500 registered schemas per DB.**

| Aspect | At 500 schemas |
|---|---|
| Postgres catalog | Within normal operational range |
| Tables | 500 × 2 = 1000 tables — manageable |
| Registered vs active | **500 registered** schemas; **≤ 32 active** partition connection sets (LRU) |
| Advisory locks | At most **32** session locks (one per active partition writer) |
| `max_connections` | Budget: 32 × (1 write + read pool per partition) + overhead; size pool per partition at implementation (e.g. 8) |
| Migrations | Iterate schemas (template DDL × N); automate in provisioning |
| Backup | Schema-scoped or full DB |

### Partition connection strategy (fixed: max 32, lazy + LRU, evict all)

| Phase | Behavior |
|---|---|
| First I/O to registered schema | Open partition: 1 write conn + **read pool**, lock, rehydrate `_nextPosition` |
| Concurrent reads | Multiple connections from partition read pool |
| **> 32 active partitions** | Evict LRU partition entirely |
| On evict | Unlock writer, **dispose read pool** |
| Unregistered schema I/O | **Fail** — register-first only |

**Fixed:** `MaxActivePartitions = 32`. Eviction unit = **partition** (not writer-only).

---

## Follow-on 2: Data isolation, security, and encryption

### Data isolation

| Level | Schema-per-prefix provides | Caveats |
|---|---|---|
| **Physical separation** | Separate tables per partition; independent vacuum, indexes, backup scope | Same database file/cluster — not separate failure domain |
| **Blast radius** | Corruption or runaway growth contained to one schema's tables | Shared Postgres instance resources (CPU, WAL, connections) |
| **Operational isolation** | `pg_dump --schema=acme`; schema-level restore | Cross-schema queries still possible with superuser |
| **Logical isolation** | Prefix routing rejects cross-schema stream access by convention | Bugs in router could write to wrong schema — need tests |

**Compared to alternatives:**

| Approach | Isolation strength | Ops burden |
|---|---|---|
| **Schema per prefix** | Strong logical + good physical | Medium — N schemas to migrate |
| **Single schema + `tenant_id` column** | Weaker; shared indexes | Lower — Marten conjoined style |
| **Database per prefix** | Strongest | High — connection sprawl |

Schema-per-prefix fits RD virtual partitions at tens-of-thousands of streams across **up to 500 prefixes per database** (fixed cap).

### Security

| Capability | Supported? | Mechanism |
|---|---|---|
| **Role per partition** | Yes | `GRANT USAGE ON SCHEMA acme TO role_acme`; `GRANT SELECT, INSERT ON acme.messages TO role_acme` |
| **Connection scoping** | v1: single privileged user; v2: per-schema roles | v1 app router + schema-qualified SQL; **v2:** `SET ROLE` / `GRANT USAGE ON SCHEMA` |
| **Prevent cross-schema reads** | Yes | Revoke `USAGE` on other schemas; router enforces prefix |
| **Row-level security (RLS)** | Optional add-on | Can add within schema for finer ACLs — usually redundant if schema = partition |
| **`search_path` attacks** | Risk | Always schema-qualify SQL (`acme.messages`); never rely on `search_path` alone |
| **Audit** | Yes | `pgaudit` per schema/table; log schema in append audit trail |
| **Network isolation** | No | Requires separate DB, VPC, or proxy — outside schema model |

**Security does not come automatically** — it requires:

1. Schema-qualified SQL everywhere (no implicit `search_path`).
2. Least-privilege DB roles mapped to partitions.
3. StreamStore router validating stream prefix ∈ registered partitions before write.

**PgBouncer note:** Per-schema writer connections still must **not** use transaction pooling with session advisory locks ([research doc](postgres-implementation-research.md)).

### Encryption

| Layer | Schema-per-prefix helps? | Notes |
|---|---|---|
| **At rest (disk / TDE)** | No extra benefit | Encrypts whole cluster regardless of schema |
| **Postgres `pgcrypto` column encryption** | Neutral | Can use **different keys per schema** in application — schema boundary aids key rotation scope |
| **Application-level `bytea` encryption** | **Yes — key per prefix** | Natural mapping: `prefix → schema → encryption key id` in KMS |
| **TLS in transit** | Same as today | Connection string `SSL Mode` |
| **Deterministic separation for compliance** | **Moderate** | Schema-level export/delete for GDPR-style tenant erasure (`DROP SCHEMA acme CASCADE`) |

**Schema mapping does not encrypt data by itself.** It provides **boundaries for key management and data lifecycle**:

- Rotate keys per partition.
- Drop partition = `DROP SCHEMA` (hard delete) vs soft-delete rows in shared table.
- Compliance story: "partition data lives in schema X" for audits.

For regulated environments needing **encryption isolation**, combine:

1. Schema per prefix (logical boundary).
2. Application envelope encryption on `data`/`metadata` `bytea` with per-prefix keys.
3. Disk/TDE at infrastructure layer.

---

## Interaction with existing Postgres plan

| Plan element | Single global schema | Multi-schema extension |
|---|---|---|
| Table shape `streams` + `messages` | `public.*` | `{schema}.*` — same DDL |
| Single-writer | One | One **per schema** |
| `_nextPosition` | Global | Per schema |
| Advisory lock | One key | One key **per schema** |
| `READ COMMITTED` | Yes | Yes |
| `23505` by constraint name | Yes | Same constraint names per schema |
| Subscriptions | Per-schema; partition eviction drops read conns — reopen on wake |
| Marten lessons | Apply per schema | Per-tenant partitioning analogous ([Marten multitenancy](https://github.com/JasperFx/marten/blob/master/docs/events/multitenancy.md)) |

**Suggested phasing:**

| Phase | Deliverable |
|---|---|
| **Phase 2 (current)** | Single `public` schema — ship parity port |
| **Phase 2b or 3** | Interface extension + schema provisioning + router |
| **Phase 3** | Per-schema read models (Marten-style) naturally live in same schema |

---

## Risks and remaining open questions

| Risk | Severity | Mitigation |
|---|---|---|
| RD clients expecting global `$all` | Medium | Interface v2 binds connection to partition; per-partition subscribe; document breaking change |
| Schema cap exceeded | Low | Reject registration at 501; ops: second DB for overflow tenants |
| 500 write connections | Low | Max **32** active partitions; eviction drops whole partition |
| Unregistered prefix append | Low | Router rejects before SQL; register-first enforced |
| Subscription + LRU | Medium | Evicted partition disposes read pool; reopen on catch-up |
| Prefix parsing ambiguity | Low | v1: first-dot only; no-dot → default; tests for `$et-`, `$$`, bare names |
| Hash-based `streams.id` collision across schemas | Low | IDs scoped per schema tables |

### Decisions log (complete for v1 multi-schema)

| # | Question | Decision |
|---|---|---|
| 1 | Global `$all`? | **No** — per-schema only |
| 2 | Prefix rule | **First dot segment** (v1) |
| 3 | Max partitions | **500 per DB** |
| 4 | No-prefix streams | **Default schema**; **fail if missing** |
| 5 | DB roles | **v2** |
| 6 | Active connections | **Max 32 partitions**; lazy open; LRU evicts **writer + readers** |
| 7 | Default schema name | **`default`** |
| 8 | Provisioning | **Register-first only** |
| 9 | Readers per partition | **Multiple** (read pool per active partition) |

All v1 multi-schema product decisions are **closed**. Implementation may tune `ReadPoolSizePerPartition` default only.

---

## Recommendations summary

| Question | Answer |
|---|---|
| **Can we map prefixes → schemas?** | **Yes** |
| **Writer per schema?** | **Yes** — same invariants per schema |
| **Cross-schema `$all`?** | **No** (fixed) |
| **Max schemas per DB?** | **500** (fixed) |
| **Prefix rule v1?** | **First dot segment** |
| **Default schema?** | **`default`** (fixed) |
| **DB roles?** | **v2** |
| **Provisioning?** | **Register-first only** |
| **Readers per partition?** | **Multiple** (read pool) |
| **Isolation / security / encryption** | Unchanged from evaluation — schema boundaries help; encryption still app/infra layer |

**Do not block Phase 2 single-schema port.** Multi-schema is Phase 2b/3 after single-schema Postgres is green.

---

## Related documents

- [postgres-implementation-plan.md](postgres-implementation-plan.md)
- [postgres-implementation-research.md](postgres-implementation-research.md)
- [Marten per-tenant event partitioning](https://github.com/JasperFx/marten/blob/master/docs/events/multitenancy.md)
