# #10 — SQLite append throughput: investigation + plan

## Baseline (this machine, Debug, e2e loopback via gRPC — `write_sweep`)

| batch | events/s | appends/s | ms/append |
|------:|---------:|----------:|----------:|
| 1     | 1,646    | 1,646     | **0.61**  |
| 10    | 3,745    | 374       | 2.67      |
| 50    | 3,804    | 76        | 13.1      |
| 100   | 2,834    | 28        | —         |
| 1000  | 3,588    | 4         | —         |

Reproduce: `dotnet test tests/API/ReactiveDomain.Sqlite --filter "FullyQualifiedName~write_sweep" --logger "console;verbosity=detailed"`.
(Shoebox's seed measured ~1.17 ms/append on its machine; same shape, slower box.)

## What the numbers say

- **Events/s is flat (~3,500–3,800) for batch ≥ 10** — the engine is insert/commit-bound, not
  round-trip-bound. Bigger *per-call* batches do not raise the ceiling (matches `throughput-benchmark.md`).
- **The per-append tax is real and sequential**: at batch=1, 0.61 ms/append. A bulk loader that saves one
  aggregate at a time (await each) pays this per save.
- Each append writes **3 rows** (user event + `$ce-<category>` + `$et-<type>` link) inside its own
  transaction, so batch=1 ≈ 1,646 appends/s ≈ ~5k row-inserts/s + one transaction begin/commit each.

## Write-path structure (grounded in code)

- `PartitionWriter._writes` is a **capacity-1 bounded channel** (`Streams.PartitionWriter.cs:19`), drained by
  a **serial** `RunLoop` (`:48`) that processes one `WriteMessage` per iteration.
- Each append = `BeginWriteTransaction` → work → `transaction.Commit()` → `CommitWritePosition`, one
  transaction+commit per append (`Streams.AppendBatch.cs:61,169-170`).
- Engine PRAGMAs: `journal_mode=WAL`, `synchronous=NORMAL` (`SqliteStorageEngine.cs:61-62`). In WAL+NORMAL the
  WAL is **not fsync'd per commit** — only at checkpoint — so per-append cost is transaction + insert + shm
  barrier + the gRPC hop, not a full fsync each time.

## The load-bearing conclusion: the right lever depends on loader concurrency

- **Group-commit** (drain N queued appends, run each under its own SQLite `SAVEPOINT` for independent
  version-conflict isolation, then a single `Commit()` for all N) only helps when appends are **in flight
  concurrently** — i.e. the capacity-1 channel actually has a queue to coalesce. A **sequential** loader
  (`await` each save) never has more than one append in flight, so group-commit buys ~nothing for it.
  Risk: **high** — it moves the transaction boundary across appends and rewrites write-path rollback; a bug
  corrupts streams. Needs savepoints + per-append TCS completion + position/ header-cache-scope composition.
- **Client-side / multi-stream batch API** helps the **sequential** loader: let the seed send many
  aggregate-saves (different streams) in one call, amortizing the gRPC hop + one transaction over many
  appends. Biggest win for seeding, but a **new contract surface** (gRPC + `IStreamStoreConnection`).
- **Relaxed durability** (opt-in `synchronous=OFF` for re-derivable bulk loads): low risk, opt-in, but in
  **WAL+NORMAL the fsync is already deferred**, so the NORMAL→OFF delta is modest — unlikely to be the big win
  the seed needs.

## Recommendation (do NOT implement blind)

1. **Measure where the 0.61 ms goes for the *actual* seed workload** before choosing a lever. Instrument the
   server append path (channel-wait vs transaction vs inserts vs commit) and confirm whether the seed loader
   is sequential or concurrent. The lever choice hinges on this and is currently an assumption.
2. If the seed is **concurrent** → group-commit (savepoint-isolated), landed behind the full append/idempotency/
   soft-delete/version-conflict suites on both backends, as its own reviewed change.
3. If the seed is **sequential** (likely, per "aggregate-save" phrasing) → a multi-stream batch append API is
   the real fix; relaxed-durability is a cheap opt-in stopgap.

**Status:** investigation + baseline done. Implementation is a deliberate, measured, reviewed change to the
storage write path (high blast radius for an event store) — explicitly not a blind autonomous edit.
