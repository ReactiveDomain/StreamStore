# Subscription live-delivery bug & fix

## TL;DR

Catch-up subscriptions work; **live** subscriptions don't. Events appended *after* a
subscription is established are never pushed to the client, so subscription tests that
rely on live delivery time out after 10s. This reproduces on the original
`ReactiveDomain.Backend` **master** branch too — it is a pre-existing bug, not an artifact of
extracting `StreamStore`.

Root cause is **SQLite WAL read-snapshot visibility**: a subscription opens **one** read
connection and reuses it for its whole life, and that connection never sees commits made
after it opened. The fix is to give the subscription reader a connection that observes
live commits.

---

## How a subscription is supposed to work

A subscription is a single long-lived gRPC server-stream (`Streams.Read`). Internally it
catches up by reading existing events, then parks on a semaphore. Every write signals that
semaphore so the loop wakes, reads whatever is new, and pushes it to the client.

```mermaid
sequenceDiagram
    participant C as Client
    participant S as SubscribeToAll loop
    participant R as Read connection
    participant W as WriteLoop (single writer)
    participant SEM as Subscription semaphore

    C->>S: Read(subscribe $all, from End)
    S->>SEM: register semaphore in _subscriptions
    S->>R: ReadAllForwards(from start)  (catch-up)
    R-->>S: (no existing events)
    S-->>C: CaughtUp
    S->>SEM: await WaitAsync   %% parked

    Note over C,W: later: client appends an event
    C->>W: Append
    W->>W: commit to SQLite (WAL)
    W->>SEM: _writeCompleted -> Release()  %% wake
    SEM-->>S: released
    S->>R: ReadAllForwards(from start)  %% re-read
    R-->>S: NEW event
    S-->>C: deliver event
    S->>SEM: await WaitAsync   %% park again
```

The wake path is correct: `WriteLoop` writes to `_writeCompleted` after every commit, and
`WriteCompletedLoop` releases every registered subscription semaphore
(`src/Grpc/Streams.cs`).

---

## What actually happens (the bug)

The break is at the **re-read** step. The subscription's read connection is opened **once**
in `Enumerate` and reused for every loop iteration:

```csharp
// src/Grpc/Streams.Read.cs  (Enumerate)
using var connection = _readConnectionFactory(); // opened ONCE for the whole subscription
using var command = connection.CreateCommand();
// ... SubscribeToAll(command, ...) reuses this same connection on every wake
```

That connection was being opened **read-only**:

```csharp
Mode = SqliteOpenMode.ReadOnly   // original
```

Per SQLite's WAL rules, a connection opened `SQLITE_OPEN_READONLY` that can't write the
`-shm` shared-memory index builds an **in-heap WAL index once** and is thereafter frozen to
the database **as it existed at that moment** — even new transactions on that connection do
not see later commits.

```mermaid
flowchart TD
    A[Subscription opens 1 read-only connection] --> B[Builds in-heap WAL index = snapshot @ open time]
    B --> C{Wake: re-read from start}
    C --> D[Reads against the FROZEN snapshot]
    D --> E[New events are invisible -> nothing to deliver]
    E --> F[Park on semaphore again]
    F --> C
    E -. 10s .-> T[Client times out]
```

This is exactly why the symptom splits the way it does:

| Subscription test needs… | Result |
| --- | --- |
| No event after subscribe (empty-db, dispose) | **pass** |
| Catch-up only (events present at subscribe time) | visible in the first snapshot -> **pass** |
| Live delivery (events appended after subscribe) | invisible on the frozen connection -> **timeout** |

One-shot reads (`ReadAll` / `ReadStream`) are unaffected because each gRPC call opens a
**fresh** connection, which sees current data.

---

## The proposal (fix)

Give the subscription's reader a connection that observes live commits, while keeping reads
non-blocking and read-only-by-behavior.

### 1. Open read connections so they share the live WAL index

```csharp
Mode = SqliteOpenMode.ReadWrite   // was ReadOnly
```

A `ReadWrite` connection attaches the real shared-memory `-shm` WAL index, so each new read
transaction sees all commits — including those made after the connection opened.
(`PRAGMA query_only = ON` was tried but reintroduces the read-only `-shm` fallback that
re-freezes the snapshot, so it is **not** used. Reads stay read-only simply because the
code issues only `SELECT`s.)

### 2. Use deferred (read-lock) transactions for all reads

```csharp
command.Connection!.BeginTransaction(deferred: true);   // was BeginTransaction()
```

`BeginTransaction()` defaults to `BEGIN IMMEDIATE`, which takes a **write** (reserved) lock.
On a `ReadWrite` connection that would (a) error under any read-only guard and (b) serialize
readers against the single writer. `deferred: true` takes only a SHARED read lock on first
read, so readers never block the writer and never attempt a write.

```mermaid
flowchart LR
    subgraph Writer [Single writer]
      W[WriteLoop\nReadWriteCreate]
    end
    subgraph Readers [Many readers - ReadWrite + deferred]
      R1[one-shot Read]
      R2[subscription reader\nlong-lived]
    end
    DB[(SQLite WAL\nshared -shm index)]
    W -- commit frames --> DB
    DB -- live snapshot per read txn --> R1
    DB -- live snapshot per read txn --> R2
```

This keeps the intended **single-writer / multi-reader** model: one writer commits to the
WAL; many readers take momentary read locks and each new read transaction sees the latest
committed state.

---

## Status

- Applied: `ReadWrite` read connections + deferred read transactions
  (`src/Grpc/Streams.cs`, `src/Grpc/Streams.Read.cs`).
- This removed the `attempt to write a readonly database` error and moved 2 tests green
  (100 -> 102 passing).
- If live delivery is still not observed after removing `query_only`, the guaranteed
  fallback is to open a **fresh read connection per subscription loop iteration**, mirroring
  the one-shot read path that already sees live data.

## Files

- `src/Grpc/Streams.cs` — connection factory (read connection mode), `WriteLoop`,
  `WriteCompletedLoop` (the wake path).
- `src/Grpc/Streams.Read.cs` — `Enumerate` (opens the subscription's connection),
  `SubscribeToAll` / `SubscribeToStream` (catch-up + park-on-semaphore loop), and the
  `Read*Forwards/Backwards` methods (transaction mode).
</CodeContent>
<parameter name="EmptyFile">false
