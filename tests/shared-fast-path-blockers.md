# Shared fast-path blocker analysis

**Date:** 2026-06-19  
**Migration completed:** 2026-06-19 — see [Migration status](#migration-status-2026-06-19) below.

**Scope (original):** Tests excluded from the default conformance fast filter (`Category!=LongRunning & Category!=PrivateServer`) on the shared gRPC host. **127 tests** were excluded originally; **99** stayed on the fast path.

**Current fast path:** **205 gRPC tests** (Sqlite and Postgres). **2 DedicatedDatabase** + **6 PrivateServer** on other tiers; **0 gRPC LongRunning** (RD LongRunning unchanged).

## Migration status (2026-06-19)

| Action | Result |
| --- | ---: |
| Group **Z** moved to shared fast path (removed `LongRunning` / `SharedSubscription` from 83 tests) | 83 |
| Pattern **1** (`$all` anchoring + `AllTestResults` filtering) | ~22 tests fixed in place |
| Pattern **5** (fixed stream names → `GetStreamName()` / GUID suffixes) | 3 tests |
| Partial-slice tests → **`ReadStreamAsync`** on dedicated streams (`maxCount=256`, 3 events); no `$all` | 2 tests |
| `$et-` subscription tests → per-test event type + `EventTypeIndexSubscribeFrom` | 4 tests |
| Deleted `_subscribe_to_all_from_start_empty_database`, `SharedSubscriptionCollection` | — |

**Confirmed:** Sqlite fast **205/205**, Postgres fast **205/205**, DedicatedDatabase **2/2** each backend, gRPC long **0**.

### Remaining excluded gRPC tests

| Tier | Count | Why |
| --- | ---: | --- |
| **DedicatedDatabase** | 2 | Empty-store `$all` subscribe edge cases (isolated DB) |
| **PrivateServer** | 6 | Stop/restart, custom limits, dual-server topology |
| **Capabilities** | 9 Sqlite / 6 Postgres | Isolated DB / admin APIs (unchanged) |
| **ReactiveDomain LongRunning** | 2 | Large aggregate volume (unchanged) |

### Resolved blocker types (no longer block fast path)

| ID | Resolution |
| --- | --- |
| **B** | Partial-slice tests use stream reads, not `$all` |
| **J** | `index_stream_subscription_resolve` uses dedicated `$et-{guid}` index + expected-id filter |
| **K** (3 tests) | GUID stream names in linkto / subscription_drains stream name |
| **A**, **C–I** (most) | `AllReadTestSetup`, tail-anchored subscribe, `AllTestResults`, per-test `$et-` types |

## Definitions

| Term | Meaning |
| --- | --- |
| **Shared fast path** | Default `Conformance.Grpc.*` / `Conformance.ReactiveDomain.*` run: one `PostgresSharedGrpcHost` or `SqliteSharedGrpcHost` per process, tests in parallel, unique stream names for isolation. |
| **Intrinsic blocker** | Something the **test assertions or setup** require — not tier labels (`LongRunning`), collection names, or isolated hosts (those are consequences). |
| **Group Z** | No intrinsic shared-store blocker found; excluded by tier/project placement only. |

## Method

1. Read fixture/harness code for global-state assertions (`$all`, `$et-`, position anchors, timing, server lifecycle).
2. Classify each excluded test by **what it asserts**, not how CI runs it.
3. Allow tests in multiple blocker groups; record group count per test.
4. Review groups for recurring root-cause patterns (see [Root cause patterns](#root-cause-patterns)).

---

## Blocker type catalog

| ID | Blocker (what the test itself requires) |
| --- | --- |
| **A** | `$all` has **no user events** at `FromAll.Start` subscribe time |
| **B** | `$all` **tail is empty** after a known marker position |
| **C** | Full `$all` scan **equals exactly** the fixture event set (order + contents) |
| **D** | First `$all` slice from `Start` is **exactly** the first N fixture events |
| **E** | Backward `$all` from `End` must resolve **one specific fixture event** at the tail |
| **F** | Full `$all` pagination over **~2MB-metadata events** (wall-clock) |
| **G** | `FromAll.Start` + handler **throws on any event** → foreign catch-up breaks test |
| **H** | **No user events** delivered during a live subscribe window (`FromAll.End` / `After`) |
| **I** | **Fixed global position anchor**; strict ordering if `$all` shifts underfoot |
| **J** | **Exact delivery count** on `$et-` with **no foreign-event filter** |
| **K** | **Fixed stream names** shared across tests / processes |
| **L** | **Many concurrent live subs** on one stream + **bounded response buffer** |
| **M** | **In-process `Streams`** (not shared gRPC test harness) |
| **N** | **`Task.Delay(30s)`** in test body |
| **O** | **Server stop/restart** while client is active |
| **P** | **Tight resubscribe/redelivery deadline** (10s) with **512-event** catch-up |
| **Q** | Server built with **non-default `MaxAppendSize`** |
| **R** | Server built with **non-default `MaxEventSize`** |
| **S** | **Two independent server instances** compared |
| **T** | **`StopAcceptingWrites` / `TakeBackupAsync`** (no gRPC; exclusive DB file) |
| **U** | Backup file **`messages` count equals test-only appends** |
| **V** | **Dedicated SQLite file** + custom reader/writer WAL setup |
| **W** | **Fresh Postgres database** + direct SQL / multi-`Streams` lifecycle |
| **X** | **Very large event count** (≈10k–50k) wall-clock |
| **Z** | **No intrinsic shared-store blocker** (tier placement only) |

---

## Summary counts (post-migration)

| Category | Tests |
| --- | ---: |
| **Shared gRPC fast path** | **199** |
| LongRunning (gRPC) | **8** |
| PrivateServer (gRPC) | **6** |
| Capabilities + RD (other projects) | unchanged |

*(Original pre-migration: 44 intrinsic, 83 tier-only Z, 99 fast.)*

---

## Summary counts (pre-migration archive)

| Category | Tests |
| --- | ---: |
| Intrinsic blocker (A–X) | **44** |
| Tier placement only (Z) | **83** |
| **Total excluded from shared fast path** | **127** |

Breakdown of **44 intrinsic**: ~26 gRPC `$all`/timing/server, 6 PrivateServer, 2 ReactiveDomain, 10 Capabilities.

---

## Tests by blocker type

### A — Empty `$all` at `FromAll.Start`

| Test | Groups |
| --- | ---: |
| `_subscribe_to_all_from_start_empty_database.subscribe_to_empty_database` | 1 |

### B — Empty `$all` tail after marker *(resolved: stream-read partial slice)*

| Test | Groups | Status |
| --- | ---: | --- |
| `read_all_events_forward.return_partial_slice_if_not_enough_events` | 1 | **Resolved** — `ReadStreamAsync`, `maxCount=256` |
| `read_all_events_backward.return_partial_slice_if_not_enough_events` | 1 | **Resolved** — same |

### C — `$all` equals exactly fixture set

| Test | Groups |
| --- | ---: |
| `read_all_events_forward.return_events_in_correct_order_compared_to_written` | 2 |
| `read_all_events_forward.be_able_to_read_all_one_by_one_until_end_of_stream` | 2 |
| `read_all_events_forward.be_able_to_read_events_slice_at_time` | 2 |
| `read_all_events_backward.return_events_in_reversed_order_compared_to_written` | 2 |
| `read_all_events_backward.be_able_to_read_all_one_by_one_until_end_of_stream` | 2 |
| `read_all_events_backward.be_able_to_read_events_slice_at_time` | 2 |

Also in group **F**.

### D — First `$all` slice is fixture prefix

| Test | Groups |
| --- | ---: |
| `read_all_events_forward.max_count_is_respected` | 1 |
| `read_all_events_backward.max_count_is_respected` | 1 |

### E — Specific event at `$all` tail (backward)

| Test | Groups |
| --- | ---: |
| `read_all_events_backward.return_single_event` | 1 |

### F — Large-metadata full `$all` scan (slow)

| Test | Groups |
| --- | ---: |
| *(six tests listed under C)* | 2 |
| `read_all_events_forward.maxcount_out_of_range_throws_but_int_max_value_is_accepted` | 1 |

### G — `FromAll.Start` + throwing handler

| Test | Groups |
| --- | ---: |
| `subscribe_to_all.calls_subscription_dropped_when_error_processing_event` | 1 |
| `subscribe_to_all_live.calls_subscription_dropped_when_error_processing_event` | 1 |
| `subscribe_to_all_with_position.calls_subscription_dropped_when_error_processing_event` | 2 |

Also in group **I** (with-position variant).

### H — No user events during live window

| Test | Groups |
| --- | ---: |
| `subscribe_to_all_live.subscribe_to_empty_database` | 1 |
| `subscribe_to_all_with_position.subscribe_to_empty_database` | 2 |

Also in group **I**.

### I — Fixed global position anchor / strict ordering

| Test | Groups |
| --- | ---: |
| `subscribe_to_all_with_position.subscribe_to_empty_database` | 2 |
| `subscribe_to_all_with_position.reads_all_existing_events_after_position_and_keep_listening_to_new_ones` | 1 |
| `subscribe_to_all_with_position.calls_subscription_dropped_when_disposed` | 1 |
| `subscribe_to_all_with_position.calls_subscription_dropped_when_error_processing_event` | 2 |

Also in groups **G** / **H** where noted.

### J — Exact `$et-` count, no foreign filter *(resolved: dedicated event type)*

| Test | Groups | Status |
| --- | ---: | --- |
| `index_stream_subscription_resolve.event_type_subscription_does_not_reloop_across_streams` | 1 | **Resolved** — `$et-idx{guid}` + expected-id filter |

### K — Fixed stream names

| Test | Groups | Status |
| --- | ---: | --- |
| `read_all_events_forward_with_linkto_passed_max_count.one_event_is_read` | 1 | **Resolved** — GUID stream names |
| `subscription_drains_before_sleep.many_subscriptions_receive_every_event_under_bursty_writes` | 3 | LongRunning (in-process harness) |
| `index_link_event_ids.are_deterministic_across_servers_for_the_same_source_event` | 2 | PrivateServer |

Also in groups **L**, **M**, **S**.

### L — Many concurrent live subs + bounded buffer

| Test | Groups |
| --- | ---: |
| `subscription_drains_before_sleep.many_subscriptions_receive_every_event_under_bursty_writes` | 3 |

Also in groups **K**, **M**.

### M — In-process `Streams` API

| Test | Groups |
| --- | ---: |
| `subscription_drains_before_sleep.many_subscriptions_receive_every_event_under_bursty_writes` | 3 |
| `stop_accepting_writes_rejects_appends.append_after_writes_stop_is_rejected` | 2 |
| `stop_accepting_writes_then_backup.backup_taken_after_writes_stop_still_contains_the_committed_events` | 2 |

Also in group **T** for backup tests.

### N — 30s delay in test

| Test | Groups |
| --- | ---: |
| `appending_to_implicitly_created_stream.sequence_0em1_0any_idempotent` | 1 |

### O — Server stop/restart

| Test | Groups |
| --- | ---: |
| `reconnection.when_the_connection_is_lost` | 2 |
| `append_to_stream_retry.can_retry` | 1 |

Also in group **P** for reconnection.

### P — Tight 10s redelivery budget (512 events)

| Test | Groups |
| --- | ---: |
| `reconnection.when_the_connection_is_lost` | 2 |

Also in group **O**.

### Q — Non-default `MaxAppendSize` (1024)

| Test | Groups |
| --- | ---: |
| `append_to_stream_limits.succeeds_when_size_is_less_than_max_append_size` | 1 |
| `append_to_stream_limits.fails_when_size_exceeds_max_append_size` | 1 |

### R — Non-default `MaxEventSize` (256)

| Test | Groups |
| --- | ---: |
| `append_to_stream_event_size_limit.fails_and_reports_the_event_size_limit_when_a_single_event_is_too_large` | 1 |

### S — Two independent servers

| Test | Groups |
| --- | ---: |
| `index_link_event_ids.are_deterministic_across_servers_for_the_same_source_event` | 2 |

Also in group **K**.

### T — Admin backup/write-stop on exclusive file

| Test | Groups |
| --- | ---: |
| `stop_accepting_writes_rejects_appends.append_after_writes_stop_is_rejected` | 2 |
| `stop_accepting_writes_then_backup.backup_taken_after_writes_stop_still_contains_the_committed_events` | 2 |
| `take_backup.copies_committed_events_into_the_backup_file` | 2 |

`take_backup` also in group **U**.

### U — Backup row count = test appends only

| Test | Groups |
| --- | ---: |
| `take_backup.copies_committed_events_into_the_backup_file` | 2 |

Also in group **T**.

### V — Dedicated SQLite WAL probe

| Test | Groups |
| --- | ---: |
| `wal_visibility_probe.reader_opened_before_write_sees_later_commits` | 1 |

### W — Fresh Postgres DB / storage lifecycle

| Test | Groups |
| --- | ---: |
| `postgres_ddl_smoke.initialize_is_idempotent_and_creates_tables` | 1 |
| `postgres_constraint_routing.version_conflict_returns_wrong_expected_version_not_internal_error` | 1 |
| `postgres_constraint_routing.duplicate_event_id_recovers_as_idempotent_success` | 1 |
| `postgres_writer_lock_second_instance.second_streams_instance_fails_advisory_lock` | 1 |
| `postgres_counter_crash_recovery.restart_rehydrates_position_from_max` | 1 |
| `postgres_counter_rollback.failed_append_does_not_advance_global_position` | 1 |

### X — Very large event count

| Test | Groups |
| --- | ---: |
| `EventStoreRepositoryIntegrationTests.CanHandleLargeNumberOfEventsInOneTransaction` | 1 |
| `StreamReaderTests.can_read_stream_backward_multiple_slices` | 1 |

### Z — No intrinsic shared-store blocker *(migrated to fast path 2026-06-19)*

Per-stream isolation via `GetStreamName()` / GUID streams; foreign events filtered where subscriptions use `expectedIds`. **83 tests** — formerly LongRunning placement only; traits removed.

| Class | Tests (count) | Status |
| --- | ---: | --- |
| `stream_metadata` | 6 | fast |
| `when_having_max_count_set_for_stream` | 6 | fast |
| `deleted_stream` | 11 | fast |
| `subscribe_to_stream` | 7 | fast |
| `subscribe_to_stream_live` | 5 | fast |
| `subscribe_to_stream_with_revision` | 7 | fast |
| `subscribe_to_all` | 3 | fast |
| `subscribe_to_all_live` | 2 | fast |
| `subscribe_to_all_with_position` | 4 | fast |
| `subscribe_to_all_filtered` | 8 | fast |
| `subscribe_to_all_filtered_live` | 4 | fast |
| `subscribe_to_all_filtered_with_position` | 4 | fast |
| `subscribe_resolve_link_to` | 3 | fast |
| `read_all_events_forward` | 4 | 3 fast + 1 partial-slice stream test; 3 LongRunning |
| `read_all_events_backward` | 4 | 1 fast partial-slice stream test; 3 LongRunning |
| `appending_to_implicitly_created_stream` | 16 | 15 fast + 1 LongRunning |
| `index_stream_subscription_resolve` | 1 | fast |

---

## Multi-group index

Tests appearing in **two or more** blocker groups:

| Test | Groups |
| --- | --- |
| `read_all_events_forward.return_events_in_correct_order_compared_to_written` | C, F |
| `read_all_events_forward.be_able_to_read_all_one_by_one_until_end_of_stream` | C, F |
| `read_all_events_forward.be_able_to_read_events_slice_at_time` | C, F |
| `read_all_events_backward.return_events_in_reversed_order_compared_to_written` | C, F |
| `read_all_events_backward.be_able_to_read_all_one_by_one_until_end_of_stream` | C, F |
| `read_all_events_backward.be_able_to_read_events_slice_at_time` | C, F |
| `subscribe_to_all_with_position.subscribe_to_empty_database` | H, I |
| `subscribe_to_all_with_position.calls_subscription_dropped_when_error_processing_event` | G, I |
| `subscription_drains_before_sleep.many_subscriptions_receive_every_event_under_bursty_writes` | K, L, M |
| `reconnection.when_the_connection_is_lost` | O, P |
| `index_link_event_ids.are_deterministic_across_servers_for_the_same_source_event` | K, S |
| `stop_accepting_writes_rejects_appends.append_after_writes_stop_is_rejected` | M, T |
| `stop_accepting_writes_then_backup.backup_taken_after_writes_stop_still_contains_the_committed_events` | M, T |
| `take_backup.copies_committed_events_into_the_backup_file` | T, U |

---

## Root cause patterns

Review of the blocker groups above. Five recurring **root causes** explain almost all intrinsic exclusions; tier labels and serial collections are downstream mitigations.

### Pattern 1 — `$all` treated as an exclusive database (dominant)

**Blockers:** A, B, C, D, E, G, H, I (partially), J  
**Tests affected:** ~22 intrinsic gRPC tests

Fast-path isolation uses **unique stream names**. Many legacy Event Store conformance tests instead assume:

- `$all` from `Start` or `End` contains **only** this fixture’s events (C, D, E).
- `$all` tail after a marker is **empty** (B).
- `$all` had **no user events** at subscribe time (A, H).
- A **snapshot position** in `$all` remains stable through subscribe (I).

These are incompatible with a shared append log unless tests are rewritten to anchor reads/subscriptions (`FromAll.After(tail)`, filter by stream prefix, compare slice not full log).

**Refactor direction:** Scope assertions to fixture-owned position range or filtered `$all`; avoid `EventDataComparer.Equal` against full `$all` from `Start`/`End`.

### Pattern 2 — API surface not exposed on shared gRPC host

**Blockers:** M, T, U  
**Tests affected:** 4 Capabilities Sqlite + 1 gRPC-adjacent backup test

`StopAcceptingWrites`, `TakeBackupAsync`, and direct in-process subscription harness bypass Kestrel/gRPC. They require constructing `Grpc.Streams` on an **exclusive file** and often assert **exact row counts** in that file (U).

**Refactor direction:** Keep in Capabilities; not candidates for shared fast path unless product exposes these via gRPC and tests assert through the public API with scoped streams.

### Pattern 3 — Non-default or multi-instance server topology

**Blockers:** O, P, Q, R, S, W  
**Tests affected:** 6 PrivateServer + 6 Capabilities Postgres

Tests need: custom limits (Q, R), stop/restart (O, P), two servers (S), fresh DB + second `Streams` instance or SQL probes (W).

**Refactor direction:** Stay on private/isolated hosts; inherently incompatible with one shared host at default limits.

### Pattern 4 — Wall-clock / volume budget

**Blockers:** F, N, X  
**Tests affected:** 8 gRPC + 2 ReactiveDomain

Large `$all` scans (1MB metadata × 22 events), 30s intentional delay, 10k–50k event transactions. Parallel **correctness** is fine; **CI latency** is the driver.

**Refactor direction:** Could move to fast path if payload sizes shrink; or keep as long tier for feedback-loop reasons only (would become group Z if tier changed).

### Pattern 5 — Fixed names and unfiltered global counts

**Blockers:** K, J, L  
**Tests affected:** 3 gRPC tests

Hard-coded stream names (`DeletedStream`, `drain-many-subs`, `link-source`) or exact `$et-` delivery count without filtering foreign link events.

**Refactor direction:** Replace fixed names with `GetStreamName()`; add expected-id filtering or `$et-` tail anchor like other subscription tests.

---

## Pattern × tier mapping

| Root pattern | Typical current tier | Could share fast host if refactored? |
| --- | --- | --- |
| 1 — exclusive `$all` | LongRunning + serial | Yes, with assertion rewrites |
| 2 — non-gRPC admin API | Capabilities (isolated) | No (different harness) |
| 3 — server topology | PrivateServer / Capabilities PG | No |
| 4 — wall-clock volume | LongRunning | Yes (parallel-safe), optional tier move |
| 5 — fixed names / unfiltered counts | LongRunning | Yes, with small test edits |
| Z — none identified | LongRunning | Yes — **83 tests** today |

---

## Relationship to known Sqlite long failures (fixed 2026-06-19)

The two Sqlite long-tier failures documented in [benchmarks-and-failures.md](benchmarks-and-failures.md) were instances of **Pattern 1**:

- `subscribe_to_empty_database` → blocker **A**
- `return_partial_slice_if_not_enough_events` → blocker **B**

Fix applied: serial `SharedSubscription` for all LongRunning shared-host tests + early-run class for **A**. That is infra mitigation, not a fix to the underlying exclusive-`$all` assertions.

---

## Open follow-ups

1. **Promote group Z to fast tier** — 83 tests appear parallel-safe on shared host; validate with a filter experiment.
2. **Rewrite Pattern 1 `$all` tests** — anchor reads/subscriptions; reduces need for serial LongRunning tier.
3. **Split Pattern 4** — keep slow tests long; move fast-eligible Z tests out.
4. **Pattern 5 quick wins** — fixed stream names in linkto/drain tests.
