# ESDBConnectionWrapper — fixes & updates plan

Targeted plan for hardening `ESDBConnectionWrapper` (the gRPC `IStreamStoreConnection`
connector) as it moves toward becoming RD's standard connector. Surfaced during a downstream
KurrentDB adoption (Greylock) that diffed this wrapper against a bespoke gRPC adapter.

**Scope:** wrapper-only, general/upstreamable. Excludes app-specific concerns (e.g. a
consumer's warmup-event decorator, RD version bumps, host wiring) — those stay downstream.

**Canonical copy:** the file here (`tests/API/ReactiveDomain/ESDBConnectionWrapper.cs`) is a
verbatim mirror of the RD frontend `SpreadsheetAdapter/ESDBConnectionWrapper.cs`. Land each fix
in the canonical frontend copy and mirror it here; keep them byte-identical (per the file header).

## Defects

### 1. `CreatedEpoch` has the wrong unit and origin — #20

- **Contract:** `RecordedEvent.CreatedEpoch` = *milliseconds since the Unix epoch* (documented
  identically in `EventStore.ClientAPI` and RD's `RecordedEvent`).
- **Current** (`ToRecordedEventRD`, line 432): emits `resolvedEvent.Event.Created.Ticks` —
  ticks (100 ns) since 0001-01-01. Wrong unit *and* wrong origin.
- **Fix:** `((DateTimeOffset)resolvedEvent.Event.Created).ToUnixTimeMilliseconds()`. Matches
  `ReactiveDomain.Foundation.Tests/when_handling_null_link_to_events` (`ToUnixTimeMilliseconds()`).
- **Tests:** the conformance suite doesn't assert `CreatedEpoch` today, so this passes
  unchecked — add an assertion (`StreamStoreReadTests`) so it can't regress.
- **Impact:** latent (no known consumer reads it), but the TCP client returned the correct
  value, so leaving it is a silent TCP→gRPC regression.

### 2. Link-to resolved-event typing — #9

- Tracked in [`link-and-lifecycle-test-audit.md`](./link-and-lifecycle-test-audit.md).
- Correct typing of link-to resolved events (`$ce-`/`$et-`/`$all`) removes the need for
  client-side `$all` duplicate/system-event filtering and handles null on
  link-to-deleted-target. Pairs with #4.
- **Fix location:** read/subscription paths + `ToRecordedEventRD` (line 421). Add link-to
  lifecycle conformance per the audit.

## Enhancements

### 3. Basic-auth (username/password) support — #13

- **Current:** credentials are bearer-token-only — ctor `bearerToken` → `UserCredentials(token)`
  (line 61); `CreateClient` (line 46) never sets `DefaultCredentials`. No path for user/pass.
- **Fix:** accept optional username/password; set `settings.DefaultCredentials =
  new UserCredentials(user, pass)` in `CreateClient` (before `new KurrentDBClient`). Keep it
  **out of the connection-string URI** — the client mis-parses `+`/`=` in passwords.
- **Why:** basic auth is the only auth in KurrentDB's free tier; bearer/OAuth is licensed.
- **Tests:** add a basic-auth fixture variant to the conformance run.

### 4. `$all` server-side filtering — #12

- **Current:** `SubscribeToAll` (line 299) / `SubscribeToAllFrom` (line 337) pass no filter;
  the `IStreamStoreConnection` surface has no filter parameter. A consumer wanting to exclude
  system/`$` events on `$all` must discard client-side (ships the full stream over the wire).
- **Fix:** support `SubscriptionFilterOptions` (`EventTypeFilter.ExcludeSystemEvents()`, plus
  event-type/stream prefix|regex) on the `$all` read/subscribe paths. Requires an interface
  extension (net-new surface). Do **not** adopt client-side `$all` discard as the answer.
- **Scope note:** per-stream / `$ce-` reads/subscriptions can't use this — the protocol has no
  filter field on those requests.

### 5. Subscription lifecycle: tracking + idempotent disposal — #21

- **Current:** `Close()` (line 69) is a no-op; `Dispose()` (line 65) only disposes the client;
  outstanding subscriptions aren't tracked or cleaned up. Per-subscription `Disposer` cancels a
  CTS but isn't guarded against double-dispose.
- **Fix:** track live subscriptions; dispose them on `Close()`/`Dispose()`; make disposal
  idempotent and swallow `ObjectDisposedException` on double cancel/dispose.
- **Why:** robustness for long-lived connections with many subscriptions.

## Verification

- Run the existing conformance suites (`StreamStoreReadTests`, `StreamStoreSubscriptionTests`,
  `StreamReaderTests`, `EventStoreRepositoryIntegrationTests`, `WrongExpectedVersionTests`)
  against KurrentDB after each change.
- Add assertions for #1 (`CreatedEpoch`), #2 (link-to lifecycle), #3 (basic-auth), #4 (`$all`
  filter) so none can regress.

## Priority

Defects #1–#2 first (correctness), then #3 (unblocks free-tier consumers), #4, #5.
