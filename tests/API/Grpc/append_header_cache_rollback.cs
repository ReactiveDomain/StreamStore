using Grpc.Core;
using KurrentDB.Client;
using ReactiveDomain.StreamStore.Streams;

namespace ReactiveDomain.StreamStore;

// Invariants for the write-loop header-cache rollback (H1): an append that conflicts (or otherwise fails)
// must leave the in-memory stream-header cache exactly as it was before the attempt — speculative entries it
// inserted on cache misses are reverted, and entries that already existed are untouched. This pins the
// behavior of the scoped undo log that replaced the per-append full-cache snapshot/restore. Runs on whichever
// backend the shell targets (the harness honors StorageTarget).
public sealed class append_header_cache_rollback : IDisposable {
	private const int NoStream = -1;
	private const int A = 1;
	private const int B = 2;

	private readonly InProcessStreamsHarness _harness = new();

	[Fact]
	public async Task conflicting_append_to_new_stream_rolls_back_speculative_cache_insert() {
		const string existing = "cart-1";
		const string fresh = "order-99";

		// Seed an unrelated stream so the cache is non-empty; the fresh stream has never been touched.
		await _harness.AppendAsync(existing, NoStream, A, B);
		Assert.False(_harness.TryGetHeaderCacheVersion(fresh, out _));

		// Wrong expected version on a never-existent stream: the append fetches/creates the header (a cache
		// miss that speculatively inserts it), then detects the conflict and rolls back.
		var response = await _harness.AppendAsync(fresh, expectedVersion: 5, A);
		Assert.Equal(AppendResp.ResultOneofCase.WrongExpectedVersion, response.ResultCase);

		// The speculative header insert must be gone from the cache, and the rolled-back transaction must have
		// left no streams row behind either.
		Assert.False(_harness.TryGetHeaderCacheVersion(fresh, out _));
		Assert.Null(_harness.QueryStreamVersionByOriginalName(fresh));
	}

	[Fact]
	public async Task conflicting_append_leaves_existing_cached_headers_intact() {
		const string stream = "cart-7";

		await _harness.AppendAsync(stream, NoStream, A, B);
		Assert.True(_harness.TryGetHeaderCacheVersion(stream, out var versionBefore));
		Assert.Equal(1, versionBefore);

		// A conflicting append against the already-cached stream must not corrupt or drop its header.
		var response = await _harness.AppendAsync(stream, expectedVersion: 0, A);
		Assert.Equal(AppendResp.ResultOneofCase.WrongExpectedVersion, response.ResultCase);

		Assert.True(_harness.TryGetHeaderCacheVersion(stream, out var versionAfter));
		Assert.Equal(versionBefore, versionAfter);
	}

	[Fact]
	public async Task append_succeeds_after_a_conflicting_attempt_was_rolled_back() {
		const string fresh = "order-123";

		var conflict = await _harness.AppendAsync(fresh, expectedVersion: 5, A);
		Assert.Equal(AppendResp.ResultOneofCase.WrongExpectedVersion, conflict.ResultCase);

		// The rollback must not have left a poisoned cache/DB entry: a correct NoStream append now creates it.
		var success = await _harness.AppendAsync(fresh, NoStream, A, B);
		Assert.Equal(AppendResp.ResultOneofCase.Success, success.ResultCase);
		Assert.Equal(1ul, success.Success.CurrentRevision);

		var events = await _harness.ReadStreamAsync(fresh);
		Assert.Equal(2, events.Count);
	}

	// Tombstone shares GetOrCreateStreamHeader with Append, so a failed tombstone of a never-existent stream
	// must honor the same invariant: the speculative header insert (cache + streams row) is fully reverted.
	[Fact]
	public async Task failed_tombstone_of_nonexistent_stream_leaves_no_phantom_header() {
		const string ghost = "ghost-1";

		await Assert.ThrowsAsync<RpcException>(() => _harness.TombstoneAsync(ghost, expectedRevision: 5));

		Assert.False(_harness.TryGetHeaderCacheVersion(ghost, out _));
		Assert.Null(_harness.QueryStreamVersionByOriginalName(ghost));
	}

	// End-to-end corruption repro: before the cache scope was added, the phantom id_internal survived the
	// rollback, so this follow-up append attached its events to a nonexistent streams row — the append
	// reported Success while the events were unreadable.
	[Fact]
	public async Task append_after_failed_tombstone_writes_readable_events() {
		const string ghost = "ghost-2";

		await Assert.ThrowsAsync<RpcException>(() => _harness.TombstoneAsync(ghost, expectedRevision: 5));

		var success = await _harness.AppendAsync(ghost, NoStream, A, B);
		Assert.Equal(AppendResp.ResultOneofCase.Success, success.ResultCase);
		Assert.Equal(1ul, success.Success.CurrentRevision);

		var events = await _harness.ReadStreamAsync(ghost);
		Assert.Equal(2, events.Count);
		Assert.Equal(1, _harness.QueryStreamVersionByOriginalName(ghost));
	}

	[Fact]
	public async Task failed_tombstone_leaves_existing_cached_headers_intact() {
		const string stream = "cart-9";

		await _harness.AppendAsync(stream, NoStream, A, B);
		Assert.True(_harness.TryGetHeaderCacheVersion(stream, out var versionBefore));
		Assert.Equal(1, versionBefore);

		await Assert.ThrowsAsync<RpcException>(() => _harness.TombstoneAsync(stream, expectedRevision: 7));

		Assert.True(_harness.TryGetHeaderCacheVersion(stream, out var versionAfter));
		Assert.Equal(versionBefore, versionAfter);

		// And the stream is still fully usable.
		var events = await _harness.ReadStreamAsync(stream);
		Assert.Equal(2, events.Count);
	}

	public void Dispose() => _harness.Dispose();
}

// Invariants for the bounded LRU that backs the header cache (H1, memory half): a small-capacity writer
// evicts least-recently-used headers instead of growing without bound, evicted entries are correctness-safe
// (they reload from the DB so reads/appends stay correct), and a recently-used header survives eviction
// pressure. Runs on whichever backend the shell targets.
public sealed class header_cache_eviction : IDisposable {
	private const int NoStream = -1;

	// Capacity 4 is below the number of distinct header keys a few appends create (each user stream also
	// touches its $et-<type> index stream, and dashed names a $ce-<category> stream), forcing eviction.
	private readonly InProcessStreamsHarness _harness = new(headerCacheCapacity: 4);

	// A label is both the event id and payload, and the shared $et-/$ce- index streams dedupe by an id
	// derived from the user event id — so every appended event must carry a globally unique label.
	private int _nextLabel;
	private int NextLabel() => ++_nextLabel;

	[Fact]
	public async Task evicted_stream_header_still_reads_and_appends_correctly() {
		// Append to many distinct streams so the early ones are evicted from the 4-entry cache.
		for (var i = 0; i < 20; i++) {
			var response = await _harness.AppendAsync($"evict-{i}", NoStream, NextLabel(), NextLabel());
			Assert.Equal(AppendResp.ResultOneofCase.Success, response.ResultCase);
		}

		// The first stream's header was certainly evicted, yet its data is intact (read reloads from the DB)...
		var events = await _harness.ReadStreamAsync("evict-0");
		Assert.Equal(2, events.Count);

		// ...and a correct expected-version append to it still succeeds (the header reloads, not stale/missing).
		var append = await _harness.AppendAsync("evict-0", 1, NextLabel());
		Assert.Equal(AppendResp.ResultOneofCase.Success, append.ResultCase);
		Assert.Equal(2ul, append.Success.CurrentRevision);

		// A wrong expected version on the evicted-then-reloaded stream is still correctly rejected.
		var conflict = await _harness.AppendAsync("evict-0", 0, NextLabel());
		Assert.Equal(AppendResp.ResultOneofCase.WrongExpectedVersion, conflict.ResultCase);
	}

	[Fact]
	public async Task recently_used_header_survives_eviction_pressure() {
		await _harness.AppendAsync("hot", NoStream, NextLabel());

		// Keep "hot" recently used while churning other streams through the small cache.
		for (var i = 0; i < 20; i++) {
			await _harness.AppendAsync($"cold-{i}", NoStream, NextLabel());
			var hot = await _harness.AppendAsync("hot", i, NextLabel()); // touches "hot" each round, keeping it warm
			Assert.Equal(AppendResp.ResultOneofCase.Success, hot.ResultCase);
		}

		Assert.True(_harness.TryGetHeaderCacheVersion("hot", out var version));
		Assert.Equal(20, version);
	}

	public void Dispose() => _harness.Dispose();
}
