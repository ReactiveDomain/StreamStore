using Grpc.Core;
using ReactiveDomain.StreamStore.Streams;

namespace ReactiveDomain.StreamStore;

// Lifecycle-state coverage for the zero-events append path (AppendToStreamCore's empty fast path), which
// serves both genuine zero-event client appends AND the idempotent-retry re-entry after every proposed
// event was stripped as a duplicate. An empty append writes nothing, so it can never un-delete a stream:
// it must surface StreamDeleted for a soft- or hard-deleted target instead of a false Success (which
// previously left the client believing its retried events were stored while the stream read NotFound).
//
// Labels double as deterministic event ids (see InProcessStreamsHarness); each stream uses a disjoint set.
[Trait("Category", "Idempotency")]
public sealed class idempotent_append_lifecycle : IDisposable {
	private const long Any = -2;
	private const long NoStream = -1;

	private readonly InProcessStreamsHarness _harness = new();

	[Fact]
	public async Task re_append_of_stored_events_to_soft_deleted_stream_throws_stream_deleted() {
		const int A = 11, B = 12;
		const string stream = "lifecycle-idem-soft";

		await _harness.AppendAsync(stream, NoStream, A, B);
		await _harness.DeleteAsync(stream, Any);

		// The producer retries the identical append: the UNIQUE event-id constraint strips A,B and the
		// retry re-enters the core with zero events — before the fix this returned Success without ever
		// running the un-delete transition.
		var ex = await Assert.ThrowsAsync<RpcException>(() => _harness.AppendAsync(stream, Any, A, B));
		Assert.Equal(StatusCode.FailedPrecondition, ex.StatusCode);

		// The stream is still soft-deleted (no $streamUndeleted marker was written).
		Assert.Equal(0, _harness.CountByType(Constants.EventTypes.StreamUndeleted));
	}

	[Fact]
	public async Task re_append_of_stored_events_to_hard_deleted_stream_throws_stream_deleted() {
		const int A = 21, B = 22;
		const string stream = "lifecycle-idem-hard";

		await _harness.AppendAsync(stream, NoStream, A, B);
		await _harness.TombstoneAsync(stream, expectedRevision: Any);

		var ex = await Assert.ThrowsAsync<RpcException>(() => _harness.AppendAsync(stream, Any, A, B));
		Assert.Equal(StatusCode.FailedPrecondition, ex.StatusCode);
	}

	[Fact]
	public async Task partial_overlap_append_to_soft_deleted_stream_still_undeletes() {
		const int A = 31, B = 32, C = 33;
		const string stream = "lifecycle-idem-partial";

		await _harness.AppendAsync(stream, NoStream, A, B);
		await _harness.DeleteAsync(stream, Any);

		// B is stripped as a duplicate but C is genuinely new, so the retry re-enters with one event —
		// the normal recreate path runs, restores A,B and appends C.
		var response = await _harness.AppendAsync(stream, Any, B, C);
		Assert.Equal(AppendResp.ResultOneofCase.Success, response.ResultCase);
		Assert.Equal(2ul, response.Success.CurrentRevision);

		var events = await _harness.ReadStreamAsync(stream);
		Assert.Equal(new long[] { A, B, C }, events.Select(e => e.IdMsb));
		Assert.Equal(1, _harness.CountByType(Constants.EventTypes.StreamUndeleted));
	}

	[Fact]
	public async Task repeated_soft_delete_reports_the_position_of_the_first() {
		const int A = 71, B = 72;
		const string stream = "lifecycle-repeat-delete";

		await _harness.AppendAsync(stream, NoStream, A);
		var original = await _harness.DeleteAsync(stream, Any);
		await _harness.AppendAsync("lifecycle-repeat-delete-other", NoStream, B);

		Assert.Equal(original, await _harness.DeleteAsync(stream, Any));
	}

	[Fact]
	public async Task empty_append_to_soft_deleted_stream_throws_stream_deleted() {
		const int A = 41;
		const string stream = "lifecycle-empty-soft";

		await _harness.AppendAsync(stream, NoStream, A);
		await _harness.DeleteAsync(stream, Any);

		var ex = await Assert.ThrowsAsync<RpcException>(() => _harness.AppendAsync(stream, Any /* no labels */));
		Assert.Equal(StatusCode.FailedPrecondition, ex.StatusCode);
	}

	[Fact]
	public async Task empty_append_to_metastream_of_tombstoned_stream_throws_stream_deleted() {
		const int A = 51;
		const string stream = "lifecycle-empty-meta";

		await _harness.AppendAsync(stream, NoStream, A);
		await _harness.TombstoneAsync(stream, expectedRevision: Any);

		// A tombstoned stream's metastream is read-only; the empty path must agree with the non-empty
		// guard instead of reporting the metadata write path open.
		var ex = await Assert.ThrowsAsync<RpcException>(() => _harness.AppendAsync("$$" + stream, Any));
		Assert.Equal(StatusCode.FailedPrecondition, ex.StatusCode);
	}

	[Fact]
	public async Task empty_append_to_active_stream_still_returns_current_revision() {
		const int A = 61, B = 62;
		const string stream = "lifecycle-empty-active";

		await _harness.AppendAsync(stream, NoStream, A, B);

		var response = await _harness.AppendAsync(stream, Any);
		Assert.Equal(AppendResp.ResultOneofCase.Success, response.ResultCase);
		Assert.Equal(1ul, response.Success.CurrentRevision);
	}

	public void Dispose() => _harness.Dispose();
}
