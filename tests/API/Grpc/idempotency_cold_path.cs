using Grpc.Core;
using ReactiveDomain.StreamStore.Streams;

namespace ReactiveDomain.StreamStore;

// Targeted, deterministic (no-timing) coverage of the append idempotency COLD path —
// RetryAppendStrippingIdempotentEvents (src/Grpc/Streams.Append.cs). Each re-append targets the
// same stream with at least one already-persisted event id, so the UNIQUE (stream_id_internal,
// event_id) constraint actually fires and the retry/strip logic runs. The retry_at_... tests cover the other
// route: a pinned version that no longer matches because the first attempt was stored.
//
// Events are identified by small integer "labels"; the harness encodes each label as the event id,
// so re-sending a label re-sends its id. A,B,C,D,E,X below are just labels.
[Trait("Category", "Idempotency")]
public sealed class idempotency_cold_path : IDisposable {
	private const int A = 1, B = 2, C = 3, D = 4, E = 5, X = 6;
	private const long Any = -2;
	private const long NoStream = -1;

	private readonly InProcessStreamsHarness _harness = new();

	[Fact]
	public async Task partial_tail_overlap_appends_only_new_suffix() {
		var stream = "idem-partial-overlap";
		await _harness.AppendAsync(stream, NoStream, A, B, C);

		// [B,C] already exist (leading run) and are stripped; only [D,E] are genuinely new.
		var response = await _harness.AppendAsync(stream, Any, B, C, D, E);

		Assert.Equal(AppendResp.ResultOneofCase.Success, response.ResultCase);
		Assert.Equal(4ul, response.Success.CurrentRevision);

		var events = await _harness.ReadStreamAsync(stream);
		Assert.Equal(new long[] { A, B, C, D, E }, events.Select(e => e.IdMsb));
		Assert.Equal(new ulong[] { 0, 1, 2, 3, 4 }, events.Select(e => e.Revision));
	}

	[Fact]
	public async Task full_overlap_is_noop() {
		var stream = "idem-full-overlap";
		await _harness.AppendAsync(stream, NoStream, A, B, C);
		var before = _harness.CountMessages();

		var response = await _harness.AppendAsync(stream, Any, A, B, C);

		Assert.Equal(AppendResp.ResultOneofCase.Success, response.ResultCase);
		// Every event was stripped: the suffix is empty, so the core returns the current revision and
		// writes nothing new.
		Assert.Equal(2ul, response.Success.CurrentRevision);
		Assert.Equal(before, _harness.CountMessages());

		var events = await _harness.ReadStreamAsync(stream);
		Assert.Equal(new long[] { A, B, C }, events.Select(e => e.IdMsb));
	}

	[Fact]
	public async Task interleaved_duplicate_returns_wrong_expected_version() {
		// Labels are also event ids, and the $et-/$ce- index streams are shared, so each stream must use
		// a disjoint label set (real event ids are globally unique GUIDs — same invariant).
		const int A1 = 1, B1 = 2, C1 = 3, D1 = 4;
		const int A2 = 11, B2 = 12, C2 = 13, X2 = 16;

		// new-then-existing: D is new, B already exists but follows a new event, so the batch is not a
		// clean tail-overlap — a genuine conflict. Explicit matching expected revision (2) is used so the
		// version check passes and we reach the conflict branch (see any_append_... below for why not Any).
		var s1 = "idem-interleaved-new-then-existing";
		await _harness.AppendAsync(s1, NoStream, A1, B1, C1);
		var r1 = await _harness.AppendAsync(s1, 2, D1, B1);
		Assert.Equal(AppendResp.ResultOneofCase.WrongExpectedVersion, r1.ResultCase);
		Assert.Equal(2ul, r1.WrongExpectedVersion.CurrentRevision);
		Assert.Equal(2ul, r1.WrongExpectedVersion.ExpectedRevision);

		// existing,new,existing: A is stripped as leading overlap, then X (new) starts the suffix, but B
		// (existing) appears inside the suffix — again a genuine conflict.
		var s2 = "idem-interleaved-existing-new-existing";
		await _harness.AppendAsync(s2, NoStream, A2, B2, C2);
		var r2 = await _harness.AppendAsync(s2, 2, A2, X2, B2);
		Assert.Equal(AppendResp.ResultOneofCase.WrongExpectedVersion, r2.ResultCase);
		Assert.Equal(2ul, r2.WrongExpectedVersion.CurrentRevision);

		// Neither conflicting append mutated the stream.
		Assert.Equal(new long[] { A1, B1, C1 }, (await _harness.ReadStreamAsync(s1)).Select(e => e.IdMsb));
		Assert.Equal(new long[] { A2, B2, C2 }, (await _harness.ReadStreamAsync(s2)).Select(e => e.IdMsb));
	}

	[Fact]
	public async Task any_append_with_interleaved_duplicate_returns_wrong_expected_version() {
		var stream = "idem-any-interleaved";
		await _harness.AppendAsync(stream, NoStream, A, B, C);

		var response = await _harness.AppendAsync(stream, Any, D, B);

		Assert.Equal(AppendResp.ResultOneofCase.WrongExpectedVersion, response.ResultCase);
		Assert.Equal(2ul, response.WrongExpectedVersion.CurrentRevision);
		Assert.NotNull(response.WrongExpectedVersion.ExpectedAny);
	}

	// CHARACTERIZATION: a single batch containing the same event id twice can never be stored (the
	// second insert violates the UNIQUE constraint). The first transaction rolls back, the retry re-issues
	// the unchanged [A,A] batch, which violates the constraint again; that escaping error-19 is mapped by
	// the write loop (src/Grpc/Streams.cs:101-105) to a WrongExpectedVersion RpcException. The write loop
	// must stay alive afterwards.
	[Fact]
	public async Task within_batch_duplicate_id_throws_and_write_loop_survives() {
		var stream = "idem-within-batch-dup";

		await Assert.ThrowsAsync<RpcException>(
			() => _harness.AppendAsync(stream, NoStream, A, A));

		// The write loop is still processing: an append to a different stream succeeds.
		var ok = await _harness.AppendAsync("idem-after-dup", NoStream, A);
		Assert.Equal(AppendResp.ResultOneofCase.Success, ok.ResultCase);
	}

	[Fact]
	public async Task cold_path_writes_index_links_only_for_new_suffix() {
		// A separator-less stream name gets $et- links but no $ce- links, so the only LinkTo rows are the
		// per-event $et- links plus the single $streams creation link — making "were B,C re-linked?" checkable.
		var stream = "idemlinkstream";
		await _harness.AppendAsync(stream, NoStream, A, B, C);
		await _harness.AppendAsync(stream, Any, B, C, D, E);

		// 5 distinct user events => 5 $et- link rows, + 1 "0@idemlinkstream" $streams creation link = 6. If the
		// stripped B,C had been re-linked we would see 8.
		Assert.Equal(6, _harness.CountByType(Constants.EventTypes.LinkTo));
		Assert.DoesNotContain('-', stream); // guards the no-$ce- assumption above
	}

	[Theory]
	[InlineData(NoStream)]
	[InlineData(0)]
	public async Task retry_at_the_original_version_succeeds_without_writing(long expectedVersion) {
		var stream = "idem-retry-pinned";
		if (expectedVersion == 0) {
			await _harness.AppendAsync(stream, NoStream, X);
		}

		await _harness.AppendAsync(stream, expectedVersion, A, B);
		var before = _harness.CountMessages();

		var retry = await _harness.AppendAsync(stream, expectedVersion, A, B);

		Assert.Equal(AppendResp.ResultOneofCase.Success, retry.ResultCase);
		Assert.Equal((ulong)(expectedVersion + 2), retry.Success.CurrentRevision);
		Assert.Equal(before, _harness.CountMessages());
	}

	[Fact]
	public async Task retry_after_a_later_write_reports_its_own_revision() {
		var stream = "idem-retry-overtaken";
		await _harness.AppendAsync(stream, NoStream, A, B);
		await _harness.AppendAsync(stream, 1, C);

		var retry = await _harness.AppendAsync(stream, NoStream, A, B);

		Assert.Equal(AppendResp.ResultOneofCase.Success, retry.ResultCase);
		Assert.Equal(1ul, retry.Success.CurrentRevision);
		// So a caller that builds on it is still told about C.
		Assert.Equal(AppendResp.ResultOneofCase.WrongExpectedVersion,
			(await _harness.AppendAsync(stream, 1, D)).ResultCase);
	}

	[Theory]
	[InlineData(NoStream)]
	[InlineData(Any)]
	public async Task retry_after_other_writes_reports_where_its_own_events_are(long expectedVersion) {
		var stream = "idem-retry-position";
		var original = await _harness.AppendAsync(stream, expectedVersion, A, B);
		var later = await _harness.AppendAsync(stream, 1, C);

		var retry = await _harness.AppendAsync(stream, expectedVersion, A, B);

		Assert.Equal(AppendResp.ResultOneofCase.Success, retry.ResultCase);
		Assert.Equal(1ul, retry.Success.CurrentRevision);
		Assert.Equal(_harness.QueryPosition(stream, 1), retry.Success.Position.CommitPosition);
		Assert.InRange(retry.Success.Position.CommitPosition, 1ul, original.Success.Position.CommitPosition);
		Assert.True(later.Success.Position.CommitPosition > retry.Success.Position.CommitPosition);
	}

	[Fact]
	public async Task retry_of_an_append_that_recreated_a_stream_succeeds_without_writing() {
		var stream = "idem-retry-recreate";
		await _harness.AppendAsync(stream, NoStream, X, A);
		await _harness.DeleteAsync(stream, Any);
		var original = await _harness.AppendAsync(stream, NoStream, B, C);
		await _harness.AppendAsync(stream, 3, D);
		var before = _harness.CountMessages();

		var retry = await _harness.AppendAsync(stream, NoStream, B, C);

		Assert.Equal(AppendResp.ResultOneofCase.Success, retry.ResultCase);
		Assert.Equal(original.Success.CurrentRevision, retry.Success.CurrentRevision);
		Assert.Equal(_harness.QueryPosition(stream, 3), retry.Success.Position.CommitPosition);
		Assert.Equal(before, _harness.CountMessages());
	}

	[Theory]
	[InlineData(A)] // stored before the delete, and not first
	[InlineData(C)] // stored by the recreate, but not first
	[InlineData(D)] // stored after the recreate
	[InlineData(B, D)] // only partly the recreate
	[InlineData(E)] // never stored
	public async Task no_stream_append_to_a_recreated_stream_of_anything_else_is_a_conflict(params int[] labels) {
		var stream = "idem-retry-recreate-conflict";
		await _harness.AppendAsync(stream, NoStream, X, A);
		await _harness.DeleteAsync(stream, Any);
		await _harness.AppendAsync(stream, NoStream, B, C);
		await _harness.AppendAsync(stream, 3, D);

		var response = await _harness.AppendAsync(stream, NoStream, labels);

		Assert.Equal(AppendResp.ResultOneofCase.WrongExpectedVersion, response.ResultCase);
	}

	[Theory]
	[InlineData(false)]
	[InlineData(true)]
	public async Task retry_of_metadata_that_undeleted_its_stream_reports_what_the_original_did(bool pinned) {
		var stream = "idem-retry-undelete";
		await _harness.AppendAsync(stream, NoStream, X);
		await _harness.DeleteAsync(stream, Any);
		var metastream = "$$" + stream;
		var deletedAt = _harness.QueryStreamVersion(metastream);
		var original = await _harness.AppendAsync(metastream, pinned ? deletedAt : Any, A);
		await _harness.AppendAsync(stream, 0, C);

		var retry = await _harness.AppendAsync(metastream, pinned ? deletedAt : Any, A);

		Assert.Equal(AppendResp.ResultOneofCase.Success, retry.ResultCase);
		Assert.Equal((ulong)deletedAt + 2, original.Success.CurrentRevision);
		Assert.Equal(original.Success, retry.Success);
		Assert.Equal(AppendResp.ResultOneofCase.Success,
			(await _harness.AppendAsync(metastream, (long)retry.Success.CurrentRevision, B)).ResultCase);
	}

	[Theory]
	[InlineData(D)] // never stored
	[InlineData(B)] // stored, at another revision
	[InlineData(B, A)] // stored, in another order
	[InlineData(A, D)] // only partly stored
	[InlineData(A, B, C, D)] // runs past the head
	public async Task retry_at_a_past_version_with_anything_else_is_a_conflict(params int[] labels) {
		var stream = "idem-retry-conflict";
		await _harness.AppendAsync(stream, NoStream, A, B, C);

		var response = await _harness.AppendAsync(stream, NoStream, labels);

		Assert.Equal(AppendResp.ResultOneofCase.WrongExpectedVersion, response.ResultCase);
		Assert.Equal(2ul, response.WrongExpectedVersion.CurrentRevision);
		Assert.Equal(new long[] { A, B, C }, (await _harness.ReadStreamAsync(stream)).Select(e => e.IdMsb));
	}

	[Fact]
	public async Task retry_at_the_original_version_after_a_soft_delete_is_not_reported_as_stored() {
		var stream = "idem-retry-deleted";
		await _harness.AppendAsync(stream, NoStream, X);
		await _harness.AppendAsync(stream, 0, A);
		await _harness.DeleteAsync(stream, Any);

		var response = await _harness.AppendAsync(stream, 0, A);

		Assert.Equal(AppendResp.ResultOneofCase.WrongExpectedVersion, response.ResultCase);
	}

	public void Dispose() => _harness.Dispose();
}
