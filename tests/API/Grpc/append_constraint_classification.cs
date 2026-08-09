using Grpc.Core;
using ReactiveDomain.StreamStore.Streams;

namespace ReactiveDomain.StreamStore;

// The append path branches on WHICH constraint fired: a (stream_id_internal, stream_version) clash is an
// expected-version conflict, a (stream_id_internal, event_id) clash is an idempotent re-send that routes to
// RetryAppendStrippingIdempotentEvents, and everything else — CHECK, NOT NULL, foreign key, the position
// primary key, an over-long type — is neither. These tests pin that a non-OCC rejection is not dressed up as
// WrongExpectedVersion, and that the retry no longer discards the caller's expected version.
//
// This matters beyond error text: the idempotency retry works by ROLLING THE TRANSACTION BACK and
// re-appending a stripped batch. Routing a CHECK or foreign-key failure into it re-runs a write that can
// never succeed, and under the planned multi-stream batch (docs/batch-append-plan.md) that rollback would
// discard every other stream's work sharing the transaction. Engine-level discrimination is pinned
// separately in sqlite_constraint_classification (SQLite reports every constraint as one error code).
[Trait("Category", "Idempotency")]
public sealed class append_constraint_classification : IDisposable {
	private const int A = 1, B = 2, D = 4;
	private const long Any = -2;
	private const long NoStream = -1;

	private readonly InProcessStreamsHarness _harness = new();

	// An over-long CONTENT TYPE is a rejection that is neither of the two constraints the append path branches
	// on. Reporting it as WrongExpectedVersion would send the client off to reload and retry a write that fails
	// identically every time.
	//
	// This test was written when the bound was enforced only by the messages table, so the rejection surfaced
	// from the store at commit. #29 moved the gate to the append edge (Constants.Limits, validated in
	// Streams.Append) precisely so no engine gets the chance to coerce an over-long value into range, which
	// makes the column a backstop the public append API can no longer reach. The end-to-end property asserted
	// here is unchanged and is what matters — a non-conflict rejection is refused cleanly, is never dressed up
	// as a version conflict, and leaves the writer healthy — only the layer that refuses it has moved, so the
	// assertion now names the edge's InvalidArgument instead of the store's commit-time fault.
	//
	// The store-layer classification itself is still exercised directly, against the real schema and below the
	// edge validator, by sqlite_constraint_classification: it injects SQL straight into the messages table, so
	// an over-long type and a duplicate position still reach the engine and are both asserted to be neither
	// constraint. That is now the only coverage of the "neither" branch — postgres_constraint_routing pins the
	// version-conflict and duplicate-event-id branches only.
	[Fact]
	public async Task rejection_that_is_not_a_conflict_is_not_reported_as_wrong_expected_version() {
		var stream = "constraint-check-violation";
		await _harness.AppendAsync(stream, NoStream, A);

		var ex = await Assert.ThrowsAsync<RpcException>(() =>
			_harness.AppendRawAsync(stream, Any, "user-event", new string('c', 200), [0x01]));

		Assert.DoesNotContain("WrongExpectedVersion", ex.Status.Detail);
		Assert.Equal(StatusCode.InvalidArgument, ex.StatusCode);
		Assert.Contains(Constants.Metadata.ContentType, ex.Status.Detail);

		// The failed append left nothing behind, and the write loop is still serving.
		Assert.Equal(new long[] { A }, (await _harness.ReadStreamAsync(stream)).Select(e => e.IdMsb));
		var ok = await _harness.AppendAsync(stream, Any, B);
		Assert.Equal(AppendResp.ResultOneofCase.Success, ok.ResultCase);
	}

	// The idempotency retry strips already-stored events and re-appends the remainder. It used to re-append
	// with Any, which discards the caller's optimistic-concurrency check outright — and because
	// VersionSatisfied(Any) is unconditionally true, it also disabled the DB-reconcile fallback, so the writer
	// never reconciled against real state. A caller that pinned a concrete revision must still be told no.
	[Fact]
	public async Task concrete_expected_version_survives_the_idempotency_retry() {
		var stream = "constraint-occ-preserved";
		await _harness.AppendAsync(stream, NoStream, A, B);

		// Stream is at revision 1. The caller pins 1 and re-sends A — stored back at revision 0, so NOT a tail
		// duplicate — followed by a new event. That is a genuine conflict, not an idempotent re-send.
		var response = await _harness.AppendAsync(stream, 1, A, D);

		Assert.Equal(AppendResp.ResultOneofCase.WrongExpectedVersion, response.ResultCase);
		Assert.Equal(1ul, response.WrongExpectedVersion.CurrentRevision);
		// Reported against the version the CALLER pinned, not the shifted one the retry ran with.
		Assert.Equal(1ul, response.WrongExpectedVersion.ExpectedRevision);

		// Nothing was written at a revision the caller never agreed to.
		Assert.Equal(new long[] { A, B }, (await _harness.ReadStreamAsync(stream)).Select(e => e.IdMsb));
	}

	// Any carries no revision to shift, so tail-overlap idempotency is unchanged.
	[Fact]
	public async Task any_expected_version_still_appends_only_the_new_suffix() {
		var stream = "constraint-any-suffix";
		await _harness.AppendAsync(stream, NoStream, A, B);

		var response = await _harness.AppendAsync(stream, Any, A, B, D);

		Assert.Equal(AppendResp.ResultOneofCase.Success, response.ResultCase);
		Assert.Equal(2ul, response.Success.CurrentRevision);
		Assert.Equal(new long[] { A, B, D }, (await _harness.ReadStreamAsync(stream)).Select(e => e.IdMsb));
	}

	public void Dispose() => _harness.Dispose();
}
