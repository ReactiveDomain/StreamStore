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

	// An over-long CONTENT TYPE is rejected by the store on both engines — SQLite by
	// CHECK (LENGTH(content_type) <= 128), Postgres by the assignment cast into varchar(128) (22001) — and by
	// neither of the two constraints the append path branches on. Reporting it as WrongExpectedVersion would
	// send the client off to reload and retry a write that fails identically every time.
	//
	// Deliberately content_type and not type: streamstore_append_batch inserts type through an EXPLICIT
	// `t.type::varchar(128)` cast, and an explicit cast to varchar(n) truncates silently in PostgreSQL instead
	// of raising. content_type has no such cast, so it is the one over-long field both engines actually reject.
	[Fact]
	public async Task store_rejection_that_is_not_a_conflict_is_not_reported_as_wrong_expected_version() {
		var stream = "constraint-check-violation";
		await _harness.AppendAsync(stream, NoStream, A);

		var ex = await Assert.ThrowsAsync<RpcException>(() =>
			_harness.AppendRawAsync(stream, Any, "user-event", new string('c', 200), [0x01]));

		Assert.DoesNotContain("WrongExpectedVersion", ex.Status.Detail);
		Assert.Contains("rejected the write", ex.Status.Detail);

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
