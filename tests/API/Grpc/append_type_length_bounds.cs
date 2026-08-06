using Grpc.Core;
using ReactiveDomain.StreamStore.Streams;

namespace ReactiveDomain.StreamStore;

// messages.type and messages.content_type are bounded at Constants.Limits.Max*Length in every engine schema.
// The bound is enforced at the append edge so the client gets InvalidArgument; the columns are the backstop.
//
// These exist because the bound used to be enforced NOWHERE for type on PostgreSQL:
// streamstore_append_batch inserted it through an explicit `t.type::varchar(128)` cast, and an explicit cast to
// varchar(n) truncates silently rather than raising 22001. An over-long event type was therefore quietly
// shortened and stored — a permanently wrong fact in an append-only store (events are immutable, so it could
// not be repaired in place), which also desynchronised the event from the $et- stream its link rows were
// written under, and from the server-side $all filters that match on the type column.
//
// The round-trip assertions below are the ones that actually pin the fix: rejection alone would still pass if
// some future change re-introduced a coercion, so we also assert that a value AT the limit survives byte-exact.
[Trait("Category", "Idempotency")]
public sealed class append_type_length_bounds : IDisposable {
	private const long Any = -2;
	private const long NoStream = -1;

	private readonly InProcessStreamsHarness _harness = new();

	[Fact]
	public async Task over_long_event_type_is_rejected_with_invalid_argument() {
		var before = _harness.CountMessages();

		var ex = await Assert.ThrowsAsync<RpcException>(() => _harness.AppendRawAsync(
			"type-too-long", NoStream,
			new string('t', Constants.Limits.MaxTypeLength + 1), "application/json", [0x01]));

		Assert.Equal(StatusCode.InvalidArgument, ex.StatusCode);
		Assert.Contains(Constants.Metadata.Type, ex.Status.Detail);

		// Rejected at the edge, before the write loop: nothing was written.
		Assert.Equal(before, _harness.CountMessages());
	}

	[Fact]
	public async Task over_long_content_type_is_rejected_with_invalid_argument() {
		var before = _harness.CountMessages();

		var ex = await Assert.ThrowsAsync<RpcException>(() => _harness.AppendRawAsync(
			"content-type-too-long", NoStream,
			"user-event", new string('c', Constants.Limits.MaxContentTypeLength + 1), [0x01]));

		Assert.Equal(StatusCode.InvalidArgument, ex.StatusCode);
		Assert.Contains(Constants.Metadata.ContentType, ex.Status.Detail);
		Assert.Equal(before, _harness.CountMessages());
	}

	// The regression that matters: a type of EXACTLY the limit is legal and must round-trip byte-identical.
	// Under the old explicit varchar cast an over-limit type came back silently shortened; this pins that
	// nothing on the write path shortens a legal value either.
	[Fact]
	public async Task event_type_at_the_limit_round_trips_byte_identical() {
		var stream = "type-at-limit";
		var boundaryType = new string('t', Constants.Limits.MaxTypeLength);

		var response = await _harness.AppendRawAsync(stream, NoStream, boundaryType, "application/json", [0x01]);
		Assert.Equal(AppendResp.ResultOneofCase.Success, response.ResultCase);

		var events = await _harness.ReadStreamAsync(stream);
		var stored = Assert.Single(events);
		Assert.Equal(boundaryType, stored.Type);
		Assert.Equal(Constants.Limits.MaxTypeLength, stored.Type.Length);
	}

	[Fact]
	public async Task content_type_at_the_limit_round_trips_byte_identical() {
		var stream = "content-type-at-limit";
		var boundaryContentType = new string('c', Constants.Limits.MaxContentTypeLength);

		var response = await _harness.AppendRawAsync(stream, Any, "user-event", boundaryContentType, [0x01]);
		Assert.Equal(AppendResp.ResultOneofCase.Success, response.ResultCase);

		var events = await _harness.ReadStreamAsync(stream);
		var stored = Assert.Single(events);
		Assert.Equal(boundaryContentType, stored.ContentType);
	}

	public void Dispose() => _harness.Dispose();
}
