using System.Text;
using Grpc.Core;
using KurrentDB.Client;

namespace PowerModels.Persistence;

// Comment #2 from James's review: "fully map and validate custom link-to at creation."
//
// StreamStore resolves a user-authored $> link ({revision}@{target}) to the target event's global position at
// APPEND time (so reads use the materialized self-join, not the per-row ResolveLink fallback) and REJECTS
// dangling/malformed links up front. This is a deliberate divergence from KurrentDB, which writes links
// permissively and resolves them lazily — so these tests pin StreamStore's stricter, trust-first contract.
[Trait("Category", "Network")]
public class custom_link_to_validation : IClassFixture<custom_link_to_validation.Fixture> {
	private readonly Fixture _fixture;

	public custom_link_to_validation(Fixture fixture) => _fixture = fixture;

	private static EventData Link(string payload) =>
		new(Uuid.NewUuid(), SystemEventTypes.LinkTo, Encoding.UTF8.GetBytes(payload),
			Array.Empty<byte>(), Constants.Metadata.ContentTypes.ApplicationOctetStream);

	private ValueTask<ResolvedEvent[]> ReadResolved(string stream) =>
		_fixture.Client.ReadStreamAsync(Direction.Forwards, stream, StreamPosition.Start, resolveLinkTos: true)
			.ToArrayAsync();

	[Fact]
	public async Task resolves_link_to_an_existing_target_event() {
		var source = _fixture.GetStreamName() + "-src";
		await _fixture.Client.AppendToStreamAsync(source, StreamState.NoStream, _fixture.CreateTestEvents(3));

		var linkStream = _fixture.GetStreamName() + "-link";
		await _fixture.Client.AppendToStreamAsync(linkStream, StreamState.NoStream, [Link($"1@{source}")]);

		var events = await ReadResolved(linkStream);

		var resolved = Assert.Single(events);
		Assert.True(resolved.IsResolved);
		Assert.Equal(SystemEventTypes.LinkTo, resolved.OriginalEvent.EventType);
		Assert.NotNull(resolved.Event);
		Assert.Equal(source, resolved.Event.EventStreamId);
		Assert.Equal(new StreamPosition(1), resolved.Event.EventNumber);
	}

	[Fact]
	public async Task resolves_link_to_an_earlier_event_in_the_same_append_batch() {
		// The target and the link are written in ONE atomic append: the target's row is not committed yet, so this
		// exercises the same-batch resolution path (currentStreamBatchPositions), not a DB lookup.
		var stream = _fixture.GetStreamName();
		var first = _fixture.CreateTestEvents(1).Single();
		await _fixture.Client.AppendToStreamAsync(stream, StreamState.NoStream, [first, Link($"0@{stream}")]);

		var events = await ReadResolved(stream);

		Assert.Equal(2, events.Length);
		var link = events[1];
		Assert.True(link.IsResolved);
		Assert.Equal(SystemEventTypes.LinkTo, link.OriginalEvent.EventType);
		Assert.Equal(new StreamPosition(0), link.Event.EventNumber);
		Assert.Equal(first.EventId, link.Event.EventId);
	}

	[Fact]
	public async Task rejects_a_link_to_a_stream_that_does_not_exist() {
		var linkStream = _fixture.GetStreamName();

		var ex = await Assert.ThrowsAsync<RpcException>(() => _fixture.Client
			.AppendToStreamAsync(linkStream, StreamState.NoStream, [Link($"0@no-such-stream-{Guid.NewGuid():N}")]));

		Assert.Equal(StatusCode.InvalidArgument, ex.StatusCode);
	}

	[Fact]
	public async Task rejects_a_link_to_a_revision_past_the_target_end() {
		var source = _fixture.GetStreamName() + "-src";
		await _fixture.Client.AppendToStreamAsync(source, StreamState.NoStream, _fixture.CreateTestEvents(2));

		var linkStream = _fixture.GetStreamName() + "-link";
		var ex = await Assert.ThrowsAsync<RpcException>(() => _fixture.Client
			.AppendToStreamAsync(linkStream, StreamState.NoStream, [Link($"99@{source}")]));

		Assert.Equal(StatusCode.InvalidArgument, ex.StatusCode);
	}

	[Fact]
	public async Task rejects_a_malformed_payload_with_no_separator() {
		var linkStream = _fixture.GetStreamName();

		var ex = await Assert.ThrowsAsync<RpcException>(() => _fixture.Client
			.AppendToStreamAsync(linkStream, StreamState.NoStream, [Link("not-a-valid-link")]));

		Assert.Equal(StatusCode.InvalidArgument, ex.StatusCode);
	}

	[Fact]
	public async Task rejects_a_malformed_payload_with_a_nonnumeric_revision() {
		var source = _fixture.GetStreamName() + "-src";
		await _fixture.Client.AppendToStreamAsync(source, StreamState.NoStream, _fixture.CreateTestEvents(1));

		var linkStream = _fixture.GetStreamName() + "-link";
		var ex = await Assert.ThrowsAsync<RpcException>(() => _fixture.Client
			.AppendToStreamAsync(linkStream, StreamState.NoStream, [Link($"x@{source}")]));

		Assert.Equal(StatusCode.InvalidArgument, ex.StatusCode);
	}

	[Fact]
	public async Task a_rejected_dangling_link_leaves_no_partial_state() {
		// Trust property: a rejected append must roll back fully — the link stream must not come into existence.
		var linkStream = _fixture.GetStreamName();

		await Assert.ThrowsAsync<RpcException>(() => _fixture.Client
			.AppendToStreamAsync(linkStream, StreamState.NoStream, [Link($"0@no-such-stream-{Guid.NewGuid():N}")]));

		await Assert.ThrowsAsync<StreamNotFoundException>(() => _fixture.Client
			.ReadStreamAsync(Direction.Forwards, linkStream, StreamPosition.Start).ToArrayAsync().AsTask());
	}

	[Fact]
	public async Task a_valid_link_can_still_be_written_after_a_rejected_one() {
		// The writer must survive a rejected append (the rollback releases the transaction cleanly) and keep serving.
		var source = _fixture.GetStreamName() + "-src";
		await _fixture.Client.AppendToStreamAsync(source, StreamState.NoStream, _fixture.CreateTestEvents(1));

		var linkStream = _fixture.GetStreamName() + "-link";
		await Assert.ThrowsAsync<RpcException>(() => _fixture.Client
			.AppendToStreamAsync(linkStream, StreamState.NoStream, [Link($"0@no-such-stream-{Guid.NewGuid():N}")]));

		await _fixture.Client.AppendToStreamAsync(linkStream, StreamState.NoStream, [Link($"0@{source}")]);

		var resolved = Assert.Single(await ReadResolved(linkStream));
		Assert.True(resolved.IsResolved);
		Assert.Equal(source, resolved.Event.EventStreamId);
	}

	[Fact]
	public async Task rejects_a_link_to_a_soft_deleted_target() {
		var source = _fixture.GetStreamName() + "-src";
		await _fixture.Client.AppendToStreamAsync(source, StreamState.NoStream, _fixture.CreateTestEvents(1));
		await _fixture.Client.DeleteAsync(source, StreamState.Any); // soft delete

		var linkStream = _fixture.GetStreamName() + "-link";
		var ex = await Assert.ThrowsAsync<RpcException>(() => _fixture.Client
			.AppendToStreamAsync(linkStream, StreamState.NoStream, [Link($"0@{source}")]));

		Assert.Equal(StatusCode.InvalidArgument, ex.StatusCode);
	}

	[Fact]
	public async Task rejects_a_link_to_a_hard_deleted_target() {
		var source = _fixture.GetStreamName() + "-src";
		await _fixture.Client.AppendToStreamAsync(source, StreamState.NoStream, _fixture.CreateTestEvents(1));
		await _fixture.Client.TombstoneAsync(source, StreamState.Any); // hard delete

		var linkStream = _fixture.GetStreamName() + "-link";
		var ex = await Assert.ThrowsAsync<RpcException>(() => _fixture.Client
			.AppendToStreamAsync(linkStream, StreamState.NoStream, [Link($"0@{source}")]));

		Assert.Equal(StatusCode.InvalidArgument, ex.StatusCode);
	}

	[Fact]
	public async Task allows_a_link_whose_target_is_deleted_only_after_the_link_is_written() {
		// The contract boundary: a target Active at creation time resolves; if it is deleted later the link simply
		// reads as unresolved (visibility), it is NOT rejected retroactively. (Mirrors read_events_linked_to_deleted_stream.)
		var source = _fixture.GetStreamName() + "-src";
		await _fixture.Client.AppendToStreamAsync(source, StreamState.NoStream, _fixture.CreateTestEvents(1));

		var linkStream = _fixture.GetStreamName() + "-link";
		await _fixture.Client.AppendToStreamAsync(linkStream, StreamState.NoStream, [Link($"0@{source}")]);

		await _fixture.Client.DeleteAsync(source, StreamState.Any); // delete AFTER the link exists

		var resolved = Assert.Single(await ReadResolved(linkStream));
		Assert.False(resolved.IsResolved);          // target now hidden
		Assert.Null(resolved.Event);
		Assert.NotNull(resolved.OriginalEvent);     // the link event itself is still there
	}

	public class Fixture : ESDBClientFixture {
		protected override Task Given() => Task.CompletedTask;
		protected override Task When() => Task.CompletedTask;
	}
}
