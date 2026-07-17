using System.Text;
using Grpc.Core;
using KurrentDB.Client;

namespace ReactiveDomain.StreamStore;

// Behaviours unlocked by modelling stream lifecycle as explicit state (soft_deleted column + $streams feed)
// instead of the ESDB $tb=MaxValue sentinel: truncation and deletion no longer alias, soft delete preserves
// metadata, and every transition is recorded in the $streams system feed.
[Trait("Category", "Network")]
public class stream_lifecycle_state : IClassFixture<stream_lifecycle_state.Fixture> {
	private readonly Fixture _fixture;

	public stream_lifecycle_state(Fixture fixture) => _fixture = fixture;

	[Trait("KurrentDb", "Divergent")]
	[Fact]
	public async Task truncate_before_max_value_is_truncation_not_deletion() {
		var stream = _fixture.GetStreamName();
		await _fixture.Client.AppendToStreamAsync(stream, StreamState.NoStream, _fixture.CreateTestEvents(3));

		// $tb = MaxValue is an extreme truncation that hides every event — NOT a soft delete.
		await _fixture.Client.SetStreamMetadataAsync(stream, StreamState.Any,
			new StreamMetadata(truncateBefore: new StreamPosition(long.MaxValue)));

		// The stream still exists: a forward read is an empty success, not StreamNotFound.
		var events = await _fixture.Client.ReadStreamAsync(Direction.Forwards, stream, StreamPosition.Start)
			.ToArrayAsync();
		Assert.Empty(events);

		// And the metadata reads back as a truncation (a recorded $tb) — the stream is not reported as deleted.
		var metadata = await _fixture.Client.GetStreamMetadataAsync(stream);
		Assert.NotNull(metadata.Metadata.TruncateBefore);
	}

	[Trait("KurrentDb", "Divergent")]
	[Fact]
	public async Task soft_delete_preserves_custom_metadata() {
		var stream = _fixture.GetStreamName();
		await _fixture.Client.AppendToStreamAsync(stream, StreamState.NoStream, _fixture.CreateTestEvents(2));
		var meta = new StreamMetadata(maxCount: 50, acl: new StreamAcl(deleteRole: "some-role"));
		await _fixture.Client.SetStreamMetadataAsync(stream, StreamState.NoStream, meta);

		await _fixture.Client.DeleteAsync(stream, StreamState.StreamRevision(1));

		// Soft-deleted: reads as not found ...
		await Assert.ThrowsAsync<StreamNotFoundException>(() => _fixture.Client
			.ReadStreamAsync(Direction.Forwards, stream, StreamPosition.Start).ToArrayAsync().AsTask());

		// ... but the metadata survives intact (it was NOT clobbered by a $tb=MaxValue marker).
		var metadata = await _fixture.Client.GetStreamMetadataAsync(stream);
		Assert.Equal(meta, metadata.Metadata);
		Assert.Null(metadata.Metadata.TruncateBefore);
	}

	[Trait("KurrentDb", "Divergent")]
	[Fact]
	public async Task full_lifecycle_created_softdelete_recreate_truncate_softdelete_harddelete() {
		var stream = _fixture.GetStreamName();

		// created
		await _fixture.Client.AppendToStreamAsync(stream, StreamState.NoStream, _fixture.CreateTestEvents(2));
		Assert.Equal(2, (await Read(stream)).Length);

		// soft delete
		await _fixture.Client.DeleteAsync(stream, StreamState.StreamRevision(1));
		await Assert.ThrowsAsync<StreamNotFoundException>(() => Read(stream).AsTask());

		// written to (un-delete): the data was never removed, so the two pre-delete events are RESTORED alongside
		// the two new ones (revisions 2,3) — four visible, no forced truncate floor.
		await _fixture.Client.AppendToStreamAsync(stream, StreamState.Any, _fixture.CreateTestEvents(2));
		Assert.Equal(4, (await Read(stream)).Length);

		// truncated (a real truncation, not a deletion): $tb = 3 leaves only revision 3
		await _fixture.Client.SetStreamMetadataAsync(stream, StreamState.Any,
			new StreamMetadata(truncateBefore: new StreamPosition(3)));
		Assert.Single(await Read(stream));

		// soft delete again — the truncation metadata survives
		await _fixture.Client.DeleteAsync(stream, StreamState.Any);
		await Assert.ThrowsAsync<StreamNotFoundException>(() => Read(stream).AsTask());
		var metadata = await _fixture.Client.GetStreamMetadataAsync(stream);
		Assert.Equal(new StreamPosition(3), metadata.Metadata.TruncateBefore);

		// hard delete — permanent, distinct from soft delete
		await _fixture.Client.TombstoneAsync(stream, StreamState.Any);
		await Assert.ThrowsAsync<StreamDeletedException>(() => Read(stream).AsTask());
	}

	[Fact]
	public async Task streams_index_records_stream_creation() {
		var stream = _fixture.GetStreamName();
		await _fixture.Client.AppendToStreamAsync(stream, StreamState.NoStream, _fixture.CreateTestEvents(2));

		// $streams is the stream-enumeration index: exactly one "0@<stream>" $> link is emitted when the stream
		// is created (on event 0), mirroring ESDB's IndexStreams projection.
		var entries = await ReadStreamsIndexUntilLinked(stream, resolveLinkTos: false);

		Assert.Single(entries, e => e.OriginalEvent.EventType == Constants.EventTypes.LinkTo
			&& Encoding.UTF8.GetString(e.OriginalEvent.Data.ToArray()) == $"0@{stream}");
	}

	[Fact]
	public async Task streams_index_link_resolves_to_stream_creation_event() {
		var stream = _fixture.GetStreamName();
		await _fixture.Client.AppendToStreamAsync(stream, StreamState.NoStream, _fixture.CreateTestEvents(2));

		var resolved = (await ReadStreamsIndexUntilLinked(stream, resolveLinkTos: true))
			.Where(e => Encoding.UTF8.GetString(e.OriginalEvent.Data.ToArray()) == $"0@{stream}")
			.ToArray();

		var entry = Assert.Single(resolved);
		Assert.NotNull(entry.Event); // link resolved to the target
		Assert.Equal(stream, entry.Event.EventStreamId);
		Assert.Equal(new StreamPosition(0), entry.Event.EventNumber);
	}

	[Trait("KurrentDb", "Divergent")]
	[Fact]
	public async Task metastream_records_explicit_lifecycle_transition_events() {
		var stream = _fixture.GetStreamName();
		var metastream = SystemStreams.MetastreamOf(stream);

		await _fixture.Client.AppendToStreamAsync(stream, StreamState.NoStream, _fixture.CreateTestEvents(2));
		await _fixture.Client.SetStreamMetadataAsync(stream, StreamState.NoStream, new StreamMetadata(maxCount: 100));
		await _fixture.Client.DeleteAsync(stream, StreamState.StreamRevision(1));            // soft delete
		await _fixture.Client.AppendToStreamAsync(stream, StreamState.Any, _fixture.CreateTestEvents(1)); // undelete

		// The metastream is an additive, labelled history of the lifecycle in the EXACT order the transitions
		// happened: $metadata (the SetStreamMetadata), then $streamSoftDeleted (the Delete), then $streamUndeleted
		// (the recreate append). Assert the full ordered sequence — not mere membership — so a duplicated,
		// missing, or reordered transition event fails the test.
		var types = (await _fixture.Client.ReadStreamAsync(Direction.Forwards, metastream, StreamPosition.Start)
			.ToArrayAsync()).Select(e => e.Event.EventType).ToArray();
		Assert.Equal(new[] {
			Constants.EventTypes.StreamMetadata,
			Constants.EventTypes.StreamSoftDeleted,
			Constants.EventTypes.StreamUndeleted
		}, types);

		// Each transition event carries the metadata as its data, so the custom metadata survives the round-trip.
		var metadata = await _fixture.Client.GetStreamMetadataAsync(stream);
		Assert.Equal(100, metadata.Metadata.MaxCount);
	}

	[Trait("KurrentDb", "Divergent")]
	[Fact]
	public async Task hard_delete_records_marker_in_readable_but_not_writeable_metastream() {
		var stream = _fixture.GetStreamName();
		var metastream = SystemStreams.MetastreamOf(stream);
		await _fixture.Client.AppendToStreamAsync(stream, StreamState.NoStream, _fixture.CreateTestEvents(1));
		await _fixture.Client.TombstoneAsync(stream, StreamState.Any);

		// The metastream stays readable and records the explicit $streamHardDeleted transition.
		var types = (await _fixture.Client.ReadStreamAsync(Direction.Forwards, metastream, StreamPosition.Start)
			.ToArrayAsync()).Select(e => e.Event.EventType).ToArray();
		Assert.Contains(Constants.EventTypes.StreamHardDeleted, types);

		// ... but it is not writeable.
		await Assert.ThrowsAsync<StreamDeletedException>(() =>
			_fixture.Client.SetStreamMetadataAsync(stream, StreamState.Any, new StreamMetadata(maxCount: 5)));
	}

	[Trait("KurrentDb", "Divergent")]
	[Fact]
	public async Task soft_deleting_an_already_soft_deleted_stream_is_idempotent() {
		var stream = _fixture.GetStreamName();
		var metastream = SystemStreams.MetastreamOf(stream);
		await _fixture.Client.AppendToStreamAsync(stream, StreamState.NoStream, _fixture.CreateTestEvents(2));

		await _fixture.Client.DeleteAsync(stream, StreamState.Any);
		// A second delete must not throw and must not append another transition event.
		await _fixture.Client.DeleteAsync(stream, StreamState.Any);

		await Assert.ThrowsAsync<StreamNotFoundException>(() => Read(stream).AsTask());

		// Exactly one $streamSoftDeleted in the metastream — the second delete was a no-op, not metastream spam.
		var softDeletes = (await _fixture.Client
				.ReadStreamAsync(Direction.Forwards, metastream, StreamPosition.Start).ToArrayAsync())
			.Count(e => e.Event.EventType == Constants.EventTypes.StreamSoftDeleted);
		Assert.Equal(1, softDeletes);
	}

	[Trait("KurrentDb", "Divergent")]
	[Fact]
	public async Task appending_to_a_soft_deleted_stream_preserves_max_count() {
		var stream = _fixture.GetStreamName();
		await _fixture.Client.AppendToStreamAsync(stream, StreamState.NoStream, _fixture.CreateTestEvents(2));
		await _fixture.Client.SetStreamMetadataAsync(stream, StreamState.Any, new StreamMetadata(maxCount: 100));

		await _fixture.Client.DeleteAsync(stream, StreamState.Any); // soft delete

		// Un-delete by writing a new event. The append/recreate path must NOT alter $maxCount — it restores the
		// preserved metadata as-is.
		await _fixture.Client.AppendToStreamAsync(stream, StreamState.Any, _fixture.CreateTestEvents(1));

		var metadata = await _fixture.Client.GetStreamMetadataAsync(stream);
		Assert.Equal(100, metadata.Metadata.MaxCount);
	}

	[Fact]
	public async Task backward_read_of_a_soft_deleted_stream_is_not_found() {
		var stream = _fixture.GetStreamName();
		await _fixture.Client.AppendToStreamAsync(stream, StreamState.NoStream, _fixture.CreateTestEvents(2));
		await _fixture.Client.DeleteAsync(stream, StreamState.Any);

		await Assert.ThrowsAsync<StreamNotFoundException>(() => _fixture.Client
			.ReadStreamAsync(Direction.Backwards, stream, StreamPosition.End).ToArrayAsync().AsTask());
	}

	[Fact]
	public async Task backward_read_of_a_hard_deleted_stream_throws_stream_deleted() {
		var stream = _fixture.GetStreamName();
		await _fixture.Client.AppendToStreamAsync(stream, StreamState.NoStream, _fixture.CreateTestEvents(2));
		await _fixture.Client.TombstoneAsync(stream, StreamState.Any);

		await Assert.ThrowsAsync<StreamDeletedException>(() => _fixture.Client
			.ReadStreamAsync(Direction.Backwards, stream, StreamPosition.End).ToArrayAsync().AsTask());
	}

	[Trait("KurrentDb", "Divergent")]
	[Fact]
	public async Task backward_read_of_a_fully_trimmed_active_stream_is_empty_success() {
		var stream = _fixture.GetStreamName();
		await _fixture.Client.AppendToStreamAsync(stream, StreamState.NoStream, _fixture.CreateTestEvents(3));
		// $tb past the end hides every event, but the stream is still Active — a backward read is an empty
		// success (empty enumerable), NOT a StreamNotFound throw.
		await _fixture.Client.SetStreamMetadataAsync(stream, StreamState.Any,
			new StreamMetadata(truncateBefore: new StreamPosition(long.MaxValue)));

		var events = await _fixture.Client
			.ReadStreamAsync(Direction.Backwards, stream, StreamPosition.End).ToArrayAsync();
		Assert.Empty(events);
	}

	[Trait("KurrentDb", "Divergent")]
	[Fact]
	public async Task double_soft_delete_is_idempotent_even_with_a_mismatched_expected_version() {
		var stream = _fixture.GetStreamName();
		await _fixture.Client.AppendToStreamAsync(stream, StreamState.NoStream, _fixture.CreateTestEvents(2));
		await _fixture.Client.DeleteAsync(stream, StreamState.Any);

		// Authoritative behaviour: the stream IS already deleted, so a second delete is a SUCCESS even with a
		// deliberately wrong expected version. Returning WrongExpectedVersion would falsely imply it wasn't deleted.
		// (The idempotency check intentionally precedes the expected-version check in DeleteStreamInternal.)
		await _fixture.Client.DeleteAsync(stream, StreamState.StreamRevision(99));

		await Assert.ThrowsAsync<StreamNotFoundException>(() => Read(stream).AsTask());
	}

	[Trait("KurrentDb", "Divergent")]
	[Fact]
	public async Task deleting_a_metadata_stream_directly_is_rejected() {
		var stream = _fixture.GetStreamName();
		await _fixture.Client.AppendToStreamAsync(stream, StreamState.NoStream, _fixture.CreateTestEvents(1));
		await _fixture.Client.SetStreamMetadataAsync(stream, StreamState.Any, new StreamMetadata(maxCount: 5));
		var metastream = SystemStreams.MetastreamOf(stream);

		// Metadata streams are governed by their owning stream's lifecycle — they cannot be deleted on their own.
		var del = await Assert.ThrowsAsync<RpcException>(() => _fixture.Client.DeleteAsync(metastream, StreamState.Any));
		Assert.Equal(StatusCode.InvalidArgument, del.StatusCode);

		var tomb = await Assert.ThrowsAsync<RpcException>(() =>
			_fixture.Client.TombstoneAsync(metastream, StreamState.Any));
		Assert.Equal(StatusCode.InvalidArgument, tomb.StatusCode);
	}

	[Trait("KurrentDb", "Divergent")]
	[Fact]
	public async Task deleting_or_tombstoning_a_system_stream_is_rejected() {
		var eventType = $"sys{Guid.NewGuid():N}";
		var stream = _fixture.GetStreamName();
		await _fixture.Client.AppendToStreamAsync(stream, StreamState.NoStream,
			_fixture.CreateTestEvents(2, type: eventType));

		// System streams ($et-/$ce-/$streams/...) are server-managed indexes exempt from lifecycle state; a
		// soft delete would split-brain reads vs link resolution and a tombstone would permanently corrupt the
		// index while writes continue into it. Both are rejected outright.
		foreach (var systemStream in new[] { $"$et-{eventType}", "$streams" }) {
			var del = await Assert.ThrowsAsync<RpcException>(() =>
				_fixture.Client.DeleteAsync(systemStream, StreamState.Any));
			Assert.Equal(StatusCode.FailedPrecondition, del.StatusCode);

			var tomb = await Assert.ThrowsAsync<RpcException>(() =>
				_fixture.Client.TombstoneAsync(systemStream, StreamState.Any));
			Assert.Equal(StatusCode.FailedPrecondition, tomb.StatusCode);
		}

		// The index stayed fully readable...
		var etEvents = await _fixture.Client
			.ReadStreamAsync(Direction.Forwards, $"$et-{eventType}", StreamPosition.Start, resolveLinkTos: true)
			.ToArrayAsync();
		Assert.Equal(2, etEvents.Length);

		// ...and index writes continue: a new stream of the same type still lands in the $et index.
		var second = stream + "-second";
		await _fixture.Client.AppendToStreamAsync(second, StreamState.NoStream,
			_fixture.CreateTestEvents(1, type: eventType));
		var etAfter = await _fixture.Client
			.ReadStreamAsync(Direction.Forwards, $"$et-{eventType}", StreamPosition.Start, resolveLinkTos: true)
			.ToArrayAsync();
		Assert.Equal(3, etAfter.Length);
	}

	[Trait("KurrentDb", "Divergent")]
	[Fact]
	public async Task undelete_restores_events_to_the_event_type_projection() {
		var eventType = $"ut{Guid.NewGuid():N}";
		var stream = _fixture.GetStreamName() + "-restore";
		await _fixture.Client.AppendToStreamAsync(stream, StreamState.NoStream,
			_fixture.CreateTestEvents(2, type: eventType));
		await _fixture.Client.DeleteAsync(stream, StreamState.Any);                       // soft delete
		await _fixture.Client.AppendToStreamAsync(stream, StreamState.Any,
			_fixture.CreateTestEvents(1, type: eventType));                               // un-delete (restore)

		// Restoring on un-delete is consistent across reads AND projections: the $et-<type> index resolves all three
		// events (the two restored pre-delete events plus the new one) back to the now-Active stream — they are not
		// hidden behind a truncate floor. (Deliberate divergence from KurrentDB, where recreate would hide the old two.)
		var byType = await _fixture.Client
			.ReadStreamAsync(Direction.Forwards, $"$et-{eventType}", StreamPosition.Start, resolveLinkTos: true)
			.Where(e => e.Event.EventStreamId == stream)
			.ToArrayAsync();

		Assert.Equal(3, byType.Length);
		Assert.All(byType, e => Assert.True(e.IsResolved));
	}

	private ValueTask<ResolvedEvent[]> Read(string stream) =>
		_fixture.Client.ReadStreamAsync(Direction.Forwards, stream, StreamPosition.Start).ToArrayAsync();

	// Reads the $streams index until the stream's "0@<stream>" creation link appears. StreamStore writes
	// the link synchronously during the append (found on the first read); KurrentDB's IndexStreams
	// projection is asynchronous, so the link lands shortly after the append acknowledges — poll for it.
	private async Task<ResolvedEvent[]> ReadStreamsIndexUntilLinked(string stream, bool resolveLinkTos) {
		for (var attempt = 0; attempt < 50; attempt++) {
			var read = _fixture.Client.ReadStreamAsync(Direction.Forwards, Constants.Streams.StreamsIndex,
				StreamPosition.Start, resolveLinkTos: resolveLinkTos);
			if (await read.ReadState == ReadState.Ok) {
				var events = await read.ToArrayAsync();
				if (events.Any(e => Encoding.UTF8.GetString(e.OriginalEvent.Data.ToArray()) == $"0@{stream}")) {
					return events;
				}
			}

			await Task.Delay(100);
		}

		return [];
	}

	public class Fixture : ESDBClientFixture {
		protected override Task Given() => Task.CompletedTask;
		protected override Task When() => Task.CompletedTask;
	}
}
