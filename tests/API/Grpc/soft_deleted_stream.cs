using System.Text.Json;
using KurrentDB.Client;

namespace ReactiveDomain.StreamStore;

public class deleted_stream : IClassFixture<deleted_stream.Fixture> {
	private readonly Fixture _fixture;
	private readonly JsonDocument _customMetadata;

	public deleted_stream(Fixture fixture) {
		_fixture = fixture;

		var customMetadata = new Dictionary<string, object> {
			["key1"] = true,
			["key2"] = 17,
			["key3"] = "some value"
		};

		_customMetadata = JsonDocument.Parse(JsonSerializer.Serialize(customMetadata));
	}

	[Fact]
	public async Task reading_throws() {
		var stream = _fixture.GetStreamName();

		var writeResult = await _fixture.Client.AppendToStreamAsync(
			stream,
			StreamState.NoStream,
			_fixture.CreateTestEvents());

		Assert.Equal(StreamState.StreamRevision(0), writeResult.NextExpectedStreamState);

		await _fixture.Client.DeleteAsync(stream, writeResult.NextExpectedStreamState);

		await Assert.ThrowsAsync<StreamNotFoundException>(
			() => _fixture.Client.ReadStreamAsync(Direction.Forwards, stream, StreamPosition.Start)
				.ToArrayAsync().AsTask());
	}

	public static IEnumerable<object[]> RecreatingTestCases() {
		yield return [StreamState.Any, nameof(StreamState.Any)];
		yield return [StreamState.NoStream, nameof(StreamState.NoStream)];
	}

	[Trait("KurrentDb", "Divergent")]
	[Theory, MemberData(nameof(RecreatingTestCases))]
	public async Task recreated_restores_events_with_any_expected_version(
		StreamState expectedState, string name) {
		var stream = $"{_fixture.GetStreamName()}_{name}";

		var original = _fixture.CreateTestEvents().ToArray();
		var writeResult = await _fixture.Client.AppendToStreamAsync(
			stream,
			StreamState.NoStream,
			original);

		Assert.Equal(StreamState.StreamRevision(0), writeResult.NextExpectedStreamState);

		await _fixture.Client.DeleteAsync(stream, writeResult.NextExpectedStreamState);

		var events = _fixture.CreateTestEvents(3).ToArray();

		writeResult = await _fixture.Client.AppendToStreamAsync(stream, expectedState, events);

		Assert.Equal(StreamState.StreamRevision(3), writeResult.NextExpectedStreamState);

		await Task.Delay(50); //TODO: This is a workaround until github issue #1744 is fixed

		var actual = await _fixture.Client.ReadStreamAsync(Direction.Forwards, stream, StreamPosition.Start)
			.Select(x => x.Event)
			.ToArrayAsync();

		// Un-delete restores the pre-delete event AND the newly appended ones (the events were never removed) —
		// no forced truncate floor. Divergence from KurrentDB, whose recreate hides the old generation.
		Assert.Equal(original.Concat(events).Select(x => x.EventId), actual.Select(x => x.EventId));
		Assert.Equal(
			Enumerable.Range(0, 4).Select(i => new StreamPosition((ulong)i)),
			actual.Select(x => x.EventNumber));

		var metadata = await _fixture.Client.GetStreamMetadataAsync(stream);
		Assert.Null(metadata.Metadata.TruncateBefore);
		Assert.Equal(new StreamPosition(1), metadata.MetastreamRevision);
	}

	[Trait("KurrentDb", "Divergent")]
	[Fact]
	public async Task recreated_restores_events_with_expected_version() {
		var stream = _fixture.GetStreamName();

		var original = _fixture.CreateTestEvents().ToArray();
		var writeResult = await _fixture.Client.AppendToStreamAsync(
			stream,
			StreamState.NoStream,
			original);

		Assert.Equal(StreamState.StreamRevision(0), writeResult.NextExpectedStreamState);

		await _fixture.Client.DeleteAsync(stream, writeResult.NextExpectedStreamState);

		var events = _fixture.CreateTestEvents(3).ToArray();

		writeResult = await _fixture.Client.AppendToStreamAsync(stream,
			writeResult.NextExpectedStreamState, events);

		Assert.Equal(StreamState.StreamRevision(3), writeResult.NextExpectedStreamState);

		await Task.Delay(50); //TODO: This is a workaround until github issue #1744 is fixed

		var actual = await _fixture.Client.ReadStreamAsync(Direction.Forwards, stream, StreamPosition.Start)
			.Select(x => x.Event)
			.ToArrayAsync();

		// Restored: pre-delete event + the three new ones; no truncate floor.
		Assert.Equal(original.Concat(events).Select(x => x.EventId), actual.Select(x => x.EventId));
		Assert.Equal(
			Enumerable.Range(0, 4).Select(i => new StreamPosition((ulong)i)),
			actual.Select(x => x.EventNumber));

		var metadata = await _fixture.Client.GetStreamMetadataAsync(stream);
		Assert.Null(metadata.Metadata.TruncateBefore);
		Assert.Equal(new StreamPosition(1), metadata.MetastreamRevision);
	}

	[Trait("KurrentDb", "Divergent")]
	[Fact]
	public async Task recreated_preserves_metadata_and_restores_events() {
		const int count = 2;
		var stream = _fixture.GetStreamName();

		var original = _fixture.CreateTestEvents(count).ToArray();
		var writeResult = await _fixture.Client.AppendToStreamAsync(
			stream,
			StreamState.NoStream,
			original);

		Assert.Equal(StreamState.StreamRevision(1), writeResult.NextExpectedStreamState);

		// Real metadata — no $tb sentinel. Under the lifecycle-state model truncation is not deletion, so a soft
		// delete is performed via the Delete API, not by setting $tb = MaxValue.
		var streamMetadata = new StreamMetadata(
			acl: new StreamAcl(deleteRole: "some-role"),
			maxCount: 100,
			customMetadata: _customMetadata);
		await _fixture.Client.SetStreamMetadataAsync(stream, StreamState.NoStream, streamMetadata);

		// Soft-delete, then un-delete by appending. The custom metadata ($maxCount/$acl/custom) survives the
		// round-trip AND the pre-delete events are restored (no $tb floor forced in) — the client set no $tb.
		await _fixture.Client.DeleteAsync(stream, StreamState.StreamRevision(1));

		var events = _fixture.CreateTestEvents(3).ToArray();

		await _fixture.Client.AppendToStreamAsync(stream, StreamState.StreamRevision(1), events);

		await Task.Delay(500); //TODO: This is a workaround until github issue #1744 is fixed

		var actual = await _fixture.Client.ReadStreamAsync(Direction.Forwards, stream, StreamPosition.Start)
			.Select(x => x.Event)
			.ToArrayAsync();

		Assert.Equal(original.Concat(events).Select(x => x.EventId), actual.Select(x => x.EventId));
		Assert.Equal(
			Enumerable.Range(0, count + 3).Select(i => new StreamPosition((ulong)i)),
			actual.Select(x => x.EventNumber));

		// Metadata preserved exactly, including no truncate-before (the events stay visible).
		var metadataResult = await _fixture.Client.GetStreamMetadataAsync(stream);
		Assert.Equal(streamMetadata, metadataResult.Metadata);
	}

	[Trait("KurrentDb", "Divergent")]
	[Fact]
	public async Task can_be_hard_deleted() {
		var stream = _fixture.GetStreamName();

		var writeResult =
			await _fixture.Client.AppendToStreamAsync(stream, StreamState.NoStream,
				_fixture.CreateTestEvents(2));

		Assert.Equal(StreamState.StreamRevision(1), writeResult.NextExpectedStreamState);

		await _fixture.Client.DeleteAsync(stream, StreamState.StreamRevision(1));

		await _fixture.Client.TombstoneAsync(stream, StreamState.Any);

		// The tombstoned stream is gone: reads and appends throw StreamDeleted.
		var ex = await Assert.ThrowsAsync<StreamDeletedException>(
			() => _fixture.Client.ReadStreamAsync(Direction.Forwards, stream, StreamPosition.Start)
				.ToArrayAsync().AsTask());

		Assert.Equal(stream, ex.Stream);

		await Assert.ThrowsAsync<StreamDeletedException>(
			() => _fixture.Client.AppendToStreamAsync(stream, StreamState.Any, _fixture.CreateTestEvents()));

		// But the metastream stays READABLE so the hard-delete is recoverable from the stream's metadata:
		// GetStreamMetadata returns the final metadata (carried by the $streamHardDeleted marker) instead of
		// throwing. The metastream is, however, NOT writeable — SetStreamMetadata throws StreamDeleted.
		var metadata = await _fixture.Client.GetStreamMetadataAsync(stream);
		Assert.Equal(stream, metadata.StreamName);

		await Assert.ThrowsAsync<StreamDeletedException>(
			() => _fixture.Client.SetStreamMetadataAsync(stream, StreamState.Any, new StreamMetadata(maxCount: 10)));
	}

	[Fact]
	public async Task allows_recreating_for_first_write_only_throws_wrong_expected_version() {
		var stream = _fixture.GetStreamName();

		var writeResult =
			await _fixture.Client.AppendToStreamAsync(stream, StreamState.NoStream,
				_fixture.CreateTestEvents(2));

		Assert.Equal(StreamState.StreamRevision(1), writeResult.NextExpectedStreamState);

		await _fixture.Client.DeleteAsync(stream, StreamState.StreamRevision(1));

		writeResult = await _fixture.Client.AppendToStreamAsync(stream, StreamState.NoStream,
			_fixture.CreateTestEvents(3));

		Assert.Equal(StreamState.StreamRevision(4), writeResult.NextExpectedStreamState);

		await Assert.ThrowsAsync<WrongExpectedVersionException>(
			() => _fixture.Client.AppendToStreamAsync(stream, StreamState.NoStream,
				_fixture.CreateTestEvents()));
	}

	[Fact]
	public async Task allows_recreating_for_first_write_only_returns_wrong_expected_version() {
		var stream = _fixture.GetStreamName();

		var writeResult =
			await _fixture.Client.AppendToStreamAsync(stream, StreamState.NoStream, _fixture.CreateTestEvents(2));

		Assert.Equal(StreamState.StreamRevision(1), writeResult.NextExpectedStreamState);

		await _fixture.Client.DeleteAsync(stream, StreamState.StreamRevision(1));

		writeResult = await _fixture.Client.AppendToStreamAsync(stream, StreamState.NoStream,
			_fixture.CreateTestEvents(3));

		Assert.Equal(StreamState.StreamRevision(4), writeResult.NextExpectedStreamState);

		var wrongExpectedVersionResult = await _fixture.Client.AppendToStreamAsync(stream, StreamState.NoStream,
			_fixture.CreateTestEvents(), options => options.ThrowOnAppendFailure = false);

		Assert.IsType<WrongExpectedVersionResult>(wrongExpectedVersionResult);
	}

	[Trait("KurrentDb", "Divergent")]
	[Fact]
	public async Task appends_multiple_writes_expected_version_any() {
		var stream = _fixture.GetStreamName();

		var original = _fixture.CreateTestEvents(2).ToArray();
		var writeResult =
			await _fixture.Client.AppendToStreamAsync(stream, StreamState.NoStream, original);

		Assert.Equal(StreamState.StreamRevision(1), writeResult.NextExpectedStreamState);

		await _fixture.Client.DeleteAsync(stream, StreamState.StreamRevision(1));

		var firstEvents = _fixture.CreateTestEvents(3).ToArray();
		var secondEvents = _fixture.CreateTestEvents(2).ToArray();

		writeResult = await _fixture.Client.AppendToStreamAsync(stream, StreamState.Any, firstEvents);

		Assert.Equal(StreamState.StreamRevision(4), writeResult.NextExpectedStreamState);

		writeResult = await _fixture.Client.AppendToStreamAsync(stream, StreamState.Any, secondEvents);

		Assert.Equal(StreamState.StreamRevision(6), writeResult.NextExpectedStreamState);

		var actual = await _fixture.Client.ReadStreamAsync(Direction.Forwards, stream, StreamPosition.Start)
			.Select(x => x.Event)
			.ToArrayAsync();

		// Un-delete (the first append) restores the two pre-delete events; both appends then add on top → all 7
		// visible, contiguous from revision 0, no truncate floor.
		Assert.Equal(original.Concat(firstEvents).Concat(secondEvents).Select(x => x.EventId),
			actual.Select(x => x.EventId));
		Assert.Equal(Enumerable.Range(0, 7).Select(i => new StreamPosition((ulong)i)),
			actual.Select(x => x.EventNumber));

		var metadataResult = await _fixture.Client.GetStreamMetadataAsync(stream);

		Assert.Null(metadataResult.Metadata.TruncateBefore);
		Assert.Equal(new StreamPosition(1), metadataResult.MetastreamRevision);
	}

	[Fact]
	public async Task recreated_on_empty_when_metadata_set() {
		var stream = _fixture.GetStreamName();

		var streamMetadata = new StreamMetadata(
			acl: new StreamAcl(deleteRole: "some-role"),
			maxCount: 100,
			truncateBefore: new StreamPosition(0),
			customMetadata: _customMetadata);

		var writeResult = await _fixture.Client.SetStreamMetadataAsync(
			stream,
			StreamState.NoStream,
			streamMetadata);

		Assert.Equal(StreamState.StreamRevision(0), writeResult.NextExpectedStreamState);

		await Assert.ThrowsAsync<StreamNotFoundException>(() => _fixture.Client
			.ReadStreamAsync(Direction.Forwards, stream, StreamPosition.Start)
			.ToArrayAsync().AsTask());

		var expected = new StreamMetadata(streamMetadata.MaxCount, streamMetadata.MaxAge, StreamPosition.Start,
			streamMetadata.CacheControl, streamMetadata.Acl, streamMetadata.CustomMetadata);

		var metadataResult = await _fixture.Client.GetStreamMetadataAsync(stream);
		Assert.Equal(new StreamPosition(0), metadataResult.MetastreamRevision);
		Assert.Equal(expected, metadataResult.Metadata);
	}


	[Trait("KurrentDb", "Divergent")]
	[Fact]
	public async Task recreated_on_non_empty_when_metadata_set() {
		const int count = 2;
		var stream = _fixture.GetStreamName();

		var streamMetadata = new StreamMetadata(
			acl: new StreamAcl(deleteRole: "some-role"),
			maxCount: 100,
			customMetadata: _customMetadata);

		var original = _fixture.CreateTestEvents(count).ToArray();
		var writeResult = await _fixture.Client.AppendToStreamAsync(stream, StreamState.NoStream, original);

		Assert.Equal(StreamState.StreamRevision(1), writeResult.NextExpectedStreamState);

		await _fixture.Client.DeleteAsync(stream, writeResult.NextExpectedStreamState);

		writeResult = await _fixture.Client.SetStreamMetadataAsync(
			stream,
			StreamState.StreamRevision(0),
			streamMetadata);

		// The metastream now holds $streamSoftDeleted (0), the client's $metadata (1), and the server's
		// $streamUndeleted recreate marker (2), so the reported head is 2 — the true metastream version the client's
		// next optimistic metadata write must expect.
		Assert.Equal(StreamState.StreamRevision(2), writeResult.NextExpectedStreamState);

		// Un-delete via a metadata write that sets no $tb: the pre-delete events are restored (not hidden), so the
		// read returns them rather than being empty. The client's metadata is honored exactly.
		var actual = await _fixture.Client
			.ReadStreamAsync(Direction.Forwards, stream, StreamPosition.Start)
			.Select(x => x.Event)
			.ToArrayAsync();

		Assert.Equal(original.Select(x => x.EventId), actual.Select(x => x.EventId));

		var metadataResult = await _fixture.Client.GetStreamMetadataAsync(stream);
		Assert.Equal(streamMetadata, metadataResult.Metadata);
	}

	public class Fixture : ESDBClientFixture {
		protected override Task Given() => Task.CompletedTask;
		protected override Task When() => Task.CompletedTask;
	}
}
