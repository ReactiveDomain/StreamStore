using KurrentDB.Client;
using ReactiveDomain.StreamStore.Testing;

namespace ReactiveDomain.StreamStore;

public class appending_to_implicitly_created_stream
	: IClassFixture<appending_to_implicitly_created_stream.Fixture> {
	private readonly Fixture _fixture;

	// Both treat a retry at the revision it was first written at as already stored. They differ where a stored event id is
	// sent again at the matching tail revision: StreamStore is event-id-keyed and ignores it, ESDB/KurrentDB stores a copy.
	private static bool IsKurrentDb => StorageTarget.UseExternalKurrentDb;

	public appending_to_implicitly_created_stream(Fixture fixture) {
		_fixture = fixture;
	}

	private async Task AssertStreamLength(string stream, int expected) {
		var count = await _fixture.Client
			.ReadStreamAsync(Direction.Forwards, stream, StreamPosition.Start, expected + 2)
			.CountAsync();
		Assert.Equal(expected, count);
	}

	[Fact]
	public async Task sequence_0em1_1e0_2e1_3e2_4e3_5e4_0em1_idempotent() {
		var stream = _fixture.GetStreamName();

		var events = _fixture.CreateTestEvents(6).ToArray();

		await _fixture.Client.AppendToStreamAsync(stream, StreamState.NoStream, events);
		await _fixture.Client.AppendToStreamAsync(stream, StreamState.NoStream, events.Take(1));
		await AssertStreamLength(stream, events.Length);
	}

	[Fact]
	public async Task sequence_0em1_1e0_2e1_3e2_4e3_4e4_0any_idempotent() {
		var stream = _fixture.GetStreamName();

		var events = _fixture.CreateTestEvents(6).ToArray();

		await _fixture.Client.AppendToStreamAsync(stream, StreamState.NoStream, events);
		await _fixture.Client.AppendToStreamAsync(stream, StreamState.Any, events.Take(1));

		var count = await _fixture.Client
			.ReadStreamAsync(Direction.Forwards, stream, StreamPosition.Start, events.Length + 1).CountAsync();

		Assert.Equal(events.Length, count);
	}

	[Fact]
	public async Task sequence_0em1_1e0_2e1_3e2_4e3_5e4_0e5_idempotent() {
		var stream = _fixture.GetStreamName();

		var events = _fixture.CreateTestEvents(6).ToArray();

		await _fixture.Client.AppendToStreamAsync(stream, StreamState.NoStream, events);
		// StreamStore keys idempotency on event id, so re-writing an existing id is a no-op even at its
		// matching tail revision. ESDB/KurrentDB is positional: expected revision 5 appends after the tail,
		// where nothing matches, so it stores a second copy.
		await _fixture.Client.AppendToStreamAsync(stream, StreamState.StreamRevision(5), events.Take(1));

		await AssertStreamLength(stream, IsKurrentDb ? events.Length + 1 : events.Length);
	}

	[Fact]
	public async Task sequence_0em1_1e0_2e1_3e2_4e3_5e4_0e6_throws_wev() {
		var stream = _fixture.GetStreamName();

		var events = _fixture.CreateTestEvents(6).ToArray();

		await _fixture.Client.AppendToStreamAsync(stream, StreamState.NoStream, events);

		await Assert.ThrowsAsync<WrongExpectedVersionException>(
			() => _fixture.Client.AppendToStreamAsync(stream, StreamState.StreamRevision(6), events.Take(1)));
	}

	[Fact]
	public async Task sequence_0em1_1e0_2e1_3e2_4e3_5e4_0e6_returns_wev() {
		var stream = _fixture.GetStreamName();

		var events = _fixture.CreateTestEvents(6).ToArray();

		await _fixture.Client.AppendToStreamAsync(stream, StreamState.NoStream, events);

		var writeResult = await _fixture.Client.AppendToStreamAsync(stream, StreamState.StreamRevision(6), events.Take(1),
			options => options.ThrowOnAppendFailure = false);

		Assert.IsType<WrongExpectedVersionResult>(writeResult);
	}

	[Fact]
	public async Task sequence_0em1_1e0_2e1_3e2_4e3_5e4_0e4_throws_wev() {
		var stream = _fixture.GetStreamName();

		var events = _fixture.CreateTestEvents(6).ToArray();

		await _fixture.Client.AppendToStreamAsync(stream, StreamState.NoStream, events);

		await Assert.ThrowsAsync<WrongExpectedVersionException>(
			() => _fixture.Client.AppendToStreamAsync(stream, StreamState.StreamRevision(4), events.Take(1)));
	}

	[Fact]
	public async Task sequence_0em1_1e0_2e1_3e2_4e3_5e4_0e4_returns_wev() {
		var stream = _fixture.GetStreamName();

		var events = _fixture.CreateTestEvents(6).ToArray();

		await _fixture.Client.AppendToStreamAsync(stream, StreamState.NoStream, events);

		var writeResult = await _fixture.Client.AppendToStreamAsync(stream, StreamState.StreamRevision(4), events.Take(1),
			options => options.ThrowOnAppendFailure = false);

		Assert.IsType<WrongExpectedVersionResult>(writeResult);
	}

	[Fact]
	public async Task sequence_0em1_0e0_idempotent() {
		var stream = _fixture.GetStreamName();

		var events = _fixture.CreateTestEvents().ToArray();

		await _fixture.Client.AppendToStreamAsync(stream, StreamState.NoStream, events);
		// StreamStore keys idempotency on event id, so re-writing an existing id is a no-op even at its
		// matching tail revision. ESDB/KurrentDB is positional: expected revision 0 appends after the tail,
		// where nothing matches, so it stores a second copy.
		await _fixture.Client.AppendToStreamAsync(stream, StreamState.StreamRevision(0), events.Take(1));

		await AssertStreamLength(stream, IsKurrentDb ? events.Length + 1 : events.Length);
	}

	[Fact]
	public async Task sequence_0em1_0any_idempotent() {
		var stream = _fixture.GetStreamName();

		var events = _fixture.CreateTestEvents().ToArray();

		await _fixture.Client.AppendToStreamAsync(stream, StreamState.NoStream, events);
		// Idempotency is keyed on event id (UNIQUE stream_id_internal, event_id) — no sliding window.
		await _fixture.Client.AppendToStreamAsync(stream, StreamState.Any, events.Take(1));

		var count = await _fixture.Client
			.ReadStreamAsync(Direction.Forwards, stream, StreamPosition.Start, events.Length + 1).CountAsync();

		Assert.Equal(events.Length, count);
	}

	[Fact]
	public async Task sequence_0em1_0em1_idempotent() {
		var stream = _fixture.GetStreamName();

		var events = _fixture.CreateTestEvents().ToArray();

		await _fixture.Client.AppendToStreamAsync(stream, StreamState.NoStream, events);
		await _fixture.Client.AppendToStreamAsync(stream, StreamState.NoStream, events.Take(1));
		await AssertStreamLength(stream, events.Length);
	}

	[Fact]
	public async Task sequence_0em1_1e0_2e1_1any_1any_idempotent() {
		var stream = _fixture.GetStreamName();

		var events = _fixture.CreateTestEvents(3).ToArray();

		await _fixture.Client.AppendToStreamAsync(stream, StreamState.NoStream, events);
		await _fixture.Client.AppendToStreamAsync(stream, StreamState.Any, events.Skip(1).Take(1));
		await _fixture.Client.AppendToStreamAsync(stream, StreamState.Any, events.Skip(1).Take(1));

		var count = await _fixture.Client
			.ReadStreamAsync(Direction.Forwards, stream, StreamPosition.Start, events.Length + 1).CountAsync();

		Assert.Equal(events.Length, count);
	}

	[Fact]
	public async Task sequence_S_0em1_1em1_E_S_0em1_E_idempotent() {
		var stream = _fixture.GetStreamName();

		var events = _fixture.CreateTestEvents(2).ToArray();

		await _fixture.Client.AppendToStreamAsync(stream, StreamState.NoStream, events);
		await _fixture.Client.AppendToStreamAsync(stream, StreamState.NoStream, events.Take(1));
		await AssertStreamLength(stream, events.Length);
	}

	[Fact]
	public async Task sequence_S_0em1_1em1_E_S_0any_E_idempotent() {
		var stream = _fixture.GetStreamName();

		var events = _fixture.CreateTestEvents(2).ToArray();

		await _fixture.Client.AppendToStreamAsync(stream, StreamState.NoStream, events);
		await _fixture.Client.AppendToStreamAsync(stream, StreamState.Any, events.Take(1));

		var count = await _fixture.Client
			.ReadStreamAsync(Direction.Forwards, stream, StreamPosition.Start, events.Length + 1).CountAsync();

		Assert.Equal(events.Length, count);
	}

	[Fact]
	public async Task sequence_S_0em1_1em1_E_S_1e0_E_idempotent() {
		var stream = _fixture.GetStreamName();

		var events = _fixture.CreateTestEvents(2).ToArray();

		await _fixture.Client.AppendToStreamAsync(stream, StreamState.NoStream, events);

		await _fixture.Client.AppendToStreamAsync(stream, StreamState.StreamRevision(0), events.Skip(1));
		await AssertStreamLength(stream, events.Length);
	}

	[Fact]
	public async Task sequence_S_0em1_1em1_E_S_1any_E_idempotent() {
		var stream = _fixture.GetStreamName();

		var events = _fixture.CreateTestEvents(2).ToArray();

		await _fixture.Client.AppendToStreamAsync(stream, StreamState.NoStream, events);
		await _fixture.Client.AppendToStreamAsync(stream, StreamState.Any, events.Skip(1).Take(1));

		var count = await _fixture.Client
			.ReadStreamAsync(Direction.Forwards, stream, StreamPosition.Start, events.Length + 1).CountAsync();

		Assert.Equal(events.Length, count);
	}

	[Fact]
	public async Task sequence_S_0em1_1em1_E_S_0em1_1em1_2em1_E_idempotancy_fail_throws() {
		var stream = _fixture.GetStreamName();

		var events = _fixture.CreateTestEvents(3).ToArray();

		await _fixture.Client.AppendToStreamAsync(stream, StreamState.NoStream, events.Take(2));

		await Assert.ThrowsAsync<WrongExpectedVersionException>(
			() => _fixture.Client.AppendToStreamAsync(
				stream,
				StreamState.NoStream,
				events));
	}

	[Fact]
	public async Task sequence_S_0em1_1em1_E_S_0em1_1em1_2em1_E_idempotancy_fail_returns() {
		var stream = _fixture.GetStreamName();

		var events = _fixture.CreateTestEvents(3).ToArray();

		await _fixture.Client.AppendToStreamAsync(stream, StreamState.NoStream, events.Take(2));

		var writeResult = await _fixture.Client.AppendToStreamAsync(
			stream,
			StreamState.NoStream,
			events, options => options.ThrowOnAppendFailure = false);

		Assert.IsType<WrongExpectedVersionResult>(writeResult);
	}

	public class Fixture : ESDBClientFixture {
		protected override Task Given() => Task.CompletedTask;
		protected override Task When() => Task.CompletedTask;
	}
}
