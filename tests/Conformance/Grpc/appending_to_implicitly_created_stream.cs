using KurrentDB.Client;

namespace PowerModels.Persistence;

[Trait("Category", "LongRunning")]
[Collection("SharedSubscription")]
public class appending_to_implicitly_created_stream
	: IClassFixture<appending_to_implicitly_created_stream.Fixture> {
	private readonly Fixture _fixture;

	public appending_to_implicitly_created_stream(Fixture fixture) {
		_fixture = fixture;
	}

	[Fact]
	public async Task sequence_0em1_1e0_2e1_3e2_4e3_5e4_0em1_throws_wev() {
		var stream = _fixture.GetStreamName();

		var events = _fixture.CreateTestEvents(6).ToArray();

		await _fixture.Client.AppendToStreamAsync(stream, StreamState.NoStream, events);
		// StreamStore model: idempotency dedupe only runs on Any or matching-tail-revision writes.
		// NoStream asserts the stream does not exist; re-asserting it against a populated stream is a
		// version conflict and is rejected before any dedupe (diverges from ESDB, which is idempotent).
		await Assert.ThrowsAsync<WrongExpectedVersionException>(
			() => _fixture.Client.AppendToStreamAsync(stream, StreamState.NoStream, events.Take(1)));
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
		// StreamStore model: idempotency is keyed on event id, not expected version, so
		// re-writing an existing event id is a no-op even at its matching tail revision.
		// (ESDB would store a second copy here — deliberate divergence, see AppendToStreamInternal.)
		await _fixture.Client.AppendToStreamAsync(stream, StreamState.StreamRevision(5), events.Take(1));

		var count = await _fixture.Client
			.ReadStreamAsync(Direction.Forwards, stream, StreamPosition.Start, events.Length + 2).CountAsync();

		Assert.Equal(events.Length, count);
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
		// StreamStore model: idempotency is keyed on event id, not expected version, so
		// re-writing an existing event id is a no-op even at its matching tail revision.
		// (ESDB would store a second copy here — deliberate divergence, see AppendToStreamInternal.)
		await _fixture.Client.AppendToStreamAsync(stream, StreamState.StreamRevision(0), events.Take(1));

		var count = await _fixture.Client
			.ReadStreamAsync(Direction.Forwards, stream, StreamPosition.Start, events.Length + 2).CountAsync();

		Assert.Equal(events.Length, count);
	}

	[Fact]
	public async Task sequence_0em1_0any_idempotent() {
		var stream = _fixture.GetStreamName();

		var events = _fixture.CreateTestEvents().ToArray();

		await Task.Delay(TimeSpan.FromSeconds(30));
		await _fixture.Client.AppendToStreamAsync(stream, StreamState.NoStream, events);
		await _fixture.Client.AppendToStreamAsync(stream, StreamState.Any, events.Take(1));

		var count = await _fixture.Client
			.ReadStreamAsync(Direction.Forwards, stream, StreamPosition.Start, events.Length + 1).CountAsync();

		Assert.Equal(events.Length, count);
	}

	[Fact]
	public async Task sequence_0em1_0em1_throws_wev() {
		var stream = _fixture.GetStreamName();

		var events = _fixture.CreateTestEvents().ToArray();

		await _fixture.Client.AppendToStreamAsync(stream, StreamState.NoStream, events);
		// StreamStore model: NoStream on an already-created stream is a version conflict, rejected
		// before idempotency dedupe (diverges from ESDB, which treats the re-append as idempotent).
		await Assert.ThrowsAsync<WrongExpectedVersionException>(
			() => _fixture.Client.AppendToStreamAsync(stream, StreamState.NoStream, events.Take(1)));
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
	public async Task sequence_S_0em1_1em1_E_S_0em1_E_throws_wev() {
		var stream = _fixture.GetStreamName();

		var events = _fixture.CreateTestEvents(2).ToArray();

		await _fixture.Client.AppendToStreamAsync(stream, StreamState.NoStream, events);
		// StreamStore model: NoStream on an already-created stream is a version conflict, rejected
		// before idempotency dedupe (diverges from ESDB, which treats the re-append as idempotent).
		await Assert.ThrowsAsync<WrongExpectedVersionException>(
			() => _fixture.Client.AppendToStreamAsync(stream, StreamState.NoStream, events.Take(1)));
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
	public async Task sequence_S_0em1_1em1_E_S_1e0_E_throws_wev() {
		var stream = _fixture.GetStreamName();

		var events = _fixture.CreateTestEvents(2).ToArray();

		await _fixture.Client.AppendToStreamAsync(stream, StreamState.NoStream, events);

		// StreamStore model: idempotency dedupe only runs on Any or matching-tail-revision writes.
		// Expecting revision 0 against a stream now at revision 1 is a past-revision conflict and is
		// rejected before any dedupe (diverges from ESDB, which treats the re-append as idempotent).
		await Assert.ThrowsAsync<WrongExpectedVersionException>(
			() => _fixture.Client.AppendToStreamAsync(stream, StreamState.StreamRevision(0), events.Skip(1)));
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

	public class Fixture : KurrentDBClientFixture {
		protected override Task Given() => Task.CompletedTask;
		protected override Task When() => Task.CompletedTask;
	}
}
