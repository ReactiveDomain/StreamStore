using KurrentDB.Client;
using ReactiveDomain.StreamStore.Testing;

namespace ReactiveDomain.StreamStore;

public class postgres_constraint_routing {
	[Fact]
	public async Task version_conflict_returns_wrong_expected_version_not_internal_error() {
		await using var session = await PostgresTestSession.CreateAsync();
		var client = await PostgresTestClient.CreateAsync(session.Streams);
		var stream = Uuid.NewUuid().ToString();

		await client.AppendToStreamAsync(stream, StreamState.Any,
			[new EventData(Uuid.NewUuid(), "evt", "{}"u8.ToArray())]);

		var ex = await Assert.ThrowsAsync<WrongExpectedVersionException>(async () =>
			await client.AppendToStreamAsync(stream, StreamState.NoStream,
				[new EventData(Uuid.NewUuid(), "evt", "{}"u8.ToArray())]));

		Assert.Equal(StreamState.StreamRevision(0), ex.ActualStreamState);
	}

	[Fact]
	public async Task duplicate_event_id_recovers_as_idempotent_success() {
		await using var session = await PostgresTestSession.CreateAsync();
		var client = await PostgresTestClient.CreateAsync(session.Streams);
		var stream = Uuid.NewUuid().ToString();
		var eventId = Uuid.NewUuid();
		var events = new[] { new EventData(eventId, "evt", "{}"u8.ToArray()) };

		await client.AppendToStreamAsync(stream, StreamState.Any, events);
		var second = await client.AppendToStreamAsync(stream, StreamState.Any, events);

		Assert.Equal(StreamState.StreamRevision(0), second.NextExpectedStreamState);
		var read = await client.ReadStreamAsync(Direction.Forwards, stream, StreamPosition.Start, 10)
			.ToArrayAsync();
		Assert.Single(read);
	}
}
