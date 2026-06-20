using KurrentDB.Client;

namespace PowerModels.Persistence;

[Trait("Category", "Network")]
[Trait("Category", "PrivateServer")]
public class index_link_event_ids : IAsyncLifetime {
	private readonly Fixture _first = new();
	private Fixture _second = null!;

	[Fact]
	public async Task are_deterministic_across_servers_for_the_same_source_event() {
		var sourceEvent = new EventData(
			Uuid.FromGuid(Guid.Parse("0c44b8f2-1d3e-4a5b-9c6d-7e8f90a1b2c3")),
			KurrentDBClientFixture.TestEventType,
			"{}"u8.ToArray());

		var firstLinkId = await AppendAndReadLinkId(_first, sourceEvent);
		var secondLinkId = await AppendAndReadLinkId(_second, sourceEvent);

		Assert.Equal(firstLinkId, secondLinkId);
	}

	private static async Task<Uuid> AppendAndReadLinkId(Fixture fixture, EventData sourceEvent) {
		var stream = fixture.GetStreamName();
		await fixture.Client.AppendToStreamAsync(stream, StreamState.Any, [sourceEvent]);

		var linkTarget = $"0@{stream}";
		var linkEvents = await fixture.Client
			.ReadStreamAsync(Direction.Backwards, $"$et-{KurrentDBClientFixture.TestEventType}",
				StreamPosition.End, 100, userCredentials: TestCredentials.Root)
			.Where(e => System.Text.Encoding.UTF8.GetString(e.Event.Data.ToArray()) == linkTarget)
			.ToArrayAsync();

		var link = Assert.Single(linkEvents);
		return link.Event.EventId;
	}

	public class Fixture : KurrentDBClientFixture {
		protected override bool RequiresPrivateTestServer => true;

		protected override Task Given() => Task.CompletedTask;
		protected override Task When() => Task.CompletedTask;
	}

	public async Task InitializeAsync() {
		await _first.InitializeAsync();
		_second = new Fixture();
		await _second.InitializeAsync();
	}

	public async Task DisposeAsync() {
		await _first.DisposeAsync();
		if (_second is not null) {
			await _second.DisposeAsync();
		}
	}
}
