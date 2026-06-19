using KurrentDB.Client;

namespace PowerModels.Persistence;

// The $et-/$ce- index streams are written as real link events whose ids are generated deterministically
// from the link-stream name plus the source event id. Determinism is what lets an idempotent re-append
// (or a rebuild) reproduce the same link rows. This guards that the id is a pure function of those inputs
// and not, e.g., influenced by uninitialized scratch memory.
[Trait("Category", "Network")]
[Trait("Category", "PrivateServer")]
public class index_link_event_ids : IAsyncLifetime {
	private readonly Fixture _first = new();
	private Fixture _second = null!;

	[Fact]
	public async Task are_deterministic_across_servers_for_the_same_source_event() {
		// A fixed source event id so both independent servers see identical link-generation inputs.
		var sourceEvent = new EventData(
			Uuid.FromGuid(Guid.Parse("0c44b8f2-1d3e-4a5b-9c6d-7e8f90a1b2c3")),
			KurrentDBClientFixture.TestEventType,
			"{}"u8.ToArray());

		var firstLinkId = await AppendAndReadLinkId(_first, sourceEvent);
		var secondLinkId = await AppendAndReadLinkId(_second, sourceEvent);

		Assert.Equal(firstLinkId, secondLinkId);
	}

	// Appends the source event, then reads its $et- index stream and returns the single link event's id.
	private static async Task<Uuid> AppendAndReadLinkId(Fixture fixture, EventData sourceEvent) {
		await fixture.Client.AppendToStreamAsync("link-source", StreamState.Any, [sourceEvent]);

		var linkEvents = await fixture.Client
			.ReadStreamAsync(Direction.Forwards, $"$et-{KurrentDBClientFixture.TestEventType}",
				StreamPosition.Start, 10, userCredentials: TestCredentials.Root)
			.ToArrayAsync();

		// Read without resolving links, so the returned event IS the link record; its id is the generated id.
		var link = Assert.Single(linkEvents);
		return link.Event.EventId;
	}

	public class Fixture : KurrentDBClientFixture {
		protected override bool RequiresPrivateTestServer => true;

		protected override Task Given() => Task.CompletedTask;
		protected override Task When() => Task.CompletedTask;
	}

	public async Task InitializeAsync() {
		// Start the first server (binding its port) before allocating the second fixture: each fixture
		// picks a free port at construction and releases it immediately, so constructing both up front
		// can hand out the same ephemeral port and the second bind fails. Sequencing avoids that race.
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
