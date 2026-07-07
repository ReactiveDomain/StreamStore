using System.Text;
using KurrentDB.Client;
#pragma warning disable CS8981 // The type name only contains lower-cased ascii characters. Such names may become reserved for the language.

namespace ReactiveDomain.StreamStore;

public abstract class read_events_linked_to_deleted_stream {
	private readonly Fixture _fixture;

	protected read_events_linked_to_deleted_stream(Fixture fixture) {
		_fixture = fixture;
	}

	[Fact]
	public void one_event_is_read() {
		Assert.Single(_fixture.Events);
	}

	[Fact]
	public void the_linked_event_is_not_resolved() {
		Assert.Null(_fixture.Events![0].Event);
	}

	[Fact]
	public void the_link_event_is_included() {
		Assert.NotNull(_fixture.Events![0].OriginalEvent);
	}

	[Fact]
	public void the_event_is_not_resolved() {
		Assert.False(_fixture.Events![0].IsResolved);
	}

	public abstract class Fixture : ESDBClientFixture {
		// Unique per fixture instance: the forwards/backwards fixtures run in parallel on the shared host, so
		// fixed names would race (one fixture soft-deleting the shared target makes the other's link append fail
		// now that links to a deleted target are rejected at creation).
		private readonly string DeletedStream = $"DeletedStream_{Guid.NewGuid():N}";
		protected readonly string LinkedStream = $"LinkedStream_{Guid.NewGuid():N}";
		public ResolvedEvent[] Events { get; private set; } = [];

		protected override async Task Given() {
			await Client.AppendToStreamAsync(DeletedStream, StreamState.Any, CreateTestEvents());
			await Client.AppendToStreamAsync(LinkedStream, StreamState.Any, [
				new EventData(
					Uuid.NewUuid(), SystemEventTypes.LinkTo, Encoding.UTF8.GetBytes("0@" + DeletedStream),
					Array.Empty<byte>(), Constants.Metadata.ContentTypes.ApplicationOctetStream)
			]);

			await Client.DeleteAsync(DeletedStream, StreamState.Any);
		}

		protected override async Task When() {
			Events = await Read();
		}

		protected abstract ValueTask<ResolvedEvent[]> Read();
	}

	public class forwards : read_events_linked_to_deleted_stream, IClassFixture<forwards.Fixture> {
		public forwards(Fixture fixture) : base(fixture) {
		}

		public new class Fixture : read_events_linked_to_deleted_stream.Fixture {
			protected override ValueTask<ResolvedEvent[]> Read()
				=> Client.ReadStreamAsync(Direction.Forwards, LinkedStream, StreamPosition.Start, 1,
					resolveLinkTos: true).ToArrayAsync();
		}
	}

	public class backwards : read_events_linked_to_deleted_stream, IClassFixture<backwards.Fixture> {
		public backwards(Fixture fixture) : base(fixture) {
		}

		public new class Fixture : read_events_linked_to_deleted_stream.Fixture {
			protected override ValueTask<ResolvedEvent[]> Read()
				=> Client.ReadStreamAsync(Direction.Backwards, LinkedStream, StreamPosition.Start, 1,
					resolveLinkTos: true).ToArrayAsync();
		}
	}
}
