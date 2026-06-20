using System.Text;
using KurrentDB.Client;

namespace PowerModels.Persistence;

public class read_all_events_forward_with_linkto_passed_max_count
	: IClassFixture<read_all_events_forward_with_linkto_passed_max_count.Fixture> {
	private readonly Fixture _fixture;

	public read_all_events_forward_with_linkto_passed_max_count(Fixture fixture) {
		_fixture = fixture;
	}

	[Fact]
	public void one_event_is_read() {
		Assert.Single(_fixture.Events);
	}

	public class Fixture : KurrentDBClientFixture {
		public string DeletedStream { get; } = $"{nameof(read_all_events_forward_with_linkto_passed_max_count)}_deleted_{Guid.NewGuid():N}";
		public string LinkedStream { get; } = $"{nameof(read_all_events_forward_with_linkto_passed_max_count)}_linked_{Guid.NewGuid():N}";
		public ResolvedEvent[] Events { get; private set; } = [];

		protected override async Task Given() {
			await Client.AppendToStreamAsync(DeletedStream, StreamState.Any, CreateTestEvents());
			await Client.SetStreamMetadataAsync(DeletedStream, StreamState.Any,
				new StreamMetadata(maxCount: 2));
			await Client.AppendToStreamAsync(DeletedStream, StreamState.Any, CreateTestEvents());
			await Client.AppendToStreamAsync(DeletedStream, StreamState.Any, CreateTestEvents());
			await Client.AppendToStreamAsync(LinkedStream, StreamState.Any, [
				new EventData(
					Uuid.NewUuid(), SystemEventTypes.LinkTo, Encoding.UTF8.GetBytes("0@" + DeletedStream),
					Array.Empty<byte>(), Constants.Metadata.ContentTypes.ApplicationOctetStream)
			]);
		}

		protected override async Task When() {
			Events = await Client.ReadStreamAsync(Direction.Forwards, LinkedStream, StreamPosition.Start,
					resolveLinkTos: true)
				.ToArrayAsync();
		}
	}
}
