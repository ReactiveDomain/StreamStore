using KurrentDB.Client;

namespace ReactiveDomain.StreamStore;

// Regression guard for the $by_category ($ce-) index keying. The two backends extract the category
// differently (verified against a live instance): StreamStore keys by the text before the LAST '-'
// (e.g. "orders-1-42" -> "$ce-orders-1"), while ESDB/KurrentDB's default $by_category keys by the text
// before the FIRST '-' (e.g. "orders-1-42" -> "$ce-orders"). The StreamStore regression these guard
// against once keyed by the part AFTER the separator (the aggregate id), silently breaking every
// category subscription/read. KurrentDB's projection is also asynchronous, so its links are polled for;
// StreamStore writes them synchronously during the append.
[Trait("Category", "Network")]
public class index_category_streams : ESDBClientFixture {
	protected override Task Given() => Task.CompletedTask;
	protected override Task When() => Task.CompletedTask;

	// Reads a $ce- category stream until the source event's link appears. StreamStore writes the link
	// synchronously (found on the first read); KurrentDB's $by_category projection is async, so retry.
	private async Task<ResolvedEvent[]> ReadCategoryUntilLinked(string category, Uuid sourceId) {
		for (var attempt = 0; attempt < 50; attempt++) {
			var read = Client.ReadStreamAsync(Direction.Forwards, $"$ce-{category}", StreamPosition.Start, 100,
				resolveLinkTos: true, userCredentials: TestCredentials.Root);
			if (await read.ReadState == ReadState.Ok) {
				var events = await read.ToArrayAsync();
				if (events.Any(e => e.Event.EventId == sourceId)) {
					return events;
				}
			}

			await Task.Delay(100);
		}

		return [];
	}

	[Fact]
	public async Task category_link_is_keyed_by_text_before_the_last_separator() {
		var suffix = Guid.NewGuid().ToString("N")[..8];
		var stream = $"{GetStreamName()}-orders-{suffix}";
		var source = new EventData(Uuid.NewUuid(), TestEventType, "{}"u8.ToArray());
		await Client.AppendToStreamAsync(stream, StreamState.Any, [source]);

		// GetStreamName() contains no '-', so first-separator (KurrentDB) and last-separator (StreamStore)
		// keying produce different categories for "<name>-orders-<suffix>".
		var category = UsesExternalTarget ? GetStreamName() : $"{GetStreamName()}-orders";

		var resolved = await ReadCategoryUntilLinked(category, source.EventId);
		var only = Assert.Single(resolved);
		Assert.Equal(stream, only.Event.EventStreamId);
		Assert.Equal(source.EventId, only.Event.EventId);

		var wrong = Client.ReadStreamAsync(Direction.Forwards, $"$ce-{suffix}", StreamPosition.Start, 10,
			userCredentials: TestCredentials.Root);
		Assert.Equal(ReadState.StreamNotFound, await wrong.ReadState);
	}

	[Fact]
	public async Task category_uses_the_last_separator_for_multi_segment_ids() {
		var suffix = Guid.NewGuid().ToString("N")[..8];
		var stream = $"{GetStreamName()}-a-b-{suffix}";
		var source = new EventData(Uuid.NewUuid(), TestEventType, "{}"u8.ToArray());
		await Client.AppendToStreamAsync(stream, StreamState.Any, [source]);

		var category = UsesExternalTarget ? GetStreamName() : $"{GetStreamName()}-a-b";

		var resolved = await ReadCategoryUntilLinked(category, source.EventId);
		var only = Assert.Single(resolved);
		Assert.Equal(stream, only.Event.EventStreamId);

		var afterLast = Client.ReadStreamAsync(Direction.Forwards, $"$ce-{suffix}", StreamPosition.Start, 10,
			userCredentials: TestCredentials.Root);
		Assert.Equal(ReadState.StreamNotFound, await afterLast.ReadState);
	}
}
