using KurrentDB.Client;

namespace PowerModels.Persistence;

// Regression guard for the $by_category ($ce-) index keying. The category of a stream is the part of
// the stream id up to (not including) the LAST '-', matching KurrentDB's default $by_category projection
// (StreamCategoryExtractorByLastSeparator). A regression once keyed the link by the part AFTER the last
// '-' (i.e. the aggregate id), so e.g. "orders-42" produced "$ce-42" instead of "$ce-orders" — which
// silently breaks every category subscription/read. These tests pin the correct behavior.
[Trait("Category", "Network")]
public class index_category_streams : KurrentDBClientFixture {
	protected override Task Given() => Task.CompletedTask;
	protected override Task When() => Task.CompletedTask;

	[Fact]
	public async Task category_link_is_keyed_by_text_before_the_last_separator() {
		var suffix = Guid.NewGuid().ToString("N")[..8];
		var stream = $"{GetStreamName()}-orders-{suffix}";
		var source = new EventData(Uuid.NewUuid(), TestEventType, "{}"u8.ToArray());
		await Client.AppendToStreamAsync(stream, StreamState.Any, [source]);

		var resolved = await Client.ReadStreamAsync(
			Direction.Forwards, $"$ce-{GetStreamName()}-orders", StreamPosition.Start, 10,
			resolveLinkTos: true, userCredentials: TestCredentials.Root).ToArrayAsync();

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

		var resolved = await Client.ReadStreamAsync(
			Direction.Forwards, $"$ce-{GetStreamName()}-a-b", StreamPosition.Start, 10,
			resolveLinkTos: true, userCredentials: TestCredentials.Root).ToArrayAsync();

		var only = Assert.Single(resolved);
		Assert.Equal(stream, only.Event.EventStreamId);

		var afterLast = Client.ReadStreamAsync(Direction.Forwards, $"$ce-{suffix}", StreamPosition.Start, 10,
			userCredentials: TestCredentials.Root);
		Assert.Equal(ReadState.StreamNotFound, await afterLast.ReadState);
	}
}
