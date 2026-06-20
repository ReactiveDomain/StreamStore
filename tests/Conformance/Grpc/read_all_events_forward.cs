using KurrentDB.Client;

namespace PowerModels.Persistence;

public class read_all_events_forward : IClassFixture<read_all_events_forward.Fixture> {
	private readonly Fixture _fixture;

	public read_all_events_forward(Fixture fixture) {
		_fixture = fixture;
	}

	[Fact]
	public async Task return_empty_if_reading_from_end() {
		var count = await _fixture.Client.ReadAllAsync(Direction.Forwards, Position.End, 1).CountAsync();
		Assert.Equal(0, count);
	}

	[Fact]
	public async Task return_partial_slice_if_not_enough_events() {
		var stream = _fixture.GetStreamName();
		const int maxCount = 256;
		var events = _fixture.CreateTestEvents(3).ToArray();
		await _fixture.Client.AppendToStreamAsync(stream, StreamState.NoStream, events);

		var slice = await _fixture.Client
			.ReadStreamAsync(Direction.Forwards, stream, StreamPosition.FromInt64(1), maxCount)
			.Select(e => e.Event)
			.ToArrayAsync();

		Assert.Equal(2, slice.Length);
		Assert.True(slice.Length < maxCount);
	}

	[Fact]
	public async Task return_events_in_correct_order_compared_to_written() {
		var events = await _fixture.Client
			.ReadAllAsync(Direction.Forwards, _fixture.FirstGlobalPosition)
			.ToArrayAsync();

		Assert.True(EventDataComparer.Equal(_fixture.Events, events));
	}

	[Fact]
	public async Task return_single_event() {
		var events = await _fixture.Client
			.ReadAllAsync(Direction.Forwards, _fixture.FirstGlobalPosition, maxCount: 1)
			.ToArrayAsync();

		Assert.Single(events);
	}

	[Fact]
	public async Task be_able_to_read_all_one_by_one_until_end_of_stream() {
		var all = await ReadAllInSlices(sliceSize: 1);

		Assert.True(EventDataComparer.Equal(_fixture.Events, all));
	}

	[Fact]
	public async Task be_able_to_read_events_slice_at_time() {
		var all = await ReadAllInSlices(sliceSize: 5);

		Assert.True(EventDataComparer.Equal(_fixture.Events, all));
	}

	[Fact]
	public async Task maxcount_out_of_range_throws_but_int_max_value_is_accepted() {
		Assert.Throws<ArgumentOutOfRangeException>(() => {
			_ = _fixture.Client.ReadAllAsync(Direction.Forwards, Position.Start, maxCount: 0);
		});

		var events = await _fixture.Client
			.ReadAllAsync(Direction.Forwards, _fixture.FirstGlobalPosition, maxCount: int.MaxValue)
			.ToArrayAsync();

		Assert.True(EventDataComparer.Equal(_fixture.Events, events));
	}

	private async Task<List<ResolvedEvent>> ReadAllInSlices(int sliceSize) {
		var all = new List<ResolvedEvent>();
		var position = _fixture.FirstGlobalPosition;
		var expectedIds = AllTestResults.ExpectedEventIds(_fixture.Events);

		while (all.Count(e => AllTestResults.IsExpectedAllEvent(e, expectedIds)) < _fixture.Events.Length) {
			var slice = await _fixture.Client
				.ReadAllAsync(Direction.Forwards, position, maxCount: sliceSize)
				.ToArrayAsync();

			if (slice.Length == 0) {
				break;
			}

			all.AddRange(slice);

			var last = slice[^1].OriginalPosition!.Value;
			if (last.CommitPosition >= _fixture.LastGlobalPosition.CommitPosition) {
				break;
			}

			position = AllReadTestSetup.After(last);
		}

		return all;
	}

	[Fact]
	public async Task max_count_is_respected() {
		var maxCount = _fixture.Events.Length / 2;
		var events = await _fixture.Client
			.ReadAllAsync(Direction.Forwards, _fixture.FirstGlobalPosition, maxCount)
			.ToArrayAsync();

		Assert.Equal(maxCount, events.Length);
	}

	[Fact]
	public async Task reads_all_events_by_default() {
		var count = await _fixture.Client
			.ReadAllAsync(Direction.Forwards, _fixture.FirstGlobalPosition)
			.Where(e => e.OriginalStreamId == _fixture.StreamName)
			.CountAsync();
		Assert.Equal(_fixture.Events.Length, count);
	}

	public class Fixture : KurrentDBClientFixture {
		public string StreamName { get; } = $"{nameof(read_all_events_forward)}_{Guid.NewGuid():N}";
		public EventData[] Events { get; }
		public Position FirstGlobalPosition { get; private set; }
		public Position LastGlobalPosition { get; private set; }

		public Fixture() {
			Events = CreateTestEvents(count: 22).ToArray();
		}

		protected override async Task Given() {
			await AllStreamTestSetup.EnsureMetadataAsync(
				Client,
				new StreamMetadata(acl: new StreamAcl(readRole: SystemRoles.All)));
			await Client.AppendToStreamAsync(StreamName, StreamState.NoStream, Events);
			(FirstGlobalPosition, LastGlobalPosition) = await AllReadTestSetup.StreamGlobalPositions(Client, StreamName);
		}

		protected override Task When() => Task.CompletedTask;
	}
}
