using KurrentDB.Client;

namespace ReactiveDomain.StreamStore;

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
		var expectedIds = AllTestResults.ExpectedEventIds(_fixture.Events);
		var events = await _fixture.Client
			.ReadAllAsync(Direction.Forwards, _fixture.FirstGlobalPosition, maxCount: 1)
			.ToArrayAsync();

		// Not just "one event" — it must be *this fixture's* first event, not a foreign one that happens to sit at
		// the same global position. Otherwise a $all-framing bug that substitutes another stream's event passes.
		var single = Assert.Single(events);
		Assert.True(AllTestResults.IsExpectedAllEvent(single, expectedIds));
		Assert.Equal(_fixture.Events[0].EventId, single.Event.EventId);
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
		var expectedIds = AllTestResults.ExpectedEventIds(_fixture.Events);

		// Page through $all by continuing from each slice's last *actual* event position rather than
		// synthesizing the next position arithmetically. On real KurrentDB an $all position is a
		// transaction-log byte offset, not a sequential index, so position+1 lands mid-record and the
		// log reader misframes ("Something is seriously wrong in chunk"). Reading inclusively from a real
		// event position and dropping the duplicate boundary event is correct for every backend.
		var cursor = _fixture.FirstGlobalPosition;
		var startInclusive = true;
		while (all.Count(e => AllTestResults.IsExpectedAllEvent(e, expectedIds)) < _fixture.Events.Length) {
			var boundary = cursor;
			var page = await _fixture.Client
				.ReadAllAsync(Direction.Forwards, boundary, maxCount: startInclusive ? sliceSize : sliceSize + 1)
				.ToArrayAsync();

			var slice = (startInclusive ? page : page.Where(e => e.OriginalPosition!.Value != boundary))
				.Take(sliceSize)
				.ToArray();

			if (slice.Length == 0) {
				break;
			}

			all.AddRange(slice);

			var last = slice[^1].OriginalPosition!.Value;
			if (last.CommitPosition >= _fixture.LastGlobalPosition.CommitPosition) {
				break;
			}

			cursor = last;
			startInclusive = false;
		}

		return all;
	}

	[Fact]
	public async Task max_count_is_respected() {
		var maxCount = _fixture.Events.Length / 2;
		var limited = await _fixture.Client
			.ReadAllAsync(Direction.Forwards, _fixture.FirstGlobalPosition, maxCount)
			.ToArrayAsync();
		var oneMore = await _fixture.Client
			.ReadAllAsync(Direction.Forwards, _fixture.FirstGlobalPosition, maxCount + 1)
			.ToArrayAsync();

		Assert.Equal(maxCount, limited.Length);
		Assert.Equal(maxCount + 1, oneMore.Length);
		// Not just the count: the capped page must be exactly the prefix of a one-larger read from the same
		// position (compared by stable $all positions). This proves maxCount truncates the same sequence rather
		// than returning a different/foreign set that merely happens to have the right length.
		Assert.Equal(
			oneMore.Take(maxCount).Select(e => e.OriginalPosition),
			limited.Select(e => e.OriginalPosition));
	}

	[Fact]
	public async Task reads_all_events_by_default() {
		var count = await _fixture.Client
			.ReadAllAsync(Direction.Forwards, _fixture.FirstGlobalPosition)
			.Where(e => e.OriginalStreamId == _fixture.StreamName)
			.CountAsync();
		Assert.Equal(_fixture.Events.Length, count);
	}

	public class Fixture : ESDBClientFixture {
		public string StreamName { get; } = QualifyStreamName($"{nameof(read_all_events_forward)}_{Guid.NewGuid():N}");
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
