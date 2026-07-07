using KurrentDB.Client;

namespace ReactiveDomain.StreamStore;

public class read_all_events_backward : IClassFixture<read_all_events_backward.Fixture> {
	private readonly Fixture _fixture;

	public read_all_events_backward(Fixture fixture) {
		_fixture = fixture;
	}

	[Fact]
	public async Task return_empty_if_reading_from_start() {
		var count = await _fixture.Client.ReadAllAsync(Direction.Backwards, Position.Start, 1).CountAsync();
		Assert.Equal(0, count);
	}

	[Fact]
	public async Task return_partial_slice_if_not_enough_events() {
		var stream = _fixture.GetStreamName();
		const int maxCount = 256;
		var events = _fixture.CreateTestEvents(3).ToArray();
		await _fixture.Client.AppendToStreamAsync(stream, StreamState.NoStream, events);

		var slice = await _fixture.Client
			.ReadStreamAsync(Direction.Backwards, stream, StreamPosition.End, maxCount)
			.Select(e => e.Event)
			.ToArrayAsync();

		Assert.Equal(events.Length, slice.Length);
		Assert.True(slice.Length < maxCount);
	}

	[Fact]
	public async Task return_events_in_reversed_order_compared_to_written() {
		var events = await _fixture.Client
			.ReadAllAsync(Direction.Backwards, _fixture.BackwardAnchor)
			.ToArrayAsync();

		Assert.True(EventDataComparer.Equal(
			_fixture.Events.Reverse().ToArray(),
			events));
	}

	[Fact]
	public async Task return_single_event() {
		var events = await _fixture.Client
			.ReadAllAsync(Direction.Backwards, _fixture.BackwardAnchor, maxCount: 4096)
			.ToArrayAsync();

		var actualEvent = Assert.Single(events.AsResolvedTestEvents([_fixture.Events.Last()]));
		Assert.True(EventDataComparer.Equal(
			_fixture.Events.Last(),
			actualEvent));
	}

	[Fact]
	public async Task be_able_to_read_all_one_by_one_until_end_of_stream() {
		var all = await ReadAllInSlices(sliceSize: 1);

		Assert.True(EventDataComparer.Equal(
			_fixture.Events.Reverse().ToArray(),
			all));
	}

	[Fact]
	public async Task be_able_to_read_events_slice_at_time() {
		var all = await ReadAllInSlices(sliceSize: 5);

		Assert.True(EventDataComparer.Equal(
			_fixture.Events.Reverse().ToArray(),
			all));
	}

	[Fact]
	public async Task maxcount_out_of_range_throws_but_int_max_value_is_accepted() {
		Assert.Throws<ArgumentOutOfRangeException>(() => {
			_ = _fixture.Client.ReadAllAsync(Direction.Backwards, Position.End, maxCount: 0);
		});

		var events = await _fixture.Client
			.ReadAllAsync(Direction.Backwards, _fixture.BackwardAnchor, maxCount: int.MaxValue)
			.ToArrayAsync();

		Assert.True(EventDataComparer.Equal(
			_fixture.Events.Reverse().ToArray(),
			events));
	}

	private async Task<List<ResolvedEvent>> ReadAllInSlices(int sliceSize) {
		var all = new List<ResolvedEvent>();
		var expectedIds = AllTestResults.ExpectedEventIds(_fixture.Events);

		// Page through $all by continuing from each slice's last *actual* event position rather than
		// synthesizing the next position arithmetically. On real KurrentDB an $all position is a
		// transaction-log byte offset, not a sequential index, so position-1 lands mid-record and the
		// log reader misframes ("Something is seriously wrong in chunk"). Reading inclusively from a real
		// event position and dropping the duplicate boundary event is correct for every backend.
		var cursor = _fixture.BackwardAnchor;
		var startInclusive = true;
		while (all.Count(e => AllTestResults.IsExpectedAllEvent(e, expectedIds)) < _fixture.Events.Length) {
			var boundary = cursor;
			var page = await _fixture.Client
				.ReadAllAsync(Direction.Backwards, boundary, maxCount: startInclusive ? sliceSize : sliceSize + 1)
				.ToArrayAsync();

			var slice = (startInclusive ? page : page.Where(e => e.OriginalPosition!.Value != boundary))
				.Take(sliceSize)
				.ToArray();

			if (slice.Length == 0) {
				break;
			}

			all.AddRange(slice);

			var last = slice[^1].OriginalPosition!.Value;
			if (last.CommitPosition <= _fixture.FirstGlobalPosition.CommitPosition) {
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
		var events = await _fixture.Client
			.ReadAllAsync(Direction.Backwards, _fixture.BackwardAnchor, maxCount)
			.ToArrayAsync();

		Assert.Equal(maxCount, events.Length);
	}

	public class Fixture : ESDBClientFixture {
		public string StreamName { get; } = $"{nameof(read_all_events_backward)}_{Guid.NewGuid():N}";
		public EventData[] Events { get; }
		public Position FirstGlobalPosition { get; private set; }
		public Position LastGlobalPosition { get; private set; }

		// Anchor for backward $all reads. KurrentDB's ReadAll(Backwards, P) is *exclusive* of the event
		// at P, while StreamStore treats it inclusive; anchoring at LastGlobalPosition therefore drops the
		// fixture's last event on KurrentDB. Anchoring strictly *after* the last event makes backward reads
		// include it on either backend (the sentinel itself is filtered out of results by event id).
		public Position BackwardAnchor { get; private set; }

		public Fixture() {
			Events = CreateTestEvents(count: 22).ToArray();
		}

		protected override async Task Given() {
			await AllStreamTestSetup.EnsureMetadataAsync(
				Client,
				new StreamMetadata(acl: new StreamAcl(readRole: SystemRoles.All)));

			await Client.AppendToStreamAsync(StreamName, StreamState.NoStream, Events);
			(FirstGlobalPosition, LastGlobalPosition) = await AllReadTestSetup.StreamGlobalPositions(Client, StreamName);

			// A throwaway sentinel append yields a concrete $all position strictly after the fixture's
			// last event; both backends populate WriteResult.LogPosition.
			var sentinel = await Client.AppendToStreamAsync(
				$"{StreamName}_sentinel", StreamState.NoStream, CreateTestEvents(1));
			BackwardAnchor = sentinel.LogPosition;
		}

		protected override Task When() => Task.CompletedTask;
	}
}
