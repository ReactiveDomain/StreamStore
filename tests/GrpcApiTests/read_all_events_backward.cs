using KurrentDB.Client;

namespace PowerModels.Persistence;

[Trait("Category", "LongRunning")]
public class read_all_events_backward : IClassFixture<read_all_events_backward.Fixture> {
	private const string Stream = "stream";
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
		// Projections are always on, so $all also carries the $et-/$ce- link events (up to two extra
		// log entries per user event). Request comfortably more than that maximum so the read still
		// asks for more than the database holds.
		var maxCount = _fixture.Events.Length * 4;
		var events = await _fixture.Client.ReadAllAsync(Direction.Backwards, Position.End, maxCount)
			.ToArrayAsync();

		Assert.True(events.Length < maxCount);
	}

	[Fact]
	public async Task return_events_in_reversed_order_compared_to_written() {
		// $all is interleaved with $et-/$ce- link events (projections always on); filtering to the
		// test event type recovers exactly the written user events, in reverse write order.
		var events = await _fixture.Client.ReadAllAsync(Direction.Backwards, Position.End)
			.ToArrayAsync();

		Assert.True(EventDataComparer.Equal(
			_fixture.Events.Reverse().ToArray(),
			events.AsResolvedTestEvents().ToArray()));
	}

	[Fact]
	public async Task return_single_event() {
		// Each user event is followed in $all by its $et-/$ce- link events (projections always on),
		// so the last user event is within the final few log entries. Reading three from the end
		// guarantees it, and filtering to the test event type leaves exactly that one event.
		var events = await _fixture.Client.ReadAllAsync(Direction.Backwards, Position.End, maxCount: 3)
			.ToArrayAsync();

		var actualEvent = Assert.Single(events.AsResolvedTestEvents());
		Assert.True(EventDataComparer.Equal(
			_fixture.Events.Last(),
			actualEvent));
	}

	[Fact]
	public async Task be_able_to_read_all_one_by_one_until_end_of_stream() {
		var all = await ReadAllInSlices(sliceSize: 1);

		Assert.True(EventDataComparer.Equal(
			_fixture.Events.Reverse().ToArray(),
			all.AsResolvedTestEvents().ToArray()));
	}

	[Fact]
	public async Task be_able_to_read_events_slice_at_time() {
		var all = await ReadAllInSlices(sliceSize: 5);

		Assert.True(EventDataComparer.Equal(
			_fixture.Events.Reverse().ToArray(),
			all.AsResolvedTestEvents().ToArray()));
	}

	[Fact]
	public async Task maxcount_out_of_range_throws_but_int_max_value_is_accepted() {
		// Legacy EventStore.ClientAPI capped maxCount (4096) and threw ArgumentException for larger
		// values. The modern gRPC client has no upper bound: only a non-positive maxCount is
		// rejected, while int.MaxValue is a valid "read to the end" value.
		Assert.Throws<ArgumentOutOfRangeException>(() => {
			_ = _fixture.Client.ReadAllAsync(Direction.Backwards, Position.End, maxCount: 0);
		});

		var events = await _fixture.Client
			.ReadAllAsync(Direction.Backwards, Position.End, maxCount: int.MaxValue)
			.ToArrayAsync();

		Assert.True(events.Length >= _fixture.Events.Length);
	}

	// Pages $all backwards from the end in fixed-size slices, stepping back past the last event's
	// position each time (reads are inclusive), until a slice comes back empty.
	private async Task<List<ResolvedEvent>> ReadAllInSlices(int sliceSize) {
		var all = new List<ResolvedEvent>();
		var position = Position.End;

		while (true) {
			var slice = await _fixture.Client
				.ReadAllAsync(Direction.Backwards, position, maxCount: sliceSize)
				.ToArrayAsync();

			if (slice.Length == 0) {
				break;
			}

			all.AddRange(slice);

			var last = slice[^1].OriginalPosition!.Value;
			position = new Position(last.CommitPosition - 1, last.PreparePosition - 1);
		}

		return all;
	}

	[Fact]
	public async Task max_count_is_respected() {
		var maxCount = _fixture.Events.Length / 2;
		var events = await _fixture.Client.ReadAllAsync(Direction.Backwards, Position.End, maxCount)
			.Take(_fixture.Events.Length)
			.ToArrayAsync();

		Assert.Equal(maxCount, events.Length);
	}

	public class Fixture : KurrentDBClientFixture {
		public EventData[] Events { get; }

		public Fixture() {
			Events = Enumerable
				.Concat(
					CreateTestEvents(count: 20),
					CreateTestEvents(count: 2, metadataSize: 1_000_000))
				.ToArray();
		}
		protected override async Task Given() {
			var result = await Client.SetStreamMetadataAsync(
				SystemStreams.AllStream,
				StreamState.NoStream,
				new StreamMetadata(acl: new StreamAcl(readRole: SystemRoles.All)),
				userCredentials: TestCredentials.Root);

			await Client.AppendToStreamAsync(Stream, StreamState.NoStream, Events);
		}

		protected override Task When() => Task.CompletedTask;
	}
}
