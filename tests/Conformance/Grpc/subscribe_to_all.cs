using KurrentDB.Client;

namespace PowerModels.Persistence;

public class subscribe_to_all : IAsyncLifetime {
	private readonly Fixture _fixture;

	public subscribe_to_all(ITestOutputHelper outputHelper) {
		_fixture = new Fixture();
	}

	[Fact]
	public async Task calls_subscription_dropped_when_disposed() {
		var dropped = new TaskCompletionSource<(SubscriptionDroppedReason, Exception?)>();

		using var subscription = await _fixture.Client
			.SubscribeToAllAsync(FromAll.End, EventAppeared, false, SubscriptionDropped)
			.WithTimeout();

		if (dropped.Task.IsCompleted) {
			Assert.False(dropped.Task.IsCompleted, (await dropped.Task).ToString());
		}

		subscription.Dispose();

		var (reason, ex) = await dropped.Task.WithTimeout();

		Assert.Equal(SubscriptionDroppedReason.Disposed, reason);
		Assert.Null(ex);

		Task EventAppeared(StreamSubscription s, ResolvedEvent e, CancellationToken ct) => Task.CompletedTask;

		void SubscriptionDropped(StreamSubscription s, SubscriptionDroppedReason reason, Exception? ex) =>
			dropped.SetResult((reason, ex));
	}

	[Fact]
	public async Task calls_subscription_dropped_when_error_processing_event() {
		var stream = _fixture.GetStreamName();
		var dropped = new TaskCompletionSource<(SubscriptionDroppedReason, Exception?)>();
		var expectedException = new Exception("Error");

		using var subscription = await _fixture.Client
			.SubscribeToAllAsync(FromAll.End, EventAppeared, false, SubscriptionDropped)
			.WithTimeout();

		await _fixture.Client.AppendToStreamAsync(stream, StreamState.NoStream, _fixture.CreateTestEvents());

		var (reason, ex) = await dropped.Task.WithTimeout();

		Assert.Equal(SubscriptionDroppedReason.SubscriberError, reason);
		Assert.Same(expectedException, ex);

		Task EventAppeared(StreamSubscription s, ResolvedEvent e, CancellationToken ct) =>
			Task.FromException(expectedException);

		void SubscriptionDropped(StreamSubscription s, SubscriptionDroppedReason reason, Exception? ex) =>
			dropped.SetResult((reason, ex));
	}

	[Fact]
	public async Task reads_all_existing_events_and_keep_listening_to_new_ones() {
		var appeared = new TaskCompletionSource<bool>();
		var dropped = new TaskCompletionSource<(SubscriptionDroppedReason, Exception?)>();
		var appearedEvents = new List<EventRecord>();
		var beforeEvents = _fixture.CreateTestEvents(10).ToArray();
		var afterEvents = _fixture.CreateTestEvents(10).ToArray();
		var expectedEvents = beforeEvents.Concat(afterEvents).ToArray();
		var expectedIds = AllTestResults.ExpectedEventIds(expectedEvents);
		var tail = await AllReadTestSetup.GlobalTailPosition(_fixture.Client);

		foreach (var @event in beforeEvents) {
			await _fixture.Client.AppendToStreamAsync($"stream-{@event.EventId:n}", StreamState.NoStream,
				[@event]);
		}

		using var subscription = await _fixture.Client
			.SubscribeToAllAsync(FromAll.After(tail), EventAppeared, false, SubscriptionDropped)
			.WithTimeout();

		foreach (var @event in afterEvents) {
			await _fixture.Client.AppendToStreamAsync($"stream-{@event.EventId:n}", StreamState.NoStream,
				[@event]);
		}

		await appeared.Task.WithTimeout();

		Assert.Equal(expectedEvents.Select(x => x.EventId),
			appearedEvents.FilterToExpectedRecords(expectedEvents).Select(x => x.EventId));

		if (dropped.Task.IsCompleted) {
			Assert.False(dropped.Task.IsCompleted, (await dropped.Task).ToString());
		}

		subscription.Dispose();

		var (reason, ex) = await dropped.Task.WithTimeout();

		Assert.Equal(SubscriptionDroppedReason.Disposed, reason);
		Assert.Null(ex);

		Task EventAppeared(StreamSubscription s, ResolvedEvent e, CancellationToken ct) {
			if (!SystemStreams.IsSystemStream(e.OriginalStreamId)) {
				if (!AllTestResults.IsExpectedEventId(e.Event.EventId, expectedIds)) {
					return Task.CompletedTask;
				}

				appearedEvents.Add(e.Event);

				if (appearedEvents.CountExpectedRecords(expectedEvents) >= expectedEvents.Length) {
					appeared.TrySetResult(true);
				}
			}

			return Task.CompletedTask;
		}

		void SubscriptionDropped(StreamSubscription s, SubscriptionDroppedReason reason, Exception? ex) =>
			dropped.SetResult((reason, ex));
	}

	public class Fixture : KurrentDBClientFixture {
		protected override Task Given() =>
			AllStreamTestSetup.EnsureMetadataAsync(
				Client,
				new StreamMetadata(acl: new StreamAcl(SystemRoles.All)));

		protected override Task When() => Task.CompletedTask;
	}

	public Task InitializeAsync() => _fixture.InitializeAsync();
	public Task DisposeAsync() => _fixture.DisposeAsync();
}
