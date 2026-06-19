using KurrentDB.Client;

namespace PowerModels.Persistence;

[Trait("Category", "LongRunning")]
[Collection("SharedSubscription")]
public class subscribe_resolve_link_to : IAsyncLifetime {
	private readonly Fixture _fixture;

	public subscribe_resolve_link_to(ITestOutputHelper outputHelper) {
		_fixture = new Fixture();
	}

	[Fact]
	public async Task stream_subscription() {
		var stream = _fixture.GetStreamName();

		var events = _fixture.CreateTestEvents(20).ToArray();
		var expectedIds = AllTestResults.ExpectedEventIds(events);

		var appeared = new TaskCompletionSource<bool>();
		var dropped = new TaskCompletionSource<(SubscriptionDroppedReason, Exception?)>();

		var beforeEvents = events.Take(10);
		var afterEvents = events.Skip(10);

		using var enumerator = events.AsEnumerable().GetEnumerator();

		enumerator.MoveNext();

		var indexTail = await SubscriptionTestSetup.EventTypeIndexTailAsync(_fixture.Client);

		await _fixture.Client.AppendToStreamAsync(stream, StreamState.NoStream, beforeEvents)
			.WithTimeout();

		using var subscription = await _fixture.Client
			.SubscribeToStreamAsync($"$et-{KurrentDBClientFixture.TestEventType}",
				FromStream.After(indexTail), EventAppeared, true, SubscriptionDropped,
				userCredentials: TestCredentials.Root)
			.WithTimeout();

		await _fixture.Client.AppendToStreamAsync(stream, StreamState.Any, afterEvents)
			.WithTimeout();

		await appeared.Task.WithTimeout();

		subscription.Dispose();

		var (reason, ex) = await dropped.Task.WithTimeout();

		Assert.Equal(SubscriptionDroppedReason.Disposed, reason);
		Assert.Null(ex);

		Task EventAppeared(StreamSubscription s, ResolvedEvent e, CancellationToken ct) {
			if (!AllTestResults.IsExpectedEventId(e.Event.EventId, expectedIds)) {
				return Task.CompletedTask;
			}

			try {
				Assert.Equal(enumerator.Current.EventId, e.Event.EventId);
				if (!enumerator.MoveNext()) {
					appeared.TrySetResult(true);
				}
			} catch (Exception ex) {
				appeared.TrySetException(ex);
				throw;
			}

			return Task.CompletedTask;
		}

		void SubscriptionDropped(StreamSubscription s, SubscriptionDroppedReason reason, Exception? ex) =>
			dropped.SetResult((reason, ex));
	}

	[Fact]
	public async Task all_subscription() {
		var stream = _fixture.GetStreamName();

		var events = _fixture.CreateTestEvents(20).ToArray();
		var expectedIds = AllTestResults.ExpectedEventIds(events);

		var appeared = new TaskCompletionSource<bool>();
		var dropped = new TaskCompletionSource<(SubscriptionDroppedReason, Exception?)>();

		var beforeEvents = events.Take(10);
		var afterEvents = events.Skip(10);

		using var enumerator = events.AsEnumerable().GetEnumerator();

		enumerator.MoveNext();

		var allTail = await SubscriptionTestSetup.AllTailAsync(_fixture.Client);

		await _fixture.Client.AppendToStreamAsync(stream, StreamState.NoStream, beforeEvents)
			.WithTimeout();

		using var subscription = await _fixture.Client.SubscribeToAllAsync(FromAll.After(allTail),
				EventAppeared, true, SubscriptionDropped, userCredentials: TestCredentials.Root)
			.WithTimeout();

		await _fixture.Client.AppendToStreamAsync(stream, StreamState.Any, afterEvents).WithTimeout();

		await appeared.Task.WithTimeout();

		subscription.Dispose();

		var (reason, ex) = await dropped.Task.WithTimeout();

		Assert.Equal(SubscriptionDroppedReason.Disposed, reason);
		Assert.Null(ex);

		Task EventAppeared(StreamSubscription s, ResolvedEvent e, CancellationToken ct) {
			if (e.OriginalEvent.EventStreamId != $"$et-{KurrentDBClientFixture.TestEventType}") {
				return Task.CompletedTask;
			}

			if (!AllTestResults.IsExpectedEventId(e.Event.EventId, expectedIds)) {
				return Task.CompletedTask;
			}

			try {
				Assert.Equal(enumerator.Current.EventId, e.Event.EventId);
				if (!enumerator.MoveNext()) {
					appeared.TrySetResult(true);
				}
			} catch (Exception ex) {
				appeared.TrySetException(ex);
				throw;
			}

			return Task.CompletedTask;
		}

		void SubscriptionDropped(StreamSubscription s, SubscriptionDroppedReason reason, Exception? ex) =>
			dropped.SetResult((reason, ex));
	}

	[Fact]
	public async Task all_filtered_subscription() {
		var stream = _fixture.GetStreamName();

		var events = _fixture.CreateTestEvents(20).ToArray();
		var expectedIds = AllTestResults.ExpectedEventIds(events);

		var appeared = new TaskCompletionSource<bool>();
		var dropped = new TaskCompletionSource<(SubscriptionDroppedReason, Exception?)>();

		var beforeEvents = events.Take(10);
		var afterEvents = events.Skip(10);

		using var enumerator = events.AsEnumerable().GetEnumerator();

		enumerator.MoveNext();

		var allTail = await SubscriptionTestSetup.AllTailAsync(_fixture.Client);

		var result = await _fixture.Client.AppendToStreamAsync(stream, StreamState.NoStream, beforeEvents)
			.WithTimeout();

		using var subscription = await _fixture.Client.SubscribeToAllAsync(FromAll.After(allTail),
				EventAppeared, true, SubscriptionDropped,
				new SubscriptionFilterOptions(
					StreamFilter.Prefix($"$et-{KurrentDBClientFixture.TestEventType}")),
				userCredentials: TestCredentials.Root)
			.WithTimeout();

		result = await _fixture.Client.AppendToStreamAsync(stream, StreamState.Any, afterEvents)
			.WithTimeout();

		await appeared.Task.WithTimeout();

		subscription.Dispose();

		var (reason, ex) = await dropped.Task.WithTimeout();

		Assert.Equal(SubscriptionDroppedReason.Disposed, reason);
		Assert.Null(ex);

		Task EventAppeared(StreamSubscription s, ResolvedEvent e, CancellationToken ct) {
			if (e.OriginalEvent.EventStreamId != $"$et-{KurrentDBClientFixture.TestEventType}") {
				return Task.CompletedTask;
			}

			if (!AllTestResults.IsExpectedEventId(e.Event.EventId, expectedIds)) {
				return Task.CompletedTask;
			}

			try {
				Assert.Equal(enumerator.Current.EventId, e.Event.EventId);
				if (!enumerator.MoveNext()) {
					appeared.TrySetResult(true);
				}
			} catch (Exception ex) {
				appeared.TrySetException(ex);
				throw;
			}

			return Task.CompletedTask;
		}

		void SubscriptionDropped(StreamSubscription s, SubscriptionDroppedReason reason, Exception? ex) =>
			dropped.SetResult((reason, ex));
	}

	public class Fixture : KurrentDBClientFixture {
		public Fixture() : base() {
		}

		protected override Task Given() => Task.CompletedTask;
		protected override Task When() => Task.CompletedTask;
	}

	public Task InitializeAsync() => _fixture.InitializeAsync();
	public Task DisposeAsync() => _fixture.DisposeAsync();
}
