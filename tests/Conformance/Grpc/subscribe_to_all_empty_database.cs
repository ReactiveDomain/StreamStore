using KurrentDB.Client;

namespace PowerModels.Persistence;

// Empty-store $all subscription edge cases — require an isolated database so parallel shared-host
// tests cannot deliver foreign user events while the subscription is parked.
[Trait("Category", "DedicatedDatabase")]
public class subscribe_to_all_empty_database : IAsyncLifetime {
	private readonly Fixture _fixture;

	public subscribe_to_all_empty_database() {
		_fixture = new Fixture();
	}

	[Fact]
	public async Task subscribe_to_empty_database_from_end() {
		var appeared = new TaskCompletionSource<bool>();
		var dropped = new TaskCompletionSource<(SubscriptionDroppedReason, Exception?)>();

		using var subscription = await _fixture.Client
			.SubscribeToAllAsync(FromAll.End, EventAppeared, false, SubscriptionDropped)
			.WithTimeout();

		Assert.False(appeared.Task.IsCompleted);

		if (dropped.Task.IsCompleted) {
			Assert.False(dropped.Task.IsCompleted, (await dropped.Task).ToString());
		}

		subscription.Dispose();

		var (reason, ex) = await dropped.Task.WithTimeout();

		Assert.Equal(SubscriptionDroppedReason.Disposed, reason);
		Assert.Null(ex);

		Task EventAppeared(StreamSubscription s, ResolvedEvent e, CancellationToken ct) {
			if (!SystemStreams.IsSystemStream(e.OriginalStreamId)) {
				appeared.TrySetResult(true);
			}

			return Task.CompletedTask;
		}

		void SubscriptionDropped(StreamSubscription s, SubscriptionDroppedReason reason, Exception? ex) =>
			dropped.SetResult((reason, ex));
	}

	[Fact]
	public async Task subscribe_to_empty_database_after_tail() {
		var appeared = new TaskCompletionSource<bool>();
		var dropped = new TaskCompletionSource<(SubscriptionDroppedReason, Exception?)>();
		var tail = await AllReadTestSetup.GlobalTailPosition(_fixture.Client);

		using var subscription = await _fixture.Client
			.SubscribeToAllAsync(FromAll.After(tail), EventAppeared, false, SubscriptionDropped)
			.WithTimeout();

		Assert.False(appeared.Task.IsCompleted);

		if (dropped.Task.IsCompleted) {
			Assert.False(dropped.Task.IsCompleted, (await dropped.Task).ToString());
		}

		subscription.Dispose();

		var (reason, ex) = await dropped.Task.WithTimeout();

		Assert.Equal(SubscriptionDroppedReason.Disposed, reason);
		Assert.Null(ex);

		Task EventAppeared(StreamSubscription s, ResolvedEvent e, CancellationToken ct) {
			if (!SystemStreams.IsSystemStream(e.OriginalStreamId)) {
				appeared.TrySetResult(true);
			}

			return Task.CompletedTask;
		}

		void SubscriptionDropped(StreamSubscription s, SubscriptionDroppedReason reason, Exception? ex) =>
			dropped.SetResult((reason, ex));
	}

	public class Fixture : KurrentDBClientFixture {
		protected override bool RequiresDedicatedDatabase => true;

		protected override Task Given() => Task.CompletedTask;

		protected override Task When() => Task.CompletedTask;
	}

	public Task InitializeAsync() => _fixture.InitializeAsync();
	public Task DisposeAsync() => _fixture.DisposeAsync();
}
