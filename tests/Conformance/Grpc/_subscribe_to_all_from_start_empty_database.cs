using KurrentDB.Client;

namespace PowerModels.Persistence;

// FromAll.Start empty-database probe must run before other LongRunning tests append user events
// to the shared store. Leading '_' keeps this class first in xUnit's serial SharedSubscription order.
[Trait("Category", "LongRunning")]
[Collection("SharedSubscription")]
public class _subscribe_to_all_from_start_empty_database : IAsyncLifetime {
	private readonly Fixture _fixture;

	public _subscribe_to_all_from_start_empty_database(ITestOutputHelper outputHelper) {
		_fixture = new Fixture();
	}

	[Fact]
	public async Task subscribe_to_empty_database() {
		var appeared = new TaskCompletionSource<bool>();
		var dropped = new TaskCompletionSource<(SubscriptionDroppedReason, Exception?)>();

		using var subscription = await _fixture.Client.SubscribeToAllAsync(FromAll.Start,
				EventAppeared, false, SubscriptionDropped)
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
		protected override Task Given() =>
			AllStreamTestSetup.EnsureMetadataAsync(
				Client,
				new StreamMetadata(acl: new StreamAcl(SystemRoles.All)));

		protected override Task When() => Task.CompletedTask;
	}

	public Task InitializeAsync() => _fixture.InitializeAsync();
	public Task DisposeAsync() => _fixture.DisposeAsync();
}
