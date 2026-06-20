using System.Collections.Concurrent;
using System.Threading;
using KurrentDB.Client;

namespace PowerModels.Persistence;

[Trait("Category", "Network")]
public class index_stream_subscription_resolve : KurrentDBClientFixture {
	protected override Task Given() => Task.CompletedTask;
	protected override Task When() => Task.CompletedTask;

	[Fact]
	public async Task event_type_subscription_does_not_reloop_across_streams() {
		var eventType = $"idx{Guid.NewGuid():N}";
		var streamA = GetStreamName() + "-a";
		var streamB = GetStreamName() + "-b";
		var eventsA = CreateTestEvents(2, type: eventType).ToArray();
		var eventsB = CreateTestEvents(2, type: eventType).ToArray();
		var expectedIds = AllTestResults.ExpectedEventIds(eventsA.Concat(eventsB));
		var indexStream = $"$et-{eventType}";

		var seen = new ConcurrentQueue<Uuid>();
		var reachedFour = new TaskCompletionSource();
		var delivered = 0;

		var indexTail = await SubscriptionTestSetup.EventTypeIndexTailAsync(Client, eventType);

		await Client.AppendToStreamAsync(streamA, StreamState.NoStream, eventsA).WithTimeout();

		using var subscription = await Client.SubscribeToStreamAsync(indexStream,
				SubscriptionTestSetup.EventTypeIndexSubscribeFrom(indexTail),
				EventAppeared, resolveLinkTos: true, userCredentials: TestCredentials.Root).WithTimeout();

		await Client.AppendToStreamAsync(streamB, StreamState.NoStream, eventsB).WithTimeout();

		await reachedFour.Task.WithTimeout(TimeSpan.FromSeconds(10));

		await Task.Delay(500);
		subscription.Dispose();

		Assert.Equal(4, delivered);
		Assert.Equal(4, seen.Distinct().Count());
		Assert.Equal(4, seen.Count);

		Task EventAppeared(StreamSubscription s, ResolvedEvent e, CancellationToken ct) {
			if (!AllTestResults.IsExpectedEventId(e.Event.EventId, expectedIds)) {
				return Task.CompletedTask;
			}

			seen.Enqueue(e.Event.EventId);
			if (Interlocked.Increment(ref delivered) >= 4) {
				reachedFour.TrySetResult();
			}

			return Task.CompletedTask;
		}
	}
}
