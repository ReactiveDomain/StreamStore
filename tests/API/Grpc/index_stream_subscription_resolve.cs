using System.Collections.Concurrent;
using System.Threading;
using KurrentDB.Client;

namespace ReactiveDomain.StreamStore;

[Trait("Category", "Network")]
public class index_stream_subscription_resolve : ESDBClientFixture {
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

		// A sentinel of the SAME event type, appended after the four, flows through the same $et- index and so must
		// be delivered AFTER them (and after any erroneous re-loop of them, which would sit at earlier positions).
		var sentinel = CreateTestEvents(1, type: eventType).Single();

		var seen = new ConcurrentQueue<Uuid>();
		var reachedFour = new TaskCompletionSource();
		var sentinelSeen = new TaskCompletionSource();
		var delivered = 0;

		var indexTail = await SubscriptionTestSetup.EventTypeIndexTailAsync(Client, eventType);

		await Client.AppendToStreamAsync(streamA, StreamState.NoStream, eventsA).WithTimeout();

		using var subscription = await Client.SubscribeToStreamAsync(indexStream,
				SubscriptionTestSetup.EventTypeIndexSubscribeFrom(indexTail),
				EventAppeared, resolveLinkTos: true, userCredentials: TestCredentials.Root).WithTimeout();

		await Client.AppendToStreamAsync(streamB, StreamState.NoStream, eventsB).WithTimeout();

		await reachedFour.Task.WithTimeout(TimeSpan.FromSeconds(10));

		// Deterministic replacement for a fixed sleep: once the sentinel arrives, any re-delivery of the four has
		// already happened, so the counts below are final.
		var streamC = GetStreamName() + "-c";
		await Client.AppendToStreamAsync(streamC, StreamState.NoStream, [sentinel]).WithTimeout();
		await sentinelSeen.Task.WithTimeout(TimeSpan.FromSeconds(10));

		subscription.Dispose();

		Assert.Equal(4, delivered);
		Assert.Equal(4, seen.Distinct().Count());
		Assert.Equal(4, seen.Count);

		Task EventAppeared(StreamSubscription s, ResolvedEvent e, CancellationToken ct) {
			if (e.Event.EventId == sentinel.EventId) {
				sentinelSeen.TrySetResult();
				return Task.CompletedTask;
			}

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
