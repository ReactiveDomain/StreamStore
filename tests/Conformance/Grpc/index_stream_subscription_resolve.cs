using System.Collections.Concurrent;
using KurrentDB.Client;

namespace PowerModels.Persistence;

// Regression guard for resolved-link ($ce-/$et-) stream subscriptions. A catch-up subscription to a
// projection stream must resume by the OriginalEvent (the link's) position in that stream, NOT by the
// resolved target event's revision. A regression advanced the cursor by the target revision; with a
// SINGLE source stream the target revision happens to equal the link position so the bug is masked, but
// with MULTIPLE source streams (positions in $et-/$ce- diverge from per-stream revisions) the cursor
// rewinds and the subscription re-delivers in an endless loop. This test uses two source streams so the
// positions diverge, and asserts each event is delivered exactly once.
[Trait("Category", "Network")]
[Trait("Category", "LongRunning")]
[Collection("SharedSubscription")]
public class index_stream_subscription_resolve : KurrentDBClientFixture {
	protected override Task Given() => Task.CompletedTask;
	protected override Task When() => Task.CompletedTask;

	[Fact]
	public async Task event_type_subscription_does_not_reloop_across_streams() {
		var streamA = GetStreamName() + "-a";
		var streamB = GetStreamName() + "-b";

		var seen = new ConcurrentQueue<Uuid>();
		var reachedFour = new TaskCompletionSource();

		var indexTail = await SubscriptionTestSetup.EventTypeIndexTailAsync(Client);

		// Two events on A (revisions 0,1) before subscribing.
		await Client.AppendToStreamAsync(streamA, StreamState.NoStream, CreateTestEvents(2)).WithTimeout();

		using var subscription = await Client.SubscribeToStreamAsync($"$et-{TestEventType}", FromStream.After(indexTail),
			EventAppeared, resolveLinkTos: true, userCredentials: TestCredentials.Root).WithTimeout();

		// Two events on B (revisions 0,1) after subscribing: their $et positions are 2,3 but their source
		// revisions are 0,1 — the exact divergence that made the buggy cursor rewind.
		await Client.AppendToStreamAsync(streamB, StreamState.NoStream, CreateTestEvents(2)).WithTimeout();

		await reachedFour.Task.WithTimeout(TimeSpan.FromSeconds(10));

		// Give any (buggy) re-delivery loop time to produce duplicates, then assert exactly four uniques.
		await Task.Delay(500);
		subscription.Dispose();

		Assert.Equal(4, seen.Count);
		Assert.Equal(4, seen.Distinct().Count());

		Task EventAppeared(StreamSubscription s, ResolvedEvent e, CancellationToken ct) {
			seen.Enqueue(e.Event.EventId);
			if (seen.Count >= 4) {
				reachedFour.TrySetResult();
			}

			return Task.CompletedTask;
		}
	}
}
