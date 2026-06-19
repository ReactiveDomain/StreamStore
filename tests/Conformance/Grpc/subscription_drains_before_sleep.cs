using PowerModels.Persistence.Streams;

namespace PowerModels.Persistence;

// Many live subscriptions on one stream, a slow consumer (bounded response buffer), and one append
// per write-loop completion. Wakes coalesce while a subscription is mid-delivery; the drain-before-sleep
// loop must re-read until the cursor is caught up before parking on the semaphore.
[Trait("Category", "LongRunning")]
[Collection("SharedSubscription")]
public sealed class subscription_drains_before_sleep : IDisposable {
	private const int SubCount = 20;
	private const int EventCount = 40;
	private const int FirstLabel = 1000;
	private const long Any = -2;

	private readonly InProcessStreamsHarness _harness = new();

	[Fact]
	public async Task many_subscriptions_receive_every_event_under_bursty_writes() {
		using var cts = new CancellationTokenSource(TimeSpan.FromSeconds(30));
		const string stream = "drain-many-subs";

		var subs = Enumerable.Range(0, SubCount)
			.Select(_ => _harness.SubscribeToStreamLive(stream, cts.Token, responseBuffer: 1))
			.ToList();

		await Task.WhenAll(subs.Select(s => s.WaitCaughtUpAsync(cts.Token)));

		// One event per append: each write-loop completion releases every subscription.
		for (var i = 0; i < EventCount; i++) {
			await _harness.AppendAsync(stream, Any, FirstLabel + i);
		}

		await Task.WhenAll(subs.Select(s => s.WaitForEventCountAsync(EventCount, cts.Token)));

		var expected = Enumerable.Range(FirstLabel, EventCount).Select(i => (long)i).ToArray();
		foreach (var sub in subs) {
			Assert.Equal(expected, sub.DeliveredLabels);
		}

		await cts.CancelAsync();
		await Task.WhenAll(subs.Select(SwallowCancellation));
	}

	private static async Task SwallowCancellation(StreamSubscriptionHandle sub) {
		try {
			await sub.ReadTask;
		} catch (OperationCanceledException) {
			// expected on subscription cancellation
		}

		await sub.DisposeAsync();
	}

	public void Dispose() => _harness.Dispose();
}
