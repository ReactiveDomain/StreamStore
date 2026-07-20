using System.Collections.Concurrent;
using KurrentDB.Client;

namespace ReactiveDomain.StreamStore;

// SPIKE (#12 goal 1): prove the host can serve an $all read that excludes system + link-to events
// server-side, so RD read models don't pull the $ce-/$et-/$streams copies + system events only to drop them
// client-side. Mechanism: SubscribeToAll(resolveLinkTos: false) + EventTypeFilter.ExcludeSystemEvents()
// (regex ^[^$].* on m.type). Runs on whichever backend the lane targets (Sqlite here; Postgres proves parity).
public class spike_exclude_system_filter : IAsyncLifetime {
	private readonly Fixture _fixture = new();
	private const string DomainType = "SpikeDomainEvent";
	private const int DomainCount = 15;

	public Task InitializeAsync() => _fixture.InitializeAsync();
	public Task DisposeAsync() => _fixture.DisposeAsync();

	[Fact]
	public async Task all_read_excludes_system_and_linkto_events_serverside() {
		// Append DomainCount domain events, each to its own user stream. Every append also materializes
		// $ce-<category>, $et-<type> and (first-in-stream) $streams link records, plus metadata — exactly the
		// traffic goal 1 wants the server to withhold from a filtered $all.
		var myIds = new HashSet<Uuid>();
		foreach (var e in _fixture.CreateTestEvents(DomainCount, DomainType)) {
			myIds.Add(e.EventId);
			await _fixture.Client.AppendToStreamAsync($"spike_{Guid.NewGuid():n}", StreamState.NoStream, [e]);
		}

		var seen = 0;
		var systemLeaks = new ConcurrentBag<string>();
		var allSeen = new TaskCompletionSource<bool>(TaskCreationOptions.RunContinuationsAsynchronously);

		using var subscription = await _fixture.Client.SubscribeToAllAsync(
			FromAll.Start,
			EventAppeared,
			resolveLinkTos: false,
			filterOptions: new SubscriptionFilterOptions(EventTypeFilter.ExcludeSystemEvents(), 5, Checkpoint))
			.WithTimeout();

		await allSeen.Task.WithTimeout();

		// The load-bearing assertion: nothing system or link-to ever crossed the wire.
		Assert.True(systemLeaks.IsEmpty,
			$"server delivered {systemLeaks.Count} system/link event(s): {string.Join(", ", systemLeaks.Distinct().Take(10))}");
		return;

		Task EventAppeared(StreamSubscription _, ResolvedEvent e, CancellationToken ct) {
			var rec = e.OriginalEvent; // resolveLinkTos:false => this is the raw record, not a resolved target
			if (rec.EventStreamId.StartsWith('$') || rec.EventType.StartsWith('$')) {
				systemLeaks.Add($"{rec.EventStreamId}/{rec.EventType}");
			}

			if (rec.EventType == DomainType && myIds.Contains(rec.EventId) && Interlocked.Increment(ref seen) == DomainCount) {
				allSeen.TrySetResult(true);
			}

			return Task.CompletedTask;
		}

		static Task Checkpoint(StreamSubscription _, Position position, CancellationToken ct) => Task.CompletedTask;
	}

	public class Fixture : ESDBClientFixture {
		protected override Task Given() => Task.CompletedTask;
		protected override Task When() => Task.CompletedTask;
	}
}
