using System;
using System.Collections.Concurrent;
using System.Threading;
using ReactiveDomain;
using ReactiveDomain.Foundation;
using ReactiveDomain.Testing;
using SpreadsheetAdapter;
using Xunit;

namespace ReactiveDomain.StreamStore.Tests;

// #12 goal 2 at the RD surface: SubscribeToAllFiltered with ExcludeSystemEvents delivers only domain events —
// the $ce-/$et-/$streams link records and $ system events are dropped by the host, never crossing the wire.
// The mirror of the raw-gRPC spike, one layer up through the ESDBConnectionWrapper (IStreamStoreConnectionV2).
[Collection(WebDbCollection.Name)]
public class StreamStoreFilteredSubscriptionTests {
	private readonly WebDbConnectionFixture _fixture;
	private readonly IStreamNameBuilder _streamNameBuilder = new PrefixedCamelCaseStreamNameBuilder("UnitTest");

	public StreamStoreFilteredSubscriptionTests(WebDbConnectionFixture fixture) {
		_fixture = fixture;
	}

	[Fact]
	public void subscribe_to_all_filtered_excludes_system_and_linkto_events() {
		// Only the wrapper backends implement the v2 filtered surface; LocalDataStore parity is separate.
		if (_fixture.Connection is not IStreamStoreConnectionV2 conn) {
			return;
		}

		// Unique event type so only this test's events match, without depending on EventId/MsgId conventions.
		var domainType = $"FilterTestDomainEvent_{Guid.NewGuid():N}";
		const int domainCount = 12;
		for (var i = 0; i < domainCount; i++) {
			var stream = _streamNameBuilder.GenerateForAggregate(typeof(TestAggregate), Guid.NewGuid());
			conn.AppendToStream(stream, ExpectedVersion.Any, null,
				new EventData(Guid.NewGuid(), domainType, true, "{}"u8.ToArray(), Array.Empty<byte>()));
		}

		var seen = 0;
		var systemLeaks = new ConcurrentBag<string>();
		var allSeen = new TaskCompletionSource<bool>(TaskCreationOptions.RunContinuationsAsynchronously);

		using var sub = conn.SubscribeToAllFiltered(
			Position.Start,
			evt => {
				if (evt.EventStreamId.StartsWith('$') || evt.EventType.StartsWith('$')) {
					systemLeaks.Add($"{evt.EventStreamId}/{evt.EventType}");
				}

				if (evt.EventType == domainType && Interlocked.Increment(ref seen) == domainCount) {
					allSeen.TrySetResult(true);
				}
			},
			StreamStoreEventFilter.ExcludeSystemEvents());

		Assert.True(allSeen.Task.Wait(TimeSpan.FromSeconds(10)),
			$"Expected all {domainCount} domain events, saw {Interlocked.CompareExchange(ref seen, 0, 0)} on {conn.ConnectionName}");
		Assert.True(systemLeaks.IsEmpty,
			$"filtered $all leaked {systemLeaks.Count} system/link event(s): {string.Join(", ", systemLeaks)}");
	}

	[Fact]
	public void subscribe_to_all_filtered_null_is_the_unfiltered_optout() {
		if (_fixture.Connection is not IStreamStoreConnectionV2 conn) {
			return;
		}

		// One domain event materializes $ce-/$et- link copies. On the exclude-system default those are dropped;
		// with filter:null + resolveLinkTos:true they come back as ProjectedEvent — proving the opt-out restores
		// the raw $all that the default now hides.
		var domainType = $"OptOutEvent_{Guid.NewGuid():N}";
		var stream = _streamNameBuilder.GenerateForAggregate(typeof(TestAggregate), Guid.NewGuid());
		conn.AppendToStream(stream, ExpectedVersion.Any, null,
			new EventData(Guid.NewGuid(), domainType, true, "{}"u8.ToArray(), Array.Empty<byte>()));

		var sawProjected = new TaskCompletionSource<bool>(TaskCreationOptions.RunContinuationsAsynchronously);
		using var sub = conn.SubscribeToAllFiltered(
			Position.Start,
			evt => {
				if (evt is ProjectedEvent) {
					sawProjected.TrySetResult(true);
				}
			},
			filter: null,
			resolveLinkTos: true);

		Assert.True(sawProjected.Task.Wait(TimeSpan.FromSeconds(10)),
			$"unfiltered opt-out delivered no ProjectedEvent copies on {conn.ConnectionName}");
	}
}
