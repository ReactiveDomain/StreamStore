using KurrentDB.Client;

namespace ReactiveDomain.StreamStore;

/// <summary>
/// Filters $all reads and subscription deliveries to the expected user events while preserving
/// global log order. Extra events from other tests (and their link-tos) are ignored.
/// </summary>
internal static class AllTestResults {
	public static IReadOnlySet<Uuid> ExpectedEventIds(IEnumerable<EventData> expected) =>
		expected.Select(e => e.EventId).ToHashSet();

	public static bool IsExpectedEventId(Uuid eventId, IReadOnlySet<Uuid> expectedIds) =>
		expectedIds.Contains(eventId);

	public static bool IsExpectedAllEvent(ResolvedEvent resolved, IReadOnlySet<Uuid> expectedIds) =>
		expectedIds.Contains(resolved.Event.EventId)
		|| expectedIds.Contains(resolved.OriginalEvent.EventId);

	public static IEnumerable<EventRecord> FilterToExpectedRecords(
		this IEnumerable<ResolvedEvent> events,
		IEnumerable<EventData> expected) {
		var expectedIds = ExpectedEventIds(expected);
		return events
			.Where(e => IsExpectedAllEvent(e, expectedIds))
			.Select(e => expectedIds.Contains(e.Event.EventId) ? e.Event : e.OriginalEvent);
	}

	public static IEnumerable<EventRecord> FilterToExpectedRecords(
		this IEnumerable<EventRecord> events,
		IEnumerable<EventData> expected) {
		var expectedIds = ExpectedEventIds(expected);
		return events.Where(e => expectedIds.Contains(e.EventId));
	}

	public static int CountExpectedRecords(
		this IEnumerable<EventRecord> events,
		IEnumerable<EventData> expected) =>
		events.FilterToExpectedRecords(expected).Count();
}
