using KurrentDB.Client;

namespace ReactiveDomain.StreamStore;

internal static class TestEventExtensions {
	public static IEnumerable<EventRecord> AsResolvedTestEvents(this IEnumerable<ResolvedEvent> events) =>
		events.Where(x => x.Event.EventType == ESDBClientFixture.TestEventType)
			.Select(x => x.Event);

	public static IEnumerable<EventRecord> AsResolvedTestEvents(
		this IEnumerable<ResolvedEvent> events,
		IEnumerable<EventData> expected) =>
		events.FilterToExpectedRecords(expected);
}
