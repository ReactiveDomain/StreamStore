using KurrentDB.Client;

namespace PowerModels.Persistence;

internal static class TestEventExtensions {
	public static IEnumerable<EventRecord> AsResolvedTestEvents(this IEnumerable<ResolvedEvent> events) =>
		events.Where(x => x.Event.EventType == KurrentDBClientFixture.TestEventType)
			.Select(x => x.Event);

	public static IEnumerable<EventRecord> AsResolvedTestEvents(
		this IEnumerable<ResolvedEvent> events,
		IEnumerable<EventData> expected) =>
		events.FilterToExpectedRecords(expected);
}
