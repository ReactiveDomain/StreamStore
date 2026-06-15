using KurrentDB.Client;

namespace PowerModels.Persistence;

internal static class TestEventExtensions {
	public static IEnumerable<EventRecord> AsResolvedTestEvents(this IEnumerable<ResolvedEvent> events) {
		ArgumentNullException.ThrowIfNull(events);
		return events.Where(x => x.Event.EventType == KurrentDBClientFixture.TestEventType)
			.Select(x => x.Event);
	}
}
