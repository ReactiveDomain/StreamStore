using KurrentDB.Client;

namespace PowerModels.Persistence;

internal static class SubscriptionTestSetup {
	public static async Task<StreamPosition> EventTypeIndexTailAsync(KurrentDBClient client) {
		var stream = $"$et-{KurrentDBClientFixture.TestEventType}";
		var tail = await client.ReadStreamAsync(
			Direction.Backwards,
			stream,
			StreamPosition.End,
			maxCount: 1,
			userCredentials: TestCredentials.Root).ToArrayAsync();

		return tail.Length == 0 ? StreamPosition.Start : tail[0].Event.EventNumber;
	}

	public static async Task<Position> AllTailAsync(KurrentDBClient client) {
		var tail = await client.ReadAllAsync(
			Direction.Backwards,
			Position.End,
			maxCount: 1,
			userCredentials: TestCredentials.Root).ToArrayAsync();

		return tail.Length == 0 ? Position.Start : tail[0].OriginalEvent.Position;
	}
}
