using KurrentDB.Client;

namespace PowerModels.Persistence;

internal static class SubscriptionTestSetup {
	public static async Task<StreamPosition> EventTypeIndexTailAsync(
		KurrentDBClient client,
		string? eventType = null) {
		var stream = $"$et-{eventType ?? KurrentDBClientFixture.TestEventType}";
		try {
			var tail = await client.ReadStreamAsync(
				Direction.Backwards,
				stream,
				StreamPosition.End,
				maxCount: 1,
				userCredentials: TestCredentials.Root).ToArrayAsync();

			return tail.Length == 0 ? StreamPosition.Start : tail[0].Event.EventNumber;
		} catch (StreamNotFoundException) {
			return StreamPosition.Start;
		}
	}

	public static async Task<Position> AllTailAsync(KurrentDBClient client) {
		var tail = await client.ReadAllAsync(
			Direction.Backwards,
			Position.End,
			maxCount: 1,
			userCredentials: TestCredentials.Root).ToArrayAsync();

		return tail.Length == 0 ? Position.Start : tail[0].OriginalEvent.Position;
	}

	public static FromStream EventTypeIndexSubscribeFrom(StreamPosition tail) =>
		tail == StreamPosition.Start ? FromStream.Start : FromStream.After(tail);
}
