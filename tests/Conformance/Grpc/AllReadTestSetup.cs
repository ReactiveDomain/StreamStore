using KurrentDB.Client;

namespace PowerModels.Persistence;

internal static class AllReadTestSetup {
	public static async Task<(Position First, Position Last)> StreamGlobalPositions(
		KurrentDBClient client,
		string streamName) {
		var first = await client
			.ReadStreamAsync(Direction.Forwards, streamName, StreamPosition.Start, maxCount: 1)
			.FirstAsync();
		var last = await client
			.ReadStreamAsync(Direction.Backwards, streamName, StreamPosition.End, maxCount: 1)
			.FirstAsync();
		return (first.OriginalEvent.Position, last.OriginalEvent.Position);
	}

	public static async Task<Position> GlobalTailPosition(KurrentDBClient client) {
		var last = await client.ReadAllAsync(Direction.Backwards, Position.End, maxCount: 1)
			.ToArrayAsync();
		return last.Length == 0 ? Position.Start : last[0].OriginalEvent.Position;
	}

	public static Position After(Position position) =>
		new(position.CommitPosition + 1, position.PreparePosition + 1);
}
