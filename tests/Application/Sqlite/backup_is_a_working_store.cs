namespace ReactiveDomain.StreamStore;

// Gap 5b: the backup isn't just a readable blob of rows — it must be a usable event store. This reopens
// the backup file as a fresh Streams service and confirms it is healthy and accepts a new append (so the
// schema, indexes and AUTOINCREMENT state all survived), then verifies the file holds the original
// events plus the new one.
public class backup_is_a_working_store : BackupHarness {
	[Fact]
	public async Task the_backup_file_can_be_reopened_and_written_to() {
		const string stream = "working-store";
		var original = await AppendEvents(stream, count: 3);

		var backup = NewBackupPath();
		await Streams.TakeBackupAsync(backup, CancellationToken.None);

		IReadOnlyList<WrittenEvent> added;
		var reopened = NewStore(backup);
		try {
			Assert.True(reopened.HealthCheck(), "reopened backup should pass a health check");

			// Append a new event through the reopened store, continuing the existing stream (Any). This
			// only succeeds if the copied schema and the UNIQUE dedup index came across intact.
			added = await AppendEvents(stream, count: 1, expectedVersion: -2 /* Any */, seed: 500,
				target: reopened);
		} finally {
			// Dispose checkpoints the WAL into the main file so the read below sees all four events.
			reopened.Dispose();
		}

		AssertSameEvents([..original, ..added], ReadUserEvents(backup));
	}
}
