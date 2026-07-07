namespace ReactiveDomain.StreamStore;

// Gap 5a: backing up a database with no events should still produce a valid, queryable copy with the
// schema in place and zero rows — not a missing or malformed file.
public class backup_of_empty_database : BackupHarness {
	[Fact]
	public async Task backup_of_a_store_with_no_events_is_a_valid_empty_copy() {
		var backup = NewBackupPath();
		await Streams.TakeBackupAsync(backup, CancellationToken.None);

		backup.Refresh();
		Assert.True(backup.Exists, "an empty store should still produce a backup file");

		// The messages table exists (schema copied) and holds no rows.
		Assert.Equal(0, CountMessages(backup));
		Assert.Empty(ReadUserEvents(backup));
	}
}
