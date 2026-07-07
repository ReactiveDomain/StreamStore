namespace ReactiveDomain.StreamStore;

// Gap 4: pins a behavior change introduced by moving from `VACUUM INTO` to the built-in Online Backup
// API. `VACUUM INTO` fails if the destination file already exists; BackupDatabase opens the destination
// and overwrites it. So a second backup to the same path now succeeds and reflects the newer state.
public class backup_overwrites_existing_file : BackupHarness {
	[Fact]
	public async Task second_backup_to_the_same_path_succeeds_and_reflects_the_latest_state() {
		const string stream = "overwrite";
		var backup = NewBackupPath();

		var first = await AppendEvents(stream, count: 3, expectedVersion: -1 /* NoStream */, seed: 0);
		await Streams.TakeBackupAsync(backup, CancellationToken.None);
		AssertSameEvents(first, ReadUserEvents(backup));

		// Append more, then back up again over the existing, non-empty backup file.
		var second = await AppendEvents(stream, count: 2, expectedVersion: -2 /* Any */, seed: 100);
		await Streams.TakeBackupAsync(backup, CancellationToken.None);

		AssertSameEvents([..first, ..second], ReadUserEvents(backup));
	}
}
