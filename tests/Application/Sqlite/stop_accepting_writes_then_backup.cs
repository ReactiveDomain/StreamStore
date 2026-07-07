namespace ReactiveDomain.StreamStore;

// Gap 1: the closed-connection branch of TakeBackupInternal. StopAcceptingWrites closes the single
// writer connection; a backup taken afterwards must reopen a throwaway connection to the same file and
// still copy every committed event. Nothing else in the suite exercises this branch.
public class stop_accepting_writes_then_backup : BackupHarness {
	[Fact]
	public async Task backup_taken_after_writes_stop_still_contains_the_committed_events() {
		var written = await AppendEvents("stop-then-backup", count: 4);

		await Streams.StopAcceptingWrites(CancellationToken.None);

		var backup = NewBackupPath();
		await Streams.TakeBackupAsync(backup, CancellationToken.None);

		backup.Refresh();
		Assert.True(backup.Exists, "backup should be produced even though the writer connection was closed");
		AssertSameEvents(written, ReadUserEvents(backup));
	}
}
