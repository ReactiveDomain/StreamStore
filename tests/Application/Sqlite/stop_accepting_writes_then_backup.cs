namespace ReactiveDomain.StreamStore;

// Refusing writes must not refuse a backup: it still runs and copies every committed event.
public class stop_accepting_writes_then_backup : BackupHarness {
	[Fact]
	public async Task backup_taken_after_writes_stop_still_contains_the_committed_events() {
		var written = await AppendEvents("stop-then-backup", count: 4);

		await Streams.StopAcceptingWrites(CancellationToken.None);

		var backup = NewBackupPath();
		await Streams.TakeBackupAsync(backup, CancellationToken.None);

		backup.Refresh();
		Assert.True(backup.Exists, "backup should be produced after writes stopped");
		AssertSameEvents(written, ReadUserEvents(backup));
	}
}
