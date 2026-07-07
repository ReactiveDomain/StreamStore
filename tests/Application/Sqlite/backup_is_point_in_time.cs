namespace ReactiveDomain.StreamStore;

// Gap 2: point-in-time correctness. The backup must hold exactly the events committed before it ran —
// every earlier event and none written afterwards. Backup and append are both write-loop messages, so
// their order is deterministic: the first batch commits, the backup copies, then the second batch
// commits. The existing take_backup test only asserts a loose lower bound (count >= 5), which would
// pass even if later writes leaked in.
public class backup_is_point_in_time : BackupHarness {
	[Fact]
	public async Task backup_contains_events_written_before_it_and_excludes_those_written_after() {
		const string stream = "point-in-time";

		var before = await AppendEvents(stream, count: 3, expectedVersion: -1 /* NoStream */, seed: 0);

		var backup = NewBackupPath();
		await Streams.TakeBackupAsync(backup, CancellationToken.None);

		// Written after the snapshot; must not appear in the backup.
		var after = await AppendEvents(stream, count: 2, expectedVersion: -2 /* Any */, seed: 100);

		var inBackup = ReadUserEvents(backup);
		AssertSameEvents(before, inBackup);

		var backedUpIds = inBackup.Select(e => e.EventId).ToHashSet();
		Assert.DoesNotContain(after[0].EventId, backedUpIds);
		Assert.DoesNotContain(after[1].EventId, backedUpIds);
	}
}
