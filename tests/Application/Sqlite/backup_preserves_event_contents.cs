namespace ReactiveDomain.StreamStore;

// Gap 3: integrity beyond a row count. A backup with the right number of rows but wrong/garbled payloads
// would pass the existing take_backup test. This asserts the copied user events match what was written on
// id, type, payload bytes and order.
public class backup_preserves_event_contents : BackupHarness {
	[Fact]
	public async Task copied_events_match_the_source_on_id_data_type_and_order() {
		var written = await AppendEvents("contents", count: 6);

		var backup = NewBackupPath();
		await Streams.TakeBackupAsync(backup, CancellationToken.None);

		AssertSameEvents(written, ReadUserEvents(backup));
	}
}
