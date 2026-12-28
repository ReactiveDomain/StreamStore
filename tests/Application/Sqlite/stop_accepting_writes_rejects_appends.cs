namespace ReactiveDomain.StreamStore;

// The write-rejection half of StopAcceptingWrites; stop_accepting_writes_then_backup covers backup afterwards.
public class stop_accepting_writes_rejects_appends : BackupHarness {
	[Fact]
	public async Task append_after_writes_stop_is_rejected() {
		await AppendEvents("before-stop", count: 2);

		await Streams.StopAcceptingWrites(CancellationToken.None);

		await Assert.ThrowsAsync<InvalidOperationException>(
			() => AppendEvents("after-stop", count: 1));
	}
}
