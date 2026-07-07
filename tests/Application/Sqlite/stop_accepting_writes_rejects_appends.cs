namespace ReactiveDomain.StreamStore;

// StopAcceptingWrites closes the single-writer connection; subsequent appends must fail rather than
// silently reopening or corrupting state. BackupTests/stop_accepting_writes_then_backup covers backup
// after the close; this covers the write-rejection half of the contract.
public class stop_accepting_writes_rejects_appends : BackupHarness {
	[Fact]
	public async Task append_after_writes_stop_is_rejected() {
		await AppendEvents("before-stop", count: 2);

		await Streams.StopAcceptingWrites(CancellationToken.None);

		await Assert.ThrowsAsync<InvalidOperationException>(
			() => AppendEvents("after-stop", count: 1));
	}
}
