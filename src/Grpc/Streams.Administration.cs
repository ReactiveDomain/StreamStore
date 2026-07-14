using Grpc.Core;

// ReSharper disable once CheckNamespace
namespace ReactiveDomain.StreamStore.Grpc;

partial class Streams {
	public async Task TakeBackupAsync(FileInfo backupFile, CancellationToken cancellationToken) {
		if (!_engine.SupportsBackup) {
			throw new RpcException(new Status(StatusCode.Unimplemented,
				"TakeBackup is not supported on PostgreSQL. Use pg_dump or your platform backup tooling."));
		}

		var tcs = new TaskCompletionSource();
		await DefaultWriter.Enqueue(new WriteMessage.TakeBackup(backupFile, tcs));
		await tcs.Task;
	}

	private void TakeBackupInternal(FileInfo backupFile) {
		_engine.Backup(DefaultWriter.Connection, backupFile, _logger);
	}

	public async Task StopAcceptingWrites(CancellationToken cancellationToken) {
		var tcs = new TaskCompletionSource();
		await DefaultWriter.Enqueue(new WriteMessage.StopAcceptingWrites(tcs));
		await tcs.Task;
	}

	// Closes every partition's write connection so all subsequent appends fail (used to simulate a stopped node).
	private void StopAcceptingWritesInternal() {
		foreach (var writer in _writers.Values) {
			writer.Connection.Close();
		}
	}
}
