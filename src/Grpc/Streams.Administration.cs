using System.Data;
using Microsoft.Data.Sqlite;

// ReSharper disable once CheckNamespace
namespace PowerModels.Persistence.Grpc;

partial class Streams {
	public async Task TakeBackupAsync(FileInfo backupFile, CancellationToken cancellationToken) {
		var tcs = new TaskCompletionSource();
		await _writes.Writer.WriteAsync(new WriteMessage.TakeBackup(backupFile, tcs), cancellationToken);
		await tcs.Task;
	}

	private void TakeBackupInternal(FileInfo backupFile) {
		// Use SQLite's built-in Online Backup API (sqlite3_backup_*, surfaced as BackupDatabase) to copy the
		// database into the backup file. This runs on the single-writer connection (this executes on the write
		// loop, which owns it); if writes were stopped and the connection is closed, open a throwaway connection
		// to the same file for the duration of the backup. Pooling is disabled on the destination so disposing it
		// releases the file handle, letting callers move or delete the backup immediately.
		var reopened = _writeConnection.State == ConnectionState.Closed;
		var source = reopened
			? new SqliteConnection(_writeConnection.ConnectionString)
			: _writeConnection;
		try {
			if (reopened) {
				source.Open();
			}

			using var destination = new SqliteConnection(new SqliteConnectionStringBuilder {
				DataSource = backupFile.FullName,
				Pooling = false
			}.ToString());
			destination.Open();

			source.BackupDatabase(destination);
		} finally {
			if (reopened) {
				source.Dispose();
			}
		}
	}

	public async Task StopAcceptingWrites(CancellationToken cancellationToken) {
		var tcs = new TaskCompletionSource();
		await _writes.Writer.WriteAsync(new WriteMessage.StopAcceptingWrites(tcs), cancellationToken);
		await tcs.Task;
	}

	private void StopAcceptingWritesInternal() => _writeConnection.Close();
}
