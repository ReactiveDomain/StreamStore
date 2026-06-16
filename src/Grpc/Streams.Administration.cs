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
		// VACUUM INTO cannot run inside a transaction, so issue it directly. It runs on the single-writer
		// connection (this executes on the write loop, which owns it); if writes were stopped and the
		// connection is closed, open a throwaway connection to the same file for the duration of the backup.
		var reopened = _writeConnection.State == ConnectionState.Closed;
		var connection = reopened
			? new SqliteConnection(_writeConnection.ConnectionString)
			: _writeConnection;
		try {
			if (reopened) {
				connection.Open();
			}

			using var command = new SqliteCommand {
				Connection = connection,
				CommandText =
					// language=SQLite
					"VACUUM INTO @backupFile",
				Parameters = {
					new SqliteParameter("@backupFile", backupFile.FullName)
				}
			};

			command.ExecuteNonQueryLogged(_logger);
		} finally {
			if (reopened) {
				connection.Dispose();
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
