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
		var connection = _writeConnection.State == ConnectionState.Closed
			? new SqliteConnection(_writeConnection.ConnectionString)
			: _writeConnection;
		try {
			connection.Open();
			using var transaction = _writeConnection.BeginTransaction(IsolationLevel.Serializable);
			using var command = new SqliteCommand {
				Connection = _writeConnection, Transaction = transaction,
				CommandText =
					"""
					VACUUM INTO @backupFile
					""",
				Parameters = {
					new SqliteParameter("@backupFile", backupFile.FullName)
				}
			};
		} finally {
			if (_writeConnection.State == ConnectionState.Closed) {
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
