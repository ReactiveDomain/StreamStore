using System.Data;
using System.Data.Common;
using Grpc.Core;
using Microsoft.Data.Sqlite;

// ReSharper disable once CheckNamespace
namespace ReactiveDomain.StreamStore.Grpc;

partial class Streams {
	public async Task TakeBackupAsync(FileInfo backupFile, CancellationToken cancellationToken) {
		if (_backend == StorageBackend.Postgres) {
			throw new RpcException(new Status(StatusCode.Unimplemented,
				"TakeBackup is not supported on PostgreSQL. Use pg_dump or your platform backup tooling."));
		}

		var tcs = new TaskCompletionSource();
		await PublicWriter.Enqueue(new WriteMessage.TakeBackup(backupFile, tcs));
		await tcs.Task;
	}

	private void TakeBackupInternal(FileInfo backupFile) {
		if (_backend != StorageBackend.Sqlite) {
			throw new InvalidOperationException("TakeBackup is only supported on SQLite.");
		}

		var sqliteWriteConnection = (SqliteConnection)PublicWriter.Connection;
		var reopened = sqliteWriteConnection.State == ConnectionState.Closed;
		var source = reopened
			? new SqliteConnection(sqliteWriteConnection.ConnectionString)
			: sqliteWriteConnection;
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
		await PublicWriter.Enqueue(new WriteMessage.StopAcceptingWrites(tcs));
		await tcs.Task;
	}

	// Closes every partition's write connection so all subsequent appends fail (used to simulate a stopped node).
	private void StopAcceptingWritesInternal() {
		foreach (var writer in _writers.Values) {
			writer.Connection.Close();
		}
	}
}
