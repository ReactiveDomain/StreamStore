using KurrentDB.Client;
using Microsoft.Data.Sqlite;

namespace PowerModels.Persistence;

[Trait("Category", "Network")]
public class take_backup : IClassFixture<take_backup.Fixture> {
	private readonly Fixture _fixture;

	public take_backup(Fixture fixture) {
		_fixture = fixture;
	}

	[Fact]
	public async Task copies_committed_events_into_the_backup_file() {
		var stream = _fixture.GetStreamName();
		await _fixture.Client.AppendToStreamAsync(stream, StreamState.NoStream, _fixture.CreateTestEvents(5));

		var backupFile = new FileInfo(Path.Combine(Path.GetTempPath(), $"streamstore-backup-{Guid.NewGuid():N}.db"));
		try {
			await _fixture.Streams.TakeBackupAsync(backupFile, CancellationToken.None);

			backupFile.Refresh();
			Assert.True(backupFile.Exists, "VACUUM INTO should have produced the backup file");

			// Open the backup as an independent database and confirm the committed events are present.
			// Pooling off so disposing the connection releases the file handle and the finally can delete it.
			await using var connection = new SqliteConnection(new SqliteConnectionStringBuilder {
				DataSource = backupFile.FullName,
				Mode = SqliteOpenMode.ReadOnly,
				Pooling = false
			}.ToString());
			await connection.OpenAsync();

			await using var command = connection.CreateCommand();
			command.CommandText = "SELECT COUNT(*) FROM messages";
			var count = (long)(await command.ExecuteScalarAsync())!;

			// 5 user events were written (each also writes a $et- index link row), so the copy holds >= 5.
			Assert.True(count >= 5, $"expected the backup to contain the committed events, found {count} rows");
		} finally {
			backupFile.Refresh();
			if (backupFile.Exists) {
				backupFile.Delete();
			}
		}
	}

	public class Fixture : KurrentDBClientFixture {
		protected override Task Given() => Task.CompletedTask;
		protected override Task When() => Task.CompletedTask;
	}
}
