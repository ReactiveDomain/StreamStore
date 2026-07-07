using Microsoft.Data.Sqlite;

namespace ReactiveDomain.StreamStore;

/// <summary>
/// Diagnostic probe (not a product test). Replicates the connection setup used by
/// <c>Streams</c> to isolate the subscription live-delivery bug: does a read connection
/// that was opened BEFORE a write observe that write via a later (fresh, deferred)
/// transaction? If yes, the bug is in the subscription wake/loop logic, not WAL visibility.
/// </summary>
[Trait("Category", "Diagnostic")]
public class wal_visibility_probe : IDisposable {
	private readonly string _path = Path.Combine(Path.GetTempPath(), $"wal-probe-{Guid.NewGuid():n}.db");

	private string WriterConnString => new SqliteConnectionStringBuilder {
		DataSource = _path,
		Mode = SqliteOpenMode.ReadWriteCreate,
		Pooling = false
	}.ToString();

	private string ReaderConnString => new SqliteConnectionStringBuilder {
		DataSource = _path,
		Mode = SqliteOpenMode.ReadWrite, // matches the current fix
		Pooling = true
	}.ToString();

	private long CountVia(SqliteConnection reader) {
		using var tx = reader.BeginTransaction(deferred: true);
		using var cmd = reader.CreateCommand();
		cmd.Transaction = tx;
		cmd.CommandText = "SELECT COUNT(*) FROM t;";
		return (long)cmd.ExecuteScalar()!;
	}

	private static void Insert(SqliteConnection writer) {
		using var cmd = writer.CreateCommand();
		cmd.CommandText = "INSERT INTO t DEFAULT VALUES;";
		cmd.ExecuteNonQuery();
	}

	[Fact]
	public void reader_opened_before_write_sees_later_commits() {
		using var writer = new SqliteConnection(WriterConnString);
		writer.Open();
		using (var init = writer.CreateCommand()) {
			init.CommandText = "PRAGMA journal_mode = WAL; CREATE TABLE t (id INTEGER PRIMARY KEY AUTOINCREMENT);";
			init.ExecuteNonQuery();
		}

		// Open the reader BEFORE any data is written (mirrors a subscription opening its
		// connection, then catching up on an empty/initial DB, then waiting).
		using var reader = new SqliteConnection(ReaderConnString);
		reader.Open();

		var atOpen = CountVia(reader);

		// Now a "live" write happens AFTER the reader was opened.
		Insert(writer);
		var afterFirst = CountVia(reader);

		// And another.
		Insert(writer);
		var afterSecond = CountVia(reader);

		// The decisive assertions: a pre-opened reader must see post-open commits.
		Assert.Equal(0, atOpen);
		Assert.Equal(1, afterFirst);
		Assert.Equal(2, afterSecond);
	}

	public void Dispose() {
		SqliteConnection.ClearAllPools();
		try { File.Delete(_path); } catch { /* best effort */ }
		try { File.Delete(_path + "-wal"); } catch { /* best effort */ }
		try { File.Delete(_path + "-shm"); } catch { /* best effort */ }
	}
}
