using Microsoft.Data.Sqlite;
using ReactiveDomain.StreamStore.Storage;

namespace ReactiveDomain.StreamStore;

// Other tests clear every SQLite pool in the process, which would discard the connection this one expects back.
[Collection("Sequential")]
public sealed class sqlite_writer_connection : IDisposable {
	private readonly DirectoryInfo _directory = Directory.CreateTempSubdirectory("streamstore-writer");

	[Fact]
	public void a_released_write_connection_is_reused_with_its_settings() {
		using var engine = new SqliteStorageEngine(new FileInfo(Path.Combine(_directory.FullName, "store.db")));

		var first = OpenPrepared(engine);
		var handle = first.Handle;
		first.Dispose();

		using var second = OpenPrepared(engine);
		Assert.Same(handle, second.Handle);
		Assert.Equal(1L, Pragma(second, "synchronous")); // NORMAL
		Assert.Equal(-131072L, Pragma(second, "cache_size"));
	}

	[Fact]
	public void a_read_connection_does_not_take_the_writers_cache() {
		using var engine = new SqliteStorageEngine(new FileInfo(Path.Combine(_directory.FullName, "store.db")));
		OpenPrepared(engine).Dispose(); // creates the file, which a read connection does not

		using var read = (SqliteConnection)engine.OpenReadConnection();
		var before = Pragma(read, "cache_size");
		engine.PreparePartitionConnection(read, "main");

		Assert.NotEqual(-131072L, before);
		Assert.Equal(before, Pragma(read, "cache_size"));
	}

	private static SqliteConnection OpenPrepared(SqliteStorageEngine engine) {
		var connection = (SqliteConnection)engine.CreateWriteConnection("main");
		connection.Open();
		engine.PrepareWriteConnection(connection, "main");
		return connection;
	}

	private static long Pragma(SqliteConnection connection, string name) {
		using var command = connection.CreateCommand();
		command.CommandText = $"PRAGMA {name};";
		return (long)command.ExecuteScalar()!;
	}

	public void Dispose() => _directory.Delete(recursive: true);
}
