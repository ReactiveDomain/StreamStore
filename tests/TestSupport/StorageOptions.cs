using ReactiveDomain.StreamStore.Storage;

namespace ReactiveDomain.StreamStore.Grpc;

/// <summary>
/// Test-side backward compat shim for StorageOptions. Creates the appropriate IStorageEngine.
/// This lives in TestSupport and is not part of the published packages.
/// </summary>
public enum StorageBackend {
	Sqlite,
	SqliteMulti,
	Postgres
}

public sealed record StorageOptions(
	StorageBackend Backend,
	FileInfo? DatabaseFile,
	string? ConnectionString,
	IReadOnlyList<string>? SchemaPrefixes = null,
	int HeaderCacheCapacity = 100_000,
	DirectoryInfo? DataDirectory = null,
	string? Partition = null) {
	public const int DefaultHeaderCacheCapacity = 100_000;

	public static StorageOptions ForSqlite(FileInfo databaseFile,
		int headerCacheCapacity = DefaultHeaderCacheCapacity) =>
		new(StorageBackend.Sqlite, databaseFile, null, HeaderCacheCapacity: headerCacheCapacity);

	// Multi-database SQLite host over a directory of {id}.db files. Partition is the id the test client is bound
	// to (used to surface that database's Streams for internals-probing tests); null probes the default database.
	public static StorageOptions ForSqliteMultiDb(DirectoryInfo dataDirectory, string? partition = null,
		int headerCacheCapacity = DefaultHeaderCacheCapacity) =>
		new(StorageBackend.SqliteMulti, null, null, HeaderCacheCapacity: headerCacheCapacity,
			DataDirectory: dataDirectory, Partition: partition);

	public static StorageOptions ForPostgres(string connectionString, IReadOnlyList<string>? schemaPrefixes = null,
		int headerCacheCapacity = DefaultHeaderCacheCapacity) =>
		new(StorageBackend.Postgres, null, connectionString, schemaPrefixes, headerCacheCapacity);

	public IStorageEngine CreateEngine() => Backend switch {
		StorageBackend.Sqlite => new SqliteStorageEngine(DatabaseFile
			?? throw new ArgumentException("SQLite storage requires a database file.")),
		// In-process (harness) use of the multi-database backend: a single engine over the default database file.
		StorageBackend.SqliteMulti => new SqliteStorageEngine(new FileInfo(
			Path.Combine((DataDirectory ?? throw new ArgumentException(
				"Multi-database SQLite storage requires a data directory.")).FullName, "streamstore.db"))),
		StorageBackend.Postgres => new PostgresStorageEngine(ConnectionString
			?? throw new ArgumentException("Postgres storage requires a connection string.")),
		_ => throw new ArgumentOutOfRangeException()
	};
}
