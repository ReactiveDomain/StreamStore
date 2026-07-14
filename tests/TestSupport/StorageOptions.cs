using ReactiveDomain.StreamStore.Storage;

namespace ReactiveDomain.StreamStore.Grpc;

/// <summary>
/// Test-side backward compat shim for StorageOptions. Creates the appropriate IStorageEngine.
/// This lives in TestSupport and is not part of the published packages.
/// </summary>
public enum StorageBackend {
	Sqlite,
	Postgres
}

public sealed record StorageOptions(
	StorageBackend Backend,
	FileInfo? DatabaseFile,
	string? ConnectionString,
	IReadOnlyList<string>? SchemaPrefixes = null,
	int HeaderCacheCapacity = 100_000) {
	public const int DefaultHeaderCacheCapacity = 100_000;

	public static StorageOptions ForSqlite(FileInfo databaseFile,
		int headerCacheCapacity = DefaultHeaderCacheCapacity) =>
		new(StorageBackend.Sqlite, databaseFile, null, HeaderCacheCapacity: headerCacheCapacity);

	public static StorageOptions ForPostgres(string connectionString, IReadOnlyList<string>? schemaPrefixes = null,
		int headerCacheCapacity = DefaultHeaderCacheCapacity) =>
		new(StorageBackend.Postgres, null, connectionString, schemaPrefixes, headerCacheCapacity);

	public IStorageEngine CreateEngine() => Backend switch {
		StorageBackend.Sqlite => new SqliteStorageEngine(DatabaseFile
			?? throw new ArgumentException("SQLite storage requires a database file.")),
		StorageBackend.Postgres => new PostgresStorageEngine(ConnectionString
			?? throw new ArgumentException("Postgres storage requires a connection string.")),
		_ => throw new ArgumentOutOfRangeException()
	};
}
