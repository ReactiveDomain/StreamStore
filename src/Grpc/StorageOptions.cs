namespace ReactiveDomain.StreamStore.Grpc;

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
	// Upper bound on each writer's read-through stream-header cache. Caps memory for stores with many distinct
	// streams; an evicted header reloads from the DB on the next write to that stream. Sized generously so a
	// typical working set never evicts — lower it if memory matters more than write-path cache hits, or raise
	// it if the hot stream set is larger.
	public const int DefaultHeaderCacheCapacity = 100_000;

	public static StorageOptions ForSqlite(FileInfo databaseFile,
		int headerCacheCapacity = DefaultHeaderCacheCapacity) =>
		new(StorageBackend.Sqlite, databaseFile, null, HeaderCacheCapacity: headerCacheCapacity);

	// schemaPrefixes is the Postgres-only allow-list of ReactiveDomain stream prefixes that map to dedicated
	// schemas (see PrefixedCamelCaseStreamNameBuilder). null/empty leaves every stream in the default `public`
	// schema (feature off). Streams whose prefix is not listed are rejected.
	public static StorageOptions ForPostgres(string connectionString, IReadOnlyList<string>? schemaPrefixes = null,
		int headerCacheCapacity = DefaultHeaderCacheCapacity) =>
		new(StorageBackend.Postgres, null, connectionString, schemaPrefixes, headerCacheCapacity);
}
