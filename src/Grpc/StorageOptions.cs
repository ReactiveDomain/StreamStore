namespace PowerModels.Persistence.Grpc;

public enum StorageBackend {
	Sqlite,
	Postgres
}

public sealed record StorageOptions(
	StorageBackend Backend,
	FileInfo? DatabaseFile,
	string? ConnectionString,
	IReadOnlyList<string>? SchemaPrefixes = null) {
	public static StorageOptions ForSqlite(FileInfo databaseFile) =>
		new(StorageBackend.Sqlite, databaseFile, null);

	// schemaPrefixes is the Postgres-only allow-list of ReactiveDomain stream prefixes that map to dedicated
	// schemas (see PrefixedCamelCaseStreamNameBuilder). null/empty leaves every stream in the default `public`
	// schema (feature off). Streams whose prefix is not listed are rejected.
	public static StorageOptions ForPostgres(string connectionString, IReadOnlyList<string>? schemaPrefixes = null) =>
		new(StorageBackend.Postgres, null, connectionString, schemaPrefixes);
}
