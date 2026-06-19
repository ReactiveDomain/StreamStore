namespace PowerModels.Persistence.Grpc;

public enum StorageBackend {
	Sqlite,
	Postgres
}

public sealed record StorageOptions(
	StorageBackend Backend,
	FileInfo? DatabaseFile,
	string? ConnectionString) {
	public static StorageOptions ForSqlite(FileInfo databaseFile) =>
		new(StorageBackend.Sqlite, databaseFile, null);

	public static StorageOptions ForPostgres(string connectionString) =>
		new(StorageBackend.Postgres, null, connectionString);
}
