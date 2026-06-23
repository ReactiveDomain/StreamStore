using PowerModels.Persistence.Grpc;

namespace PowerModels.Persistence.Testing;

public static class StorageTarget {
	public static StorageBackend Backend => StorageBackend.Sqlite;
	public static bool UseExternalKurrentDb => false;
	public const string Name = "Sqlite";
}
