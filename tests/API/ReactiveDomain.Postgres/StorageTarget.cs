using PowerModels.Persistence.Grpc;

namespace PowerModels.Persistence.Testing;

public static class StorageTarget {
	public static StorageBackend Backend => StorageBackend.Postgres;
	public static bool UseExternalKurrentDb => false;
	public static bool UseLocalDataStore => false;
	public const string Name = "Postgres";
}