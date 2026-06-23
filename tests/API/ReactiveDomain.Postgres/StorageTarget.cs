using PowerModels.Persistence.Grpc;

namespace PowerModels.Persistence.Testing;

public static class StorageTarget {
	public static StorageBackend Backend => StorageBackend.Postgres;
	public static bool UseExternalKurrentDb => false;
	public const string Name = "Postgres";
}