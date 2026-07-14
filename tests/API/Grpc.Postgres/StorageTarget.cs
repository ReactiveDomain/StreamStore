using ReactiveDomain.StreamStore.Grpc;

namespace ReactiveDomain.StreamStore.Testing;

public static class StorageTarget {
	public static StorageBackend Backend => StorageBackend.Postgres;
	public static bool UseExternalKurrentDb => false;
	public static string? Partition => null;
	public const string Name = "Postgres";
}