using ReactiveDomain.StreamStore.Grpc;

namespace ReactiveDomain.StreamStore.Testing;

public static class StorageTarget {
	// External target: tests run against a real KurrentDB instance, not a StreamStore host,
	// so Backend is never consulted (every consumer checks UseExternalKurrentDb first).
	// The value below is an arbitrary placeholder.
	public static StorageBackend Backend => StorageBackend.Sqlite;
	public static bool UseExternalKurrentDb => true;
	public static bool UseLocalDataStore => false;
	public const string Name = "KurrentDB";
}
