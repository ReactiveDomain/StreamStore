using ReactiveDomain.StreamStore.Grpc;

namespace ReactiveDomain.StreamStore.Testing;

public static class StorageTarget {
	// Local target: the suite runs against an in-process LocalDataStore (ReactiveDomain.StreamStore.DataStore),
	// not a StreamStore host, so Backend/UseExternalKurrentDb are never consulted (the fixture checks
	// UseLocalDataStore first). The Backend value below is an arbitrary placeholder.
	public static StorageBackend Backend => StorageBackend.Sqlite;
	public static bool UseExternalKurrentDb => false;
	public static bool UseLocalDataStore => true;
	public const string Name = "LocalDataStore";
}
