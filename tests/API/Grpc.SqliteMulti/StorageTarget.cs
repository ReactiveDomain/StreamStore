using ReactiveDomain.StreamStore.Grpc;

namespace ReactiveDomain.StreamStore.Testing;

// The conformance suite against the multi-database SQLite host, bound to a NON-DEFAULT database id: every client
// stamps the partition header, every stream name carries the `{Partition}.` prefix on the wire, and storage is
// prefix-free — proving a per-id database behaves identically to the single-file host (issue #5 acceptance).
public static class StorageTarget {
	public static StorageBackend Backend => StorageBackend.SqliteMulti;
	public static bool UseExternalKurrentDb => false;
	public static string? Partition => "conformance";
	public const string Name = "SqliteMulti";
}
