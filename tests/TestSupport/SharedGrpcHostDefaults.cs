namespace ReactiveDomain.StreamStore.Testing;

public static class SharedGrpcHostDefaults {
	// Matches the product default (Grpc.Streams ctor) so the shared host accepts large single-transaction
	// appends (e.g. ReactiveDomain's 50k-event aggregate save) instead of an artificially low 4 MB cap.
	public const int MaxAppendSize = 16 * 1024 * 1024;
	public const int MaxEventSize = 1024 * 1024;
}
