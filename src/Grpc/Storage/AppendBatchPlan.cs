using ReactiveDomain.StreamStore.Grpc;

namespace ReactiveDomain.StreamStore.Storage;

/// <summary>
/// Describes the rows and stream-header updates for a single append batch. Built by the shared
/// <c>BuildAppendBatchPlan</c> logic in Core; executed by the backend-specific <see cref="IStorageEngine.ExecuteAppendBatch"/>.
/// </summary>
public sealed class AppendBatchPlan {
	public required List<byte[]> EventIds { get; init; }
	public required List<long> StreamIds { get; init; }
	public required List<long> StreamVersions { get; init; }
	public required List<long> Positions { get; init; }
	public required List<string> CreatedUtc { get; init; }
	public required List<string> ContentTypes { get; init; }
	public required List<string> Types { get; init; }
	public required List<byte[]> Data { get; init; }
	public required List<byte[]> Metadata { get; init; }
	public required List<long?> LinkTargetPositions { get; init; }
	public required List<long> UpdateStreamIds { get; init; }
	public required List<long> UpdateVersions { get; init; }
	public required List<long> UpdatePositions { get; init; }
	public required long FinalUserRevision { get; init; }
	public required long FinalPosition { get; init; }

	/// <summary>
	/// Cache entries to apply after the transaction commits. Keyed by hashed stream name.
	/// Internal because only the Streams service consumes it; backends never touch it.
	/// </summary>
	internal Dictionary<string, StreamHeaderCacheEntry> UpdatedHeaders { get; init; } = new();
}
