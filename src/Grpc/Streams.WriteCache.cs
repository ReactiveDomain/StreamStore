// ReSharper disable once CheckNamespace
namespace ReactiveDomain.StreamStore.Grpc;

// The read-through stream-header cache entry: id_internal + version + lifecycle state. Internal because only
// the Streams service and AppendBatchPlan consume it; external consumers never see it.
internal readonly record struct StreamHeaderCacheEntry(long IdInternal, long Version, int State) {
	public bool Deleted => State == Constants.Streams.StateHardDeleted;
}

partial class Streams {

	private static void PutStreamHeaderCache(PartitionWriter writer, StreamName streamName, long idInternal,
		long version, int state) =>
		writer.PutHeader(streamName.HashedName, new StreamHeaderCacheEntry(idInternal, version, state));

	private static void PutStreamHeaderCache(PartitionWriter writer, StreamName streamName,
		StreamHeaderCacheEntry entry) =>
		writer.PutHeader(streamName.HashedName, entry);

	private static void RemoveStreamHeaderCache(PartitionWriter writer, StreamName streamName) =>
		writer.RemoveHeader(streamName.HashedName);

	private static void UpdateStreamHeaderCacheVersion(PartitionWriter writer, StreamName streamName, long version) {
		if (writer.TryGetHeader(streamName.HashedName, out var entry)) {
			writer.PutHeader(streamName.HashedName, entry with { Version = version });
		}
	}

	// Header-cache rollback scope used by AppendToStreamCore: open before an append, then roll back to revert
	// the entries the append speculatively touched. Replaces a full-cache snapshot/restore (O(cache size) per
	// append) with O(touched entries). See PartitionWriter for the mechanism.
	private static void BeginStreamHeaderCacheScope(PartitionWriter writer) => writer.BeginCacheScope();

	private static void RollbackStreamHeaderCacheScope(PartitionWriter writer) => writer.RollbackCacheScope();

	// Test hooks for the soft-delete metastream + header-cache invariants (soft_delete_metastream_diagnostics).
	// They inspect the default writer's cache; the wire name is normalized so they also hold under a fixed partition.
	internal static string StreamNameHashForTests(string originalName) =>
		BitConverter.ToString(System.Security.Cryptography.SHA1.HashData(
			System.Text.Encoding.UTF8.GetBytes(originalName)));

	internal bool TryGetStreamHeaderCacheForTests(string originalName, out long version) {
		if (DefaultWriter.TryGetHeader(StreamNameHashForTests(NormalizeForStorage(originalName, DefaultSchema)),
			    out var entry)) {
			version = entry.Version;
			return true;
		}

		version = -1;
		return false;
	}
}
