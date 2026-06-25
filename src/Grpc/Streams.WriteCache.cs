// ReSharper disable once CheckNamespace
namespace PowerModels.Persistence.Grpc;

partial class Streams {
	// The read-through stream-header cache now lives on each PartitionWriter (one per schema), so a cached
	// id_internal — which is assigned per schema — can never be served for the wrong partition. These thin helpers
	// route to the writer's own cache; the single write loop per writer is the only mutator.
	private readonly record struct StreamHeaderCacheEntry(long IdInternal, long Version, bool Deleted);

	private static void PutStreamHeaderCache(PartitionWriter writer, StreamName streamName, long idInternal,
		long version, bool deleted) =>
		writer.PutHeader(streamName.HashedName, new StreamHeaderCacheEntry(idInternal, version, deleted));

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

	private static Dictionary<string, StreamHeaderCacheEntry> SnapshotStreamHeaderCache(PartitionWriter writer) =>
		writer.SnapshotHeaders();

	private static void RestoreStreamHeaderCache(PartitionWriter writer,
		Dictionary<string, StreamHeaderCacheEntry> snapshot) =>
		writer.RestoreHeaders(snapshot);

	// Test hooks for the soft-delete metastream + header-cache invariants (soft_delete_metastream_diagnostics).
	// They run on the default backend, so they inspect the public writer's cache.
	internal static string StreamNameHashForTests(string originalName) =>
		BitConverter.ToString(System.Security.Cryptography.SHA1.HashData(
			System.Text.Encoding.UTF8.GetBytes(originalName)));

	internal bool TryGetStreamHeaderCacheForTests(string originalName, out long version) {
		if (PublicWriter.TryGetHeader(StreamNameHashForTests(originalName), out var entry)) {
			version = entry.Version;
			return true;
		}

		version = -1;
		return false;
	}
}
