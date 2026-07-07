// ReSharper disable once CheckNamespace
namespace ReactiveDomain.StreamStore.Grpc;

partial class Streams {
	// The read-through stream-header cache now lives on each PartitionWriter (one per schema), so a cached
	// id_internal — which is assigned per schema — can never be served for the wrong partition. These thin helpers
	// route to the writer's own cache; the single write loop per writer is the only mutator.
	// State carries the full lifecycle tri-state (Active/SoftDeleted/HardDeleted) so append paths can make
	// soft-delete decisions from the cached header without a separate state query.
	private readonly record struct StreamHeaderCacheEntry(long IdInternal, long Version, int State) {
		public bool Deleted => State == Constants.Streams.StateHardDeleted;
	}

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
