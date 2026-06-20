using System.Data.Common;

// ReSharper disable once CheckNamespace
namespace PowerModels.Persistence.Grpc;

partial class Streams {
	private readonly Dictionary<string, StreamHeaderCacheEntry> _streamHeaderCache = new();

	private readonly record struct StreamHeaderCacheEntry(long IdInternal, long Version, bool Deleted);

	private void PutStreamHeaderCache(StreamName streamName, long idInternal, long version, bool deleted) =>
		_streamHeaderCache[streamName.HashedName] = new(idInternal, version, deleted);

	private void PutStreamHeaderCache(StreamName streamName, StreamHeaderCacheEntry entry) =>
		_streamHeaderCache[streamName.HashedName] = entry;

	private void RemoveStreamHeaderCache(StreamName streamName) =>
		_streamHeaderCache.Remove(streamName.HashedName);

	private void UpdateStreamHeaderCacheVersion(StreamName streamName, long version) {
		if (_streamHeaderCache.TryGetValue(streamName.HashedName, out var entry)) {
			_streamHeaderCache[streamName.HashedName] = entry with { Version = version };
		}
	}

	private Dictionary<string, StreamHeaderCacheEntry> SnapshotStreamHeaderCache() =>
		new(_streamHeaderCache);

	private void RestoreStreamHeaderCache(Dictionary<string, StreamHeaderCacheEntry> snapshot) {
		_streamHeaderCache.Clear();
		foreach (var (key, entry) in snapshot) {
			_streamHeaderCache[key] = entry;
		}
	}

	// Test hooks for the soft-delete metastream + header-cache invariants (soft_delete_metastream_diagnostics).
	internal static string StreamNameHashForTests(string originalName) =>
		BitConverter.ToString(System.Security.Cryptography.SHA1.HashData(
			System.Text.Encoding.UTF8.GetBytes(originalName)));

	internal bool TryGetStreamHeaderCacheForTests(string originalName, out long version) {
		if (_streamHeaderCache.TryGetValue(StreamNameHashForTests(originalName), out var entry)) {
			version = entry.Version;
			return true;
		}

		version = -1;
		return false;
	}
}
