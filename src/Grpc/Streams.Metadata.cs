using System.Text.Json;
using System.Text.Json.Nodes;
using Google.Protobuf;
using System.Data.Common;

// ReSharper disable once CheckNamespace
namespace PowerModels.Persistence.Grpc;

partial class Streams {
	private static bool IsMetastream(StreamName streamName) =>
		streamName.OriginalName.StartsWith(Constants.Streams.MetastreamPrefix, StringComparison.Ordinal);

	private static StreamName MetastreamOf(StreamName streamName) =>
		StreamName.Create(ByteString.CopyFromUtf8(Constants.Streams.MetastreamPrefix + streamName.OriginalName));

	private static StreamName OriginalStreamOf(StreamName metastream) =>
		StreamName.Create(ByteString.CopyFromUtf8(
			metastream.OriginalName[Constants.Streams.MetastreamPrefix.Length..]));

	private byte[]? GetLatestMetadataJson(DbCommand command, StreamName streamName) {
		var metastream = MetastreamOf(streamName);
		command.Parameters.Clear();
		command.CommandText =
			"""
			SELECT m.data
			FROM messages m INNER JOIN streams s ON m.stream_id_internal = s.id_internal
			WHERE s.id = @id AND m.type = @type
			ORDER BY m.stream_version DESC
			LIMIT 1;
			""";
		command.AddWithValue("@id", metastream.HashedName);
		command.AddWithValue("@type", Constants.EventTypes.StreamMetadata);

		var result = command.ExecuteScalarLogged(_logger);
		command.Parameters.Clear();

		return result as byte[];
	}

	private static long? ReadMetadataLong(byte[]? json, string key) {
		if (json is null || json.Length == 0) {
			return null;
		}

		try {
			var node = JsonNode.Parse(json);
			if (node?[key] is { } value) {
				return value.GetValue<long>();
			}
		} catch (JsonException) {
			// Treat unparseable metadata as absent.
		}

		return null;
	}

	private long GetStreamVersion(DbCommand command, StreamName streamName) {
		command.Parameters.Clear();
		command.CommandText = "SELECT version FROM streams WHERE id = @id;";
		command.AddWithValue("@id", streamName.HashedName);
		var result = command.ExecuteScalarLogged(_logger);
		command.Parameters.Clear();
		return result switch {
			long l => l,
			int i => i,
			_ => -1
		};
	}

	private long GetTruncateBefore(DbCommand command, StreamName streamName) =>
		ReadMetadataLong(GetLatestMetadataJson(command, streamName), Constants.MetadataKeys.TruncateBefore) ?? -1;

	private bool IsSoftDeleted(DbCommand command, StreamName streamName) =>
		GetTruncateBefore(command, streamName) == Constants.Streams.DeletedStreamTruncateBefore;

	private (long MinVisible, bool SoftDeleted) GetReadVisibility(DbCommand command, StreamName streamName,
		long lastVersion) {
		if (streamName.OriginalName.StartsWith('$')) {
			return (0, false);
		}

		var json = GetLatestMetadataJson(command, streamName);
		var truncateBefore = ReadMetadataLong(json, Constants.MetadataKeys.TruncateBefore) ?? 0;
		var maxCount = ReadMetadataLong(json, Constants.MetadataKeys.MaxCount) ?? -1;

		var minByCount = maxCount > 0 && lastVersion >= 0
			? Math.Max(0, lastVersion - maxCount + 1)
			: 0;

		return (Math.Max(truncateBefore, minByCount),
			truncateBefore == Constants.Streams.DeletedStreamTruncateBefore);
	}

	private static byte[] BuildSoftDeleteMetadata() =>
		JsonSerializer.SerializeToUtf8Bytes(new JsonObject {
			[Constants.MetadataKeys.TruncateBefore] = Constants.Streams.DeletedStreamTruncateBefore
		});

	private static byte[] WithTruncateBefore(byte[]? existing, long truncateBefore) {
		JsonObject node;
		try {
			node = (existing is { Length: > 0 } ? JsonNode.Parse(existing) as JsonObject : null) ?? new JsonObject();
		} catch (JsonException) {
			node = new JsonObject();
		}

		node[Constants.MetadataKeys.TruncateBefore] = truncateBefore;
		return JsonSerializer.SerializeToUtf8Bytes(node);
	}

	private (long position, StreamHeaderCacheEntry header) WriteMetadataEvent(
		PartitionWriter writer, DbCommand command, StreamName metastream, byte[] data, long lastUsedPosition,
		bool bypassStreamHeaderCache = false) {
		var (metaStreamIdInternal, metaVersion, _, deleted) = bypassStreamHeaderCache
			? GetOrCreateStreamHeaderFromDb(writer, command, metastream)
			: GetOrCreateStreamHeader(writer, command, metastream);

		var position = lastUsedPosition + 1;
		var newVersion = metaVersion + 1;
		var positionColumn = PositionColumn;

		command.Parameters.Clear();
		command.CommandText =
			$"""
			INSERT INTO messages(
				event_id, stream_id_internal, {positionColumn}, stream_version, created_utc, content_type, type, data, metadata
			)
			VALUES(
				@eventId, @id, @position, @streamVersion, @createdUtc, @contentType, @type, @data, @metadata
			);
			UPDATE streams
			SET version = @streamVersion, {positionColumn} = @position
			WHERE id_internal = @id;
			""";
		command.AddWithValue("@eventId", Guid.NewGuid().ToByteArray());
		command.AddWithValue("@id", metaStreamIdInternal);
		command.AddWithValue("@position", position);
		command.AddWithValue("@streamVersion", newVersion);
		command.AddWithValue("@createdUtc", _systemClock.UtcNow.ToString("O"));
		command.AddWithValue("@contentType", Constants.Metadata.ContentTypes.ApplicationJson);
		command.AddWithValue("@type", Constants.EventTypes.StreamMetadata);
		command.AddWithValue("@data", data);
		command.AddWithValue("@metadata", Array.Empty<byte>());

		command.ExecuteNonQueryLogged(_logger);
		command.Parameters.Clear();

		return (position, new StreamHeaderCacheEntry(metaStreamIdInternal, newVersion, deleted));
	}
}
