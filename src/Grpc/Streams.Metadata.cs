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

	// Single-query read state for the read paths: the hard-deleted flag, last version, and the visibility floor /
	// soft-delete flag — all from the stream's own materialized row (version/deleted/max_count/truncate_before).
	// This replaced the former three-lookup sequence (a deleted check + a version check + a visibility lookup that
	// joined + sorted + JSON-parsed the metastream on every read). The max_count/truncate_before columns are the
	// same ones the link-resolution self-join trusts (VisibilityFloorExpr, Streams.Read.cs), kept in sync by
	// MirrorMetadataToStreamRow.
	//
	// The floor math here is the canonical C# visibility floor and MUST stay equivalent to the SQL
	// VisibilityFloorExpr (Streams.Read.cs), including the $-prefixed-stream exemption — see the note there.
	private (long Version, bool Deleted, long MinVisible, bool SoftDeleted) GetStreamReadState(
		DbCommand command, StreamName streamName) {
		command.Parameters.Clear();
		command.CommandText = "SELECT version, deleted, max_count, truncate_before FROM streams WHERE id = @id;";
		command.AddWithValue("@id", streamName.HashedName);

		long version = -1;
		var deleted = false;
		long? maxCount = null;
		long? truncateBefore = null;

		using (var reader = command.ExecuteReaderLogged(_logger)) {
			if (reader.Read()) {
				version = reader.GetInt64(0);
				// deleted is smallint on Postgres, integer on SQLite — read provider-agnostically.
				deleted = reader.GetValue(1) switch {
					long l => l != 0,
					int i => i != 0,
					short s => s != 0,
					_ => false
				};
				maxCount = reader.IsDBNull(2) ? null : reader.GetInt64(2);
				truncateBefore = reader.IsDBNull(3) ? null : reader.GetInt64(3);
			}
		}

		command.Parameters.Clear();

		// $-prefixed system streams are exempt from $maxCount/$tb trimming; their materialized columns are left NULL
		// by MirrorMetadataToStreamRow, so this early return keeps their floor at 0 (matching the SQL exemption).
		if (streamName.OriginalName.StartsWith('$')) {
			return (version, deleted, 0, false);
		}

		var tb = truncateBefore ?? 0;
		var mc = maxCount ?? -1;
		var minByCount = mc > 0 && version >= 0 ? Math.Max(0, version - mc + 1) : 0;
		return (version, deleted, Math.Max(tb, minByCount), tb == Constants.Streams.DeletedStreamTruncateBefore);
	}

	// Materialize the visibility-relevant metadata ($maxCount/$tb) onto the original stream's row so reads can
	// compute the visibility floor inline (and link resolution can filter via a self-join) instead of issuing a
	// per-read metadata lookup. Called whenever a $metadata event is written for a stream.
	private void MirrorMetadataToStreamRow(DbCommand command, StreamName originalStream, byte[]? metadataJson) {
		// System streams ($-prefixed) are exempt from $maxCount/$tb trimming on the read side (see the early return
		// in GetStreamReadState), so never materialize a floor for them — leaving the columns NULL keeps the
		// link-resolution floor (VisibilityFloorExpr) at 0, matching direct reads.
		if (originalStream.OriginalName.StartsWith('$')) {
			return;
		}

		var maxCount = ReadMetadataLong(metadataJson, Constants.MetadataKeys.MaxCount);
		var truncateBefore = ReadMetadataLong(metadataJson, Constants.MetadataKeys.TruncateBefore);

		command.Parameters.Clear();
		command.CommandText = "UPDATE streams SET max_count = @maxCount, truncate_before = @truncateBefore WHERE id = @id;";
		command.AddWithValue("@maxCount", maxCount);
		command.AddWithValue("@truncateBefore", truncateBefore);
		command.AddWithValue("@id", originalStream.HashedName);
		var affected = command.ExecuteNonQueryLogged(_logger);
		command.Parameters.Clear();

		if (affected == 0) {
			// Metadata can be set before the stream itself exists (e.g. SetStreamMetadata with NoStream). Create a
			// placeholder header row carrying the visibility columns; it has version -1, identical to a stream that
			// has a metastream but no events yet, and a later append's SELECT-then-INSERT header lookup reuses it.
			command.CommandText =
				"INSERT INTO streams (id, id_original, max_count, truncate_before) VALUES (@id, @idOriginal, @maxCount, @truncateBefore);";
			command.AddWithValue("@id", originalStream.HashedName);
			command.AddWithValue("@idOriginal", originalStream.OriginalName);
			command.AddWithValue("@maxCount", maxCount);
			command.AddWithValue("@truncateBefore", truncateBefore);
			command.ExecuteNonQueryLogged(_logger);
			command.Parameters.Clear();
		}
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

		MirrorMetadataToStreamRow(command, OriginalStreamOf(metastream), data);

		return (position, new StreamHeaderCacheEntry(metaStreamIdInternal, newVersion, deleted));
	}
}
