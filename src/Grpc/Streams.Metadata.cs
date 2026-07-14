using System.Text.Json;
using System.Text.Json.Nodes;
using Google.Protobuf;
using System.Data.Common;

// ReSharper disable once CheckNamespace
namespace ReactiveDomain.StreamStore.Grpc;

partial class Streams {
	private static bool IsMetastream(StreamName streamName) =>
		streamName.OriginalName.StartsWith(Constants.Streams.MetastreamPrefix, StringComparison.Ordinal);

	private static StreamName MetastreamOf(StreamName streamName) =>
		StreamName.Create(ByteString.CopyFromUtf8(Constants.Streams.MetastreamPrefix + streamName.OriginalName));

	private static StreamName OriginalStreamOf(StreamName metastream) =>
		StreamName.Create(ByteString.CopyFromUtf8(
			metastream.OriginalName[Constants.Streams.MetastreamPrefix.Length..]));

	// The stream's current metadata = the data of the LATEST metadata-CARRYING metastream event: $metadata
	// writes and the lifecycle-transition events ($streamSoftDeleted/$streamUndeleted/$streamHardDeleted),
	// which carry the current metadata JSON as their data. Other event types a client appends to the
	// metastream are excluded so a custom event can never become the metadata the lifecycle transitions
	// carry forward and mirror onto the streams row. (The client's GetStreamMetadata still reads the newest
	// metastream event verbatim, whatever its type — same as KurrentDB; this filter only protects the
	// server's own lifecycle carry-forward.)
	private byte[]? GetLatestMetadataJson(DbCommand command, StreamName streamName) {
		var metastream = MetastreamOf(streamName);
		command.Parameters.Clear();
		command.CommandText =
			"""
			SELECT m.data
			FROM messages m INNER JOIN streams s ON m.stream_id_internal = s.id_internal
			WHERE s.id = @id AND m.type IN (@metadataType, @softDeletedType, @undeletedType, @hardDeletedType)
			ORDER BY m.stream_version DESC
			LIMIT 1;
			""";
		command.AddWithValue("@id", metastream.HashedName);
		command.AddWithValue("@metadataType", Constants.EventTypes.StreamMetadata);
		command.AddWithValue("@softDeletedType", Constants.EventTypes.StreamSoftDeleted);
		command.AddWithValue("@undeletedType", Constants.EventTypes.StreamUndeleted);
		command.AddWithValue("@hardDeletedType", Constants.EventTypes.StreamHardDeleted);

		var result = command.ExecuteScalarLogged(_logger);
		command.Parameters.Clear();

		return result as byte[];
	}

	// Every write to a $$<stream> metastream must carry a JSON OBJECT body (or nothing — read as "{}", stored
	// verbatim, matching the lifecycle markers' literal "{}"): the newest metastream event's data is treated as
	// the stream's current metadata, so any other payload would poison $maxCount/$tb parsing and the lifecycle
	// carry-forward. Note this also rejects $> link events into metastreams (a "rev@stream" payload is not a
	// JSON object) — intended: links have no meaning in a metastream.
	private static void ValidateMetastreamEventData(StreamName metastream, byte[] data) {
		if (data.Length == 0) {
			return;
		}

		try {
			using var document = JsonDocument.Parse(data);
			if (document.RootElement.ValueKind == JsonValueKind.Object) {
				return;
			}
		} catch (JsonException) {
			// fall through to the rejection below
		}

		throw RpcExceptions.InvalidMetastreamData(metastream.OriginalName);
	}

	// Cheap subscription tail probe: a single query answering whether a woken stream subscription has any
	// reason to run a full catch-up cycle. Returns true if the stream has events at/after `start` (new data to
	// deliver) or is deleted (so ReadStreamForwards must run to surface the deletion). Returning false lets
	// the subscription skip the full visibility preamble plus the main scan on the common empty-wake case
	// under bursty writes.
	private bool ShouldPollStream(DbCommand command, StreamName streamName, long start) {
		command.Parameters.Clear();
		command.CommandText = "SELECT version, state FROM streams WHERE id = @id;";
		command.AddWithValue("@id", streamName.HashedName);
		using var reader = command.ExecuteReaderLogged(_logger);
		try {
			if (!reader.Read()) {
				return false;
			}

			var version = reader.GetInt64(0);
			var state = ToInt(reader.GetValue(1));
			var deleted = state == Constants.Streams.StateHardDeleted ||
			               state == Constants.Streams.StateSoftDeleted;
			return deleted || version >= start;
		} finally {
			reader.Close();
			command.Parameters.Clear();
		}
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
		} catch (Exception e) when (e is JsonException or InvalidOperationException or FormatException) {
			// Treat unparseable metadata as absent. Append-time validation now requires a JSON object, but
			// pre-existing rows may hold anything (InvalidOperationException: non-object root / non-number
			// value, e.g. JsonNode.Parse("42")["$maxCount"]; FormatException: out-of-range numbers) — a bad
			// value must degrade to "no floor", never crash the write loop mid-delete/undelete.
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

	// Current lifecycle state from the single materialized `state` column (Active/SoftDeleted/HardDeleted).
	// Replaces the ESDB $tb=MaxValue soft-delete sentinel, keeping truncation ($tb) and deletion orthogonal and
	// letting the metastream retain the real $maxCount/$acl metadata across a soft delete.
	private int GetState(DbCommand command, StreamName streamName) {
		command.Parameters.Clear();
		command.CommandText = "SELECT state FROM streams WHERE id = @id;";
		command.AddWithValue("@id", streamName.HashedName);
		var result = command.ExecuteScalarLogged(_logger);
		command.Parameters.Clear();
		// ToInt's null/DBNull fallback is 0 == StateActive: a missing row reads as an Active (empty) stream.
		return ToInt(result);
	}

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
		command.CommandText =
			"SELECT version, state, max_count, truncate_before FROM streams WHERE id = @id;";
		command.AddWithValue("@id", streamName.HashedName);

		long version = -1;
		var deleted = false;
		var softDeleted = false;
		long? maxCount = null;
		long? truncateBefore = null;

		using (var reader = command.ExecuteReaderLogged(_logger)) {
			if (reader.Read()) {
				version = reader.GetInt64(0);
				// state is smallint on Postgres, integer on SQLite — read provider-agnostically.
				var state = ToInt(reader.GetValue(1));
				deleted = state == Constants.Streams.StateHardDeleted;
				softDeleted = state == Constants.Streams.StateSoftDeleted;
				maxCount = reader.IsDBNull(2) ? null : reader.GetInt64(2);
				truncateBefore = reader.IsDBNull(3) ? null : reader.GetInt64(3);
			}
		}

		command.Parameters.Clear();

		// $-prefixed system streams are exempt from $maxCount/$tb trimming; their materialized columns are left NULL
		// by MirrorMetadataToStreamRow, so this early return keeps their floor at 0 (matching the SQL exemption).
		// INVARIANT: system streams can never be soft-deleted — Delete/Tombstone reject $-prefixed names
		// (CannotDeleteSystemStream guards in Streams.Delete.cs) — so hardcoding SoftDeleted=false here is safe.
		if (streamName.OriginalName.StartsWith('$')) {
			return (version, deleted, 0, false);
		}

		// truncate_before is truncation-only now (deletion is the soft_deleted column), so the floor is purely
		// the visibility window — no MaxValue-as-delete sentinel.
		var tb = truncateBefore ?? 0;
		var mc = maxCount ?? -1;
		var minByCount = mc > 0 && version >= 0 ? Math.Max(0, version - mc + 1) : 0;
		return (version, deleted, Math.Max(tb, minByCount), softDeleted);
	}

	private static int ToInt(object? value) => value switch {
		long l => (int)l,
		int i => i,
		short s => s,
		_ => 0
	};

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

	// An empty JSON metadata object. Used when soft-deleting a stream that had no prior $metadata: re-asserting
	// "{}" (rather than nothing) keeps a readable $metadata event as the metastream's latest so the client's
	// verbatim GetStreamMetadata read still deserializes, without inventing a $maxAge/$tb the user never set.
	private static readonly byte[] EmptyMetadataJson = "{}"u8.ToArray();

	// The stream's current metadata, or "{}" when none was ever written. Every lifecycle transition
	// (soft delete / tombstone / un-delete) carries this forward as its marker's data.
	private byte[] GetLatestMetadataJsonOrEmpty(DbCommand command, StreamName streamName) {
		var existing = GetLatestMetadataJson(command, streamName);
		return existing is { Length: > 0 } ? existing : EmptyMetadataJson;
	}

	// Records a stream's un-delete (recreate): writes a $streamUndeleted marker carrying the stream's preserved
	// metadata as-is (so $maxCount/$acl and any real $tb survive — NO recreate truncate floor is forced, the
	// pre-delete events are restored), mirrors that metadata onto the streams row, and flips state back to Active.
	// `metastream` is where the marker is written; `streamToActivate` is the user stream whose state flips. Returns
	// the new log position and the metastream's header (its version after the marker). Shared by both un-delete entry
	// points (append-to-stream recreate and direct-metadata recreate) so the transition is written identically.
	private (long position, StreamHeaderCacheEntry header) WriteUndeleteTransition(
		PartitionWriter writer, DbCommand command, StreamName metastream, StreamName streamToActivate, long position) {
		var restoredMeta = GetLatestMetadataJsonOrEmpty(command, streamToActivate);
		var result = WriteMetastreamEvent(writer, command, metastream,
			Constants.EventTypes.StreamUndeleted, Constants.Metadata.ContentTypes.ApplicationJson,
			restoredMeta, position, mirrorMetadata: true, bypassStreamHeaderCache: true);
		SetState(command, streamToActivate, Constants.Streams.StateActive);
		return result;
	}

	// Append a single event to a metastream and bump its version. Used for the lifecycle-transition markers
	// ($streamSoftDeleted/$streamUndeleted/$streamHardDeleted) and any $metadata write. When mirrorMetadata is
	// set, the event's data is mirrored onto the original stream's $maxCount/$truncate_before columns.
	private (long position, StreamHeaderCacheEntry header) WriteMetastreamEvent(
		PartitionWriter writer, DbCommand command, StreamName metastream, string eventType, string contentType,
		byte[] data, long lastUsedPosition, bool mirrorMetadata, bool bypassStreamHeaderCache = false) {
		var (metaStreamIdInternal, metaVersion, _, metaState) = bypassStreamHeaderCache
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
		command.AddWithValue("@contentType", contentType);
		command.AddWithValue("@type", eventType);
		command.AddWithValue("@data", data);
		command.AddWithValue("@metadata", Array.Empty<byte>());

		command.ExecuteNonQueryLogged(_logger);
		command.Parameters.Clear();

		if (mirrorMetadata) {
			MirrorMetadataToStreamRow(command, OriginalStreamOf(metastream), data);
		}

		return (position, new StreamHeaderCacheEntry(metaStreamIdInternal, newVersion, metaState));
	}

	private void SetState(DbCommand command, StreamName streamName, int state) {
		command.Parameters.Clear();
		command.CommandText = "UPDATE streams SET state = @state WHERE id = @id;";
		command.AddWithValue("@state", state);
		command.AddWithValue("@id", streamName.HashedName);
		command.ExecuteNonQueryLogged(_logger);
		command.Parameters.Clear();
	}
}
