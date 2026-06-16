// Copyright (c) Event Store Ltd and/or licensed to Event Store Ltd under one or more agreements.
// Event Store Ltd licenses this file to you under the Event Store License v2 (see LICENSE.md).

using System.Text.Json;
using System.Text.Json.Nodes;
using Google.Protobuf;
using Microsoft.Data.Sqlite;

// ReSharper disable once CheckNamespace
namespace PowerModels.Persistence.Grpc;

// Stream metadata + soft-delete support.
//
// Metadata lives as $metadata events in a stream's metastream ($$<stream>), exactly as the
// KurrentDB client writes it (SetStreamMetadataAsync appends to $$<stream>; GetStreamMetadataAsync
// reads it back). The server consults that metadata on reads to apply $tb (TruncateBefore) and
// $maxCount, and to implement soft-delete:
//   - Soft delete writes a $metadata event with $tb = long.MaxValue. A stream is "soft deleted"
//     iff its latest metadata $tb == long.MaxValue, which hides every existing event so reads
//     surface StreamNotFound.
//   - Appending to a soft-deleted stream (or to the metastream of one) "soft undeletes" it: a new
//     $metadata event is written with $tb rewritten to currentVersion + 1, preserving the other
//     metadata fields. Old events stay hidden; newly appended events are visible.
partial class Streams {
	private static bool IsMetastream(StreamName streamName) =>
		streamName.OriginalName.StartsWith(Constants.Streams.MetastreamPrefix, StringComparison.Ordinal);

	private static StreamName MetastreamOf(StreamName streamName) =>
		StreamName.Create(ByteString.CopyFromUtf8(Constants.Streams.MetastreamPrefix + streamName.OriginalName));

	private static StreamName OriginalStreamOf(StreamName metastream) =>
		StreamName.Create(ByteString.CopyFromUtf8(
			metastream.OriginalName[Constants.Streams.MetastreamPrefix.Length..]));

	// Returns the JSON payload of the most recent $metadata event for the given (original) stream,
	// or null if the stream has no metadata. Runs on the supplied command/connection+transaction.
	private byte[]? GetLatestMetadataJson(SqliteCommand command, StreamName streamName) {
		var metastream = MetastreamOf(streamName);
		command.CommandText =
			// language=SQLite
			"""
			SELECT m.data
			FROM messages m INNER JOIN streams s ON m.stream_id_internal = s.id_internal
			WHERE s.id = @id AND m.type = @type
			ORDER BY m.stream_version DESC
			LIMIT 1;
			""";
		command.Parameters.Add(new SqliteParameter("@id", metastream.HashedName));
		command.Parameters.Add(new SqliteParameter("@type", Constants.EventTypes.StreamMetadata));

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

	// Current last event number of a stream, or -1 if it has never existed.
	private long GetStreamVersion(SqliteCommand command, StreamName streamName) {
		command.CommandText =
			// language=SQLite
			"SELECT version FROM streams WHERE id = @id;";
		command.Parameters.Add(new SqliteParameter("@id", streamName.HashedName));
		var result = command.ExecuteScalarLogged(_logger);
		command.Parameters.Clear();
		return result is long l ? l : -1;
	}

	private long GetTruncateBefore(SqliteCommand command, StreamName streamName) =>
		ReadMetadataLong(GetLatestMetadataJson(command, streamName), Constants.MetadataKeys.TruncateBefore) ?? -1;

	private bool IsSoftDeleted(SqliteCommand command, StreamName streamName) =>
		GetTruncateBefore(command, streamName) == Constants.Streams.DeletedStreamTruncateBefore;

	// Read-time visibility for a stream after applying $tb (TruncateBefore) and $maxCount:
	//   MinVisible : lowest visible stream_version; events below it are logically deleted.
	//   SoftDeleted: the stream's latest metadata marks it soft-deleted ($tb == long.MaxValue).
	// Metastreams and other system streams ($-prefixed) are never filtered.
	private (long MinVisible, bool SoftDeleted) GetReadVisibility(SqliteCommand command, StreamName streamName,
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

	// Serializes the soft-delete marker metadata: {"$tb": 9223372036854775807}.
	private static byte[] BuildSoftDeleteMetadata() =>
		JsonSerializer.SerializeToUtf8Bytes(new JsonObject {
			[Constants.MetadataKeys.TruncateBefore] = Constants.Streams.DeletedStreamTruncateBefore
		});

	// Returns a copy of the metadata JSON with $tb set to truncateBefore, preserving all other
	// fields. If existing is null/empty, produces a fresh object with only $tb.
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

	// Writes a $metadata event to the given metastream and returns its log position. Mirrors the
	// event-row insert used by appends but skips $et-/$ce- index rows (metadata is read directly
	// from the metastream, never via the index).
	private long WriteMetadataEvent(SqliteCommand command, StreamName metastream, byte[] data) {
		var (metaStreamIdInternal, metaVersion, position, _) = GetOrCreateStreamHeader(command, metastream);

		position++;
		var newVersion = metaVersion + 1;

		command.CommandText =
			// language=SQLite
			"""
			INSERT INTO messages(
				event_id, stream_id_internal, [position], stream_version, created_utc, [content_type], [type], data, metadata
			)
			VALUES(
				@eventId, @id, @position, @streamVersion, @createdUtc, @contentType, @type, @data, @metadata
			);
			UPDATE streams
			SET version = @streamVersion, [position] = @position
			WHERE id_internal = @id;
			""";
		command.Parameters.AddWithValue("@eventId", Guid.NewGuid().ToByteArray());
		command.Parameters.AddWithValue("@id", metaStreamIdInternal);
		command.Parameters.AddWithValue("@position", position);
		command.Parameters.AddWithValue("@streamVersion", newVersion);
		command.Parameters.AddWithValue("@createdUtc", _systemClock.UtcNow);
		command.Parameters.AddWithValue("@contentType", Constants.Metadata.ContentTypes.ApplicationJson);
		command.Parameters.AddWithValue("@type", Constants.EventTypes.StreamMetadata);
		command.Parameters.AddWithValue("@data", data);
		command.Parameters.AddWithValue("@metadata", Array.Empty<byte>());

		command.ExecuteNonQueryLogged(_logger);
		command.Parameters.Clear();

		return position;
	}
}
