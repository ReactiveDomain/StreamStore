// Copyright (c) Event Store Ltd and/or licensed to Event Store Ltd under one or more agreements.
// Event Store Ltd licenses this file to you under the Event Store License v2 (see LICENSE.md).

using System.Data;
using Grpc.Core;
using Microsoft.Data.Sqlite;
using PowerModels.Persistence.Streams;

// ReSharper disable once CheckNamespace
namespace PowerModels.Persistence.Grpc;

partial class Streams {
	public override async Task<DeleteResp> Delete(DeleteReq request, ServerCallContext context) {
		var options = request.Options;
		var streamName = options.StreamIdentifier;
		var expectedVersion = options.ExpectedStreamRevisionCase switch {
			DeleteReq.Types.Options.ExpectedStreamRevisionOneofCase.Revision => Convert.ToInt64(options.Revision),
			DeleteReq.Types.Options.ExpectedStreamRevisionOneofCase.Any => -2,
			DeleteReq.Types.Options.ExpectedStreamRevisionOneofCase.StreamExists => -3,
			DeleteReq.Types.Options.ExpectedStreamRevisionOneofCase.NoStream => -1,
			_ => throw RpcExceptions.InvalidArgument(options.ExpectedStreamRevisionCase)
		};

		var tcs = new TaskCompletionSource<DeleteResp>();
		await _writes.Writer.WriteAsync(new WriteMessage.Delete(StreamName.Create(streamName.StreamName),
			expectedVersion, tcs));
		return await tcs.Task;
	}

	public override async Task<TombstoneResp> Tombstone(TombstoneReq request, ServerCallContext context) {
		var options = request.Options;
		var streamName = options.StreamIdentifier;
		var expectedVersion = options.ExpectedStreamRevisionCase switch {
			TombstoneReq.Types.Options.ExpectedStreamRevisionOneofCase.Revision => Convert.ToInt64(options.Revision),
			TombstoneReq.Types.Options.ExpectedStreamRevisionOneofCase.Any => -2,
			TombstoneReq.Types.Options.ExpectedStreamRevisionOneofCase.StreamExists => -3,
			TombstoneReq.Types.Options.ExpectedStreamRevisionOneofCase.NoStream => -1,
			_ => throw RpcExceptions.InvalidArgument(options.ExpectedStreamRevisionCase)
		};

		var tcs = new TaskCompletionSource<TombstoneResp>();
		await _writes.Writer.WriteAsync(new WriteMessage.Tombstone(StreamName.Create(streamName.StreamName),
			expectedVersion, tcs));
		return await tcs.Task;
	}

	private TombstoneResp TombstoneStreamInternal(StreamName streamName, long expectedVersion) {
		using var transaction = _writeConnection.BeginTransaction(IsolationLevel.Serializable);
		using var command = new SqliteCommand { Connection = _writeConnection, Transaction = transaction };

		var (streamIdInternal, revision, position, deleted) = GetOrCreateStreamHeader(command, streamName);

		// Tombstoning an already hard-deleted stream is rejected regardless of expected version.
		if (deleted) {
			throw RpcExceptions.StreamDeleted(streamName.OriginalName);
		}

		if (expectedVersion != -2 && expectedVersion != revision) {
			throw RpcExceptions.WrongExpectedVersion("tombstone", streamName.OriginalName, expectedVersion, revision);
		}

		// Write a tombstone marker so the operation advances the global log position (clients expect the
		// delete result's LogPosition to be greater than the prior write) and mark the stream deleted.
		// The marker uses the reserved deleted-stream event number so it never collides with real events.
		position++;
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
			SET deleted = 1
			WHERE id_internal = @id;
			""";
		command.Parameters.AddWithValue("@eventId", Guid.NewGuid().ToByteArray());
		command.Parameters.AddWithValue("@id", streamIdInternal);
		command.Parameters.AddWithValue("@position", position);
		command.Parameters.AddWithValue("@streamVersion", long.MaxValue);
		command.Parameters.AddWithValue("@createdUtc", _systemClock.UtcNow);
		command.Parameters.AddWithValue("@contentType", Constants.Metadata.ContentTypes.ApplicationOctetStream);
		command.Parameters.AddWithValue("@type", Constants.EventTypes.StreamDeleted);
		command.Parameters.AddWithValue("@data", Array.Empty<byte>());
		command.Parameters.AddWithValue("@metadata", Array.Empty<byte>());

		command.ExecuteNonQueryLogged(_logger);

		command.Parameters.Clear();

		// Hard-deleting a stream also tombstones its metastream so that reads of metadata
		// ($$<stream>, e.g. GetStreamMetadataAsync) surface StreamDeleted rather than the metadata.
		var metastream = MetastreamOf(streamName);
		GetOrCreateStreamHeader(command, metastream);
		command.CommandText =
			// language=SQLite
			"UPDATE streams SET deleted = 1 WHERE id = @metaId;";
		command.Parameters.AddWithValue("@metaId", metastream.HashedName);
		command.ExecuteNonQueryLogged(_logger);

		command.Parameters.Clear();
		transaction.Commit();

		_activity.Writer.TryWrite(default);

		return new TombstoneResp {
			Position = new() { CommitPosition = (ulong)position, PreparePosition = (ulong)position }
		};
	}

	// Soft delete: write a $metadata event to the stream's metastream with $tb = long.MaxValue.
	// This hides every existing event (reads surface StreamNotFound) while leaving the stream
	// recreatable. The events themselves are NOT physically removed.
	private DeleteResp DeleteStreamInternal(StreamName streamName, long expectedVersion) {
		using var transaction = _writeConnection.BeginTransaction(IsolationLevel.Serializable);
		using var command = new SqliteCommand { Connection = _writeConnection, Transaction = transaction };

		var (_, revision, _, deleted) = GetOrCreateStreamHeader(command, streamName);

		// A hard-deleted (tombstoned) stream cannot be soft-deleted again.
		if (deleted) {
			throw RpcExceptions.StreamDeleted(streamName.OriginalName);
		}

		// Expected-version check against the stream's current state.
		//   -2 Any            : always allowed
		//   -3 StreamExists   : allowed only if the stream currently has events
		//   -1 NoStream       : allowed only if the stream has never had events
		//   >=0               : must equal the current version
		var versionOk = expectedVersion switch {
			-2 => true,
			-3 => revision >= 0,
			-1 => revision < 0,
			_ => expectedVersion == revision
		};

		if (!versionOk) {
			throw RpcExceptions.WrongExpectedVersion("delete", streamName.OriginalName, expectedVersion, revision);
		}

		var position = WriteMetadataEvent(command, MetastreamOf(streamName), BuildSoftDeleteMetadata());

		transaction.Commit();

		_activity.Writer.TryWrite(default);

		return new DeleteResp {
			Position = new() { CommitPosition = (ulong)position, PreparePosition = (ulong)position }
		};
	}
}
