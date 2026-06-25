using System.Data.Common;
using Grpc.Core;
using PowerModels.Persistence.Streams;

// ReSharper disable once CheckNamespace
namespace PowerModels.Persistence.Grpc;

partial class Streams {
	public override async Task<DeleteResp> Delete(DeleteReq request, ServerCallContext context) {
		var options = request.Options;
		var expectedVersion = options.ExpectedStreamRevisionCase switch {
			DeleteReq.Types.Options.ExpectedStreamRevisionOneofCase.Revision => Convert.ToInt64(options.Revision),
			DeleteReq.Types.Options.ExpectedStreamRevisionOneofCase.Any => -2,
			DeleteReq.Types.Options.ExpectedStreamRevisionOneofCase.StreamExists => -4,
			DeleteReq.Types.Options.ExpectedStreamRevisionOneofCase.NoStream => -1,
			_ => throw RpcExceptions.InvalidArgument(options.ExpectedStreamRevisionCase)
		};

		var partition = ResolvePartition(context);
		var writer = EnsurePartition(partition);
		var streamName = NormalizeRequestStream(options.StreamIdentifier, partition);

		var tcs = new TaskCompletionSource<DeleteResp>();
		await writer.Enqueue(new WriteMessage.Delete(streamName, expectedVersion, tcs));
		return await tcs.Task;
	}

	public override async Task<TombstoneResp> Tombstone(TombstoneReq request, ServerCallContext context) {
		var options = request.Options;
		var expectedVersion = options.ExpectedStreamRevisionCase switch {
			TombstoneReq.Types.Options.ExpectedStreamRevisionOneofCase.Revision => Convert.ToInt64(options.Revision),
			TombstoneReq.Types.Options.ExpectedStreamRevisionOneofCase.Any => -2,
			TombstoneReq.Types.Options.ExpectedStreamRevisionOneofCase.StreamExists => -4,
			TombstoneReq.Types.Options.ExpectedStreamRevisionOneofCase.NoStream => -1,
			_ => throw RpcExceptions.InvalidArgument(options.ExpectedStreamRevisionCase)
		};

		var partition = ResolvePartition(context);
		var writer = EnsurePartition(partition);
		var streamName = NormalizeRequestStream(options.StreamIdentifier, partition);

		var tcs = new TaskCompletionSource<TombstoneResp>();
		await writer.Enqueue(new WriteMessage.Tombstone(streamName, expectedVersion, tcs));
		return await tcs.Task;
	}

	private TombstoneResp TombstoneStreamInternal(PartitionWriter writer, StreamName streamName, long expectedVersion) {
		using var transaction = writer.BeginWriteTransaction();
		using var command = writer.Connection.CreateCommand();
		command.Transaction = transaction;

		var (streamIdInternal, revision, position, deleted) = GetOrCreateStreamHeader(writer, command, streamName);

		if (deleted) {
			throw RpcExceptions.StreamDeleted(streamName.OriginalName);
		}

		if (expectedVersion != -2 && expectedVersion != revision) {
			throw RpcExceptions.WrongExpectedVersion("tombstone", streamName.OriginalName, expectedVersion, revision);
		}

		position++;
		var positionColumn = PositionColumn;
		command.CommandText =
			$"""
			INSERT INTO messages(
				event_id, stream_id_internal, {positionColumn}, stream_version, created_utc, content_type, type, data, metadata
			)
			VALUES(
				@eventId, @id, @position, @streamVersion, @createdUtc, @contentType, @type, @data, @metadata
			);
			UPDATE streams
			SET deleted = 1
			WHERE id_internal = @id;
			""";
		command.AddWithValue("@eventId", Guid.NewGuid().ToByteArray());
		command.AddWithValue("@id", streamIdInternal);
		command.AddWithValue("@position", position);
		command.AddWithValue("@streamVersion", long.MaxValue);
		command.AddWithValue("@createdUtc", _systemClock.UtcNow.ToString("O"));
		command.AddWithValue("@contentType", Constants.Metadata.ContentTypes.ApplicationOctetStream);
		command.AddWithValue("@type", Constants.EventTypes.StreamDeleted);
		command.AddWithValue("@data", Array.Empty<byte>());
		command.AddWithValue("@metadata", Array.Empty<byte>());

		command.ExecuteNonQueryLogged(_logger);

		command.Parameters.Clear();

		var metastream = MetastreamOf(streamName);
		GetOrCreateStreamHeader(writer, command, metastream);
		command.CommandText = "UPDATE streams SET deleted = 1 WHERE id = @metaId;";
		command.AddWithValue("@metaId", metastream.HashedName);
		command.ExecuteNonQueryLogged(_logger);

		command.Parameters.Clear();
		transaction.Commit();
		CommitWritePosition(writer, position);

		RemoveStreamHeaderCache(writer, streamName);
		RemoveStreamHeaderCache(writer, metastream);

		_activity.Writer.TryWrite(default);

		return new TombstoneResp {
			Position = new() { CommitPosition = (ulong)position, PreparePosition = (ulong)position }
		};
	}

	private DeleteResp DeleteStreamInternal(PartitionWriter writer, StreamName streamName, long expectedVersion) {
		using var transaction = writer.BeginWriteTransaction();
		using var command = writer.Connection.CreateCommand();
		command.Transaction = transaction;

		var (_, revision, _, deleted) = GetOrCreateStreamHeaderFromDb(writer, command, streamName);

		if (deleted) {
			throw RpcExceptions.StreamDeleted(streamName.OriginalName);
		}

		var versionOk = expectedVersion switch {
			-2 => true,
			-4 => revision >= 0,
			-1 => revision < 0,
			_ => expectedVersion == revision
		};

		if (!versionOk) {
			throw RpcExceptions.WrongExpectedVersion("delete", streamName.OriginalName, expectedVersion, revision);
		}

		var metastream = MetastreamOf(streamName);

		// A soft delete only marks existing data as deleted (it writes a $tb marker to the metastream). A
		// stream that has never existed — no events and no metastream — has nothing to soft-delete, so reject
		// it with WrongExpectedVersion regardless of expected version. This mirrors ESDB/KurrentDB, whose
		// soft-delete path applies this guard after the expected-version check. (Tombstone/hard delete has no
		// such guard: a permanent tombstone is meaningful even for a never-existent stream.)
		if (revision < 0 && GetStreamVersion(command, metastream) < 0) {
			throw RpcExceptions.WrongExpectedVersion("delete", streamName.OriginalName, expectedVersion, revision);
		}
		(var position, var metastreamHeader) = WriteMetadataEvent(writer, command, metastream, BuildSoftDeleteMetadata(),
			GetLastUsedGlobalPosition(writer, command), bypassStreamHeaderCache: true);

		transaction.Commit();
		CommitWritePosition(writer, position);

		RemoveStreamHeaderCache(writer, streamName);
		PutStreamHeaderCache(writer, metastream, metastreamHeader);

		_activity.Writer.TryWrite(default);

		return new DeleteResp {
			Position = new() { CommitPosition = (ulong)position, PreparePosition = (ulong)position }
		};
	}
}
