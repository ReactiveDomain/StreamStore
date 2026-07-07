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

		// Metadata streams are not independently deletable; they are governed by their owning stream's lifecycle.
		if (IsMetastream(streamName)) {
			throw RpcExceptions.CannotDeleteMetastream(streamName.OriginalName);
		}

		// System streams ($ce-/$et-/$streams/...) are server-managed indexes exempt from lifecycle state:
		// GetStreamReadState hardcodes softDeleted=false for them and the index writers never re-check the
		// deleted flag, so a delete here would split-brain reads vs link resolution (soft) or permanently
		// corrupt the index while writes continue into it (tombstone). Reject instead.
		if (streamName.OriginalName.StartsWith('$')) {
			throw RpcExceptions.CannotDeleteSystemStream(streamName.OriginalName);
		}

		// GetOrCreateStreamHeader can speculatively INSERT a streams row for a never-existent stream inside this
		// uncommitted transaction AND cache its id_internal. A failure below (e.g. WrongExpectedVersion) rolls the
		// row back with the transaction, so the cache entry must be rolled back too — otherwise a later append is
		// served the phantom id_internal and writes events attached to a nonexistent stream. Same scope pattern as
		// AppendToStreamCore.
		BeginStreamHeaderCacheScope(writer);
		try {
			var (streamIdInternal, revision, position, state) = GetOrCreateStreamHeader(writer, command, streamName);

			if (state == Constants.Streams.StateHardDeleted) {
				throw RpcExceptions.StreamDeleted(streamName.OriginalName);
			}

			// Mirror soft Delete's expected-version decoding (Any / StreamExists / NoStream / exact). The previous
			// `expectedVersion != -2 && expectedVersion != revision` decoded only Any, so Tombstone(StreamExists)
			// on an existing stream computed `-4 != revision` and wrongly threw — KurrentDB lets it succeed.
			var versionOk = expectedVersion switch {
				-2 => true,            // Any
				-4 => revision >= 0,   // StreamExists
				-1 => revision < 0,    // NoStream
				_ => expectedVersion == revision
			};

			if (!versionOk) {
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
				SET state = @state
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
			command.AddWithValue("@state", Constants.Streams.StateHardDeleted);

			command.ExecuteNonQueryLogged(_logger);

			command.Parameters.Clear();

			// Record the hard-delete explicitly in the metastream (data = the stream's final metadata) and leave the
			// metastream READABLE — GetStreamMetadata on a tombstoned stream returns this $streamHardDeleted marker.
			// The metastream is made read-only by the original stream's HardDeleted state (see the metastream write
			// guard in AppendStreamCore), not by tombstoning the metastream row itself.
			var metastream = MetastreamOf(streamName);
			var existingMeta = GetLatestMetadataJson(command, streamName);
			var finalMeta = existingMeta is { Length: > 0 } ? existingMeta : EmptyMetadataJson;
			(position, var metastreamHeader) = WriteMetastreamEvent(writer, command, metastream,
				Constants.EventTypes.StreamHardDeleted, Constants.Metadata.ContentTypes.ApplicationJson, finalMeta,
				position, mirrorMetadata: false, bypassStreamHeaderCache: true);

			transaction.Commit();
			CommitWritePosition(writer, position);

			// Revert speculative cache entries from the header lookup, then apply committed truth: evict the
			// tombstoned stream (next read-through reloads it HardDeleted) and publish the metastream's new head.
			RollbackStreamHeaderCacheScope(writer);
			RemoveStreamHeaderCache(writer, streamName);
			PutStreamHeaderCache(writer, metastream, metastreamHeader);

			_activity.Writer.TryWrite(default);

			return new TombstoneResp {
				Position = new() { CommitPosition = (ulong)position, PreparePosition = (ulong)position }
			};
		} catch {
			RollbackStreamHeaderCacheScope(writer);
			throw;
		}
	}

	private DeleteResp DeleteStreamInternal(PartitionWriter writer, StreamName streamName, long expectedVersion) {
		using var transaction = writer.BeginWriteTransaction();
		using var command = writer.Connection.CreateCommand();
		command.Transaction = transaction;

		// Metadata streams are not independently deletable; they are governed by their owning stream's lifecycle.
		if (IsMetastream(streamName)) {
			throw RpcExceptions.CannotDeleteMetastream(streamName.OriginalName);
		}

		// System streams are never deletable — see the matching guard and rationale in TombstoneStreamInternal.
		if (streamName.OriginalName.StartsWith('$')) {
			throw RpcExceptions.CannotDeleteSystemStream(streamName.OriginalName);
		}

		// One read of the stream's lifecycle state (version + hard/soft-deleted) instead of a header lookup plus a
		// separate IsSoftDeleted query. Unlike Tombstone, no header-cache scope is needed here: GetStreamReadState
		// neither inserts a streams row nor writes the cache, so a failure below leaves nothing to roll back.
		var (revision, deleted, _, softDeleted) = GetStreamReadState(command, streamName);

		if (deleted) {
			throw RpcExceptions.StreamDeleted(streamName.OriginalName);
		}

		// Soft-deleting an already soft-deleted stream is idempotent — and this check INTENTIONALLY precedes the
		// expected-version check below. The stream is already deleted, so a repeat delete (even with a mismatched
		// expected version) is a SUCCESS: returning WrongExpectedVersion here would wrongly imply the stream is not
		// deleted. We also avoid writing a second $streamSoftDeleted marker (which would spam the metastream and
		// re-bump its version). This is the authoritative behaviour — see the
		// soft_deleting_an_already_soft_deleted_stream_is_idempotent test.
		if (softDeleted) {
			var lastPosition = GetLastUsedGlobalPosition(writer, command);
			return new DeleteResp {
				Position = new() { CommitPosition = (ulong)lastPosition, PreparePosition = (ulong)lastPosition }
			};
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
		// Soft-delete is an explicit lifecycle transition: append a $streamSoftDeleted event to the metastream
		// whose DATA is the stream's current metadata (so the client's verbatim GetStreamMetadata still returns
		// $maxCount/$acl/custom — nothing is clobbered and no $tb=MaxValue sentinel is introduced), and flip the
		// state column to SoftDeleted (which is what makes reads return NotFound). The metastream write advances
		// the metastream revision and the log position.
		var existingMeta = GetLatestMetadataJson(command, streamName);
		var currentMeta = existingMeta is { Length: > 0 } ? existingMeta : EmptyMetadataJson;
		(var position, var metastreamHeader) = WriteMetastreamEvent(writer, command, metastream,
			Constants.EventTypes.StreamSoftDeleted, Constants.Metadata.ContentTypes.ApplicationJson, currentMeta,
			GetLastUsedGlobalPosition(writer, command), mirrorMetadata: true, bypassStreamHeaderCache: true);

		SetState(command, streamName, Constants.Streams.StateSoftDeleted);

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
