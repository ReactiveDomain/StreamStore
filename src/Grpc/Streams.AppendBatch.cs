using System.Buffers;
using System.Data;
using System.Data.Common;
using System.Runtime.InteropServices;
using System.Text;
using Google.Protobuf;
using Npgsql;
using NpgsqlTypes;
using PowerModels.Persistence.Streams;
using Uuid = KurrentDB.Client.Uuid;

// ReSharper disable once CheckNamespace
namespace PowerModels.Persistence.Grpc;

partial class Streams {
	private sealed class AppendBatchPlan {
		public required List<byte[]> EventIds { get; init; }
		public required List<long> StreamIds { get; init; }
		public required List<long> StreamVersions { get; init; }
		public required List<long> Positions { get; init; }
		public required List<string> CreatedUtc { get; init; }
		public required List<string> ContentTypes { get; init; }
		public required List<string> Types { get; init; }
		public required List<byte[]> Data { get; init; }
		public required List<byte[]> Metadata { get; init; }
		public required List<long?> LinkTargetPositions { get; init; }
		public required List<long> UpdateStreamIds { get; init; }
		public required List<long> UpdateVersions { get; init; }
		public required List<long> UpdatePositions { get; init; }
		public required long FinalUserRevision { get; init; }
		public required long FinalPosition { get; init; }
		public required Dictionary<string, StreamHeaderCacheEntry> UpdatedHeaders { get; init; }
	}

	private AppendResp AppendToStreamCore(PartitionWriter writer, StreamName streamName, long expectedVersion,
		List<(Uuid eventId, string eventType, string contentType, byte[] data, byte[] metadata)> events) {
		using var streamScope = _logger.BeginScope(new { streamName, expectedVersion });

		if (events.Count == 0) {
			using var emptyCommand = writer.Connection.CreateCommand();
			var (_, emptyRevision, emptyPosition, emptyDeleted) =
				GetOrCreateStreamHeader(writer, emptyCommand, streamName);
			if (emptyDeleted) {
				throw RpcExceptions.StreamDeleted(streamName.OriginalName);
			}

			return new AppendResp {
				Success = new AppendResp.Types.Success {
					CurrentRevision = (ulong)emptyRevision,
					Position = new() {
						CommitPosition = (ulong)emptyPosition,
						PreparePosition = (ulong)emptyPosition
					}
				}
			};
		}

		using var transaction = writer.BeginWriteTransaction();
		using var command = writer.Connection.CreateCommand();
		command.Transaction = transaction;

		BeginStreamHeaderCacheScope(writer);
		try {
			var (streamIdInternal, revision, position, deleted) = GetOrCreateStreamHeader(writer, command, streamName);

			if (deleted) {
				throw RpcExceptions.StreamDeleted(streamName.OriginalName);
			}

			// A hard-deleted stream's metastream stays READABLE but not WRITEABLE: once the underlying stream is
			// tombstoned, reject metadata writes to $$<stream> (the metastream row itself is not tombstoned, so it
			// can still be read for the $streamHardDeleted marker).
			if (IsMetastream(streamName) && IsHardDeleted(command, OriginalStreamOf(streamName))) {
				throw RpcExceptions.StreamDeleted(OriginalStreamOf(streamName).OriginalName);
			}

			var softDeletedStream = !IsMetastream(streamName) && IsSoftDeleted(command, streamName);
			var softDeletedMeta = IsMetastream(streamName) && IsSoftDeleted(command, OriginalStreamOf(streamName));

			if (softDeletedStream && expectedVersion == -4) {
				throw RpcExceptions.StreamDeleted(streamName.OriginalName);
			}

			bool VersionSatisfied(long currentRevision) =>
				expectedVersion == -2
				|| expectedVersion == currentRevision
				|| (softDeletedStream && expectedVersion == -1)
				|| (expectedVersion == -4
				    && (currentRevision >= 0 || GetStreamVersion(command, MetastreamOf(streamName)) >= 0));

			if (!VersionSatisfied(revision)) {
				// The header may have been served from the in-memory cache. Before returning a conflict to
				// the client, reconcile against authoritative DB state so a stale cache entry can't produce a
				// spurious WrongExpectedVersion (or hide a tombstone).
				(streamIdInternal, revision, position, deleted) = LoadStreamHeaderFromDb(writer, command, streamName);
				PutStreamHeaderCache(writer, streamName, streamIdInternal, revision, deleted);

				if (deleted) {
					throw RpcExceptions.StreamDeleted(streamName.OriginalName);
				}

				if (!VersionSatisfied(revision)) {
					RollbackStreamHeaderCacheScope(writer);
					return BuildWrongExpectedVersionResponse(expectedVersion, revision);
				}
			}

			var revisionBeforeAppend = revision;

			var plan = BuildAppendBatchPlan(writer, command, streamName, streamIdInternal, revision, position, events);

			if (_backend == StorageBackend.Postgres) {
				ExecutePostgresAppendBatch(command, plan);
			} else {
				ExecuteSqliteAppendBatch(command, plan);
			}

			position = plan.FinalPosition;
			revision = plan.FinalUserRevision;

			// The batch above may have just written to (and bumped) the metastream in this same uncommitted
			// transaction; the read-through cache is only refreshed at commit, so these recreate writes must
			// read the header straight from the DB (bypassStreamHeaderCache) to see the in-transaction version
			// and avoid a stale-version UNIQUE collision.
			if (softDeletedStream) {
				// Recreating (undeleting) a soft-deleted stream: append an explicit $streamUndeleted event whose
				// data hides the pre-delete events with a real truncate_before while preserving $maxCount/$acl
				// (soft-delete left the metadata intact), and flip state back to Active.
				var metastream = MetastreamOf(streamName);
				var existingMeta = GetLatestMetadataJson(command, streamName);
				(position, var metastreamHeader) = WriteMetastreamEvent(writer, command, metastream,
					Constants.EventTypes.StreamUndeleted, Constants.Metadata.ContentTypes.ApplicationJson,
					WithTruncateBefore(existingMeta, revisionBeforeAppend + 1), position,
					mirrorMetadata: true, bypassStreamHeaderCache: true);
				plan.UpdatedHeaders[metastream.HashedName] = metastreamHeader;
				SetState(command, streamName, Constants.Streams.StateActive);
			} else if (softDeletedMeta) {
				var originalStream = OriginalStreamOf(streamName);
				var recreateFrom = GetStreamVersion(command, originalStream) + 1;
				var existingMeta = GetLatestMetadataJson(command, originalStream);
				(position, var metastreamHeader) = WriteMetastreamEvent(writer, command, streamName,
					Constants.EventTypes.StreamUndeleted, Constants.Metadata.ContentTypes.ApplicationJson,
					WithTruncateBefore(existingMeta, recreateFrom), position,
					mirrorMetadata: true, bypassStreamHeaderCache: true);
				plan.UpdatedHeaders[streamName.HashedName] = metastreamHeader;
				SetState(command, originalStream, Constants.Streams.StateActive);
			}

			// A client writing $metadata directly to a metastream goes through the batch above (not
			// WriteMetastreamEvent), so mirror the resulting visibility metadata onto the original stream's row here.
			// The softDeletedMeta branch already mirrored via WriteMetastreamEvent, so skip it to avoid a double
			// write; and reuse the just-written metadata bytes from the batch rather than re-reading them from the DB.
			if (IsMetastream(streamName) && !softDeletedMeta) {
				byte[]? latestMetadata = null;
				for (var i = events.Count - 1; i >= 0; i--) {
					if (events[i].eventType == Constants.EventTypes.StreamMetadata) {
						latestMetadata = events[i].data;
						break;
					}
				}

				if (latestMetadata is not null) {
					MirrorMetadataToStreamRow(command, OriginalStreamOf(streamName), latestMetadata);
				}
			}

			transaction.Commit();
			CommitWritePosition(writer, position);

			RollbackStreamHeaderCacheScope(writer);
			foreach (var (hashed, entry) in plan.UpdatedHeaders) {
				writer.PutHeader(hashed, entry);
			}

			return new AppendResp {
				Success = new AppendResp.Types.Success {
					CurrentRevision = (ulong)revision,
					Position = new() {
						CommitPosition = (ulong)position,
						PreparePosition = (ulong)position
					}
				}
			};
		} catch {
			RollbackStreamHeaderCacheScope(writer);
			throw;
		}
	}

	private AppendBatchPlan BuildAppendBatchPlan(
		PartitionWriter writer,
		DbCommand command,
		StreamName streamName,
		long streamIdInternal,
		long revision,
		long position,
		List<(Uuid eventId, string eventType, string contentType, byte[] data, byte[] metadata)> events) {
		var writeCategoryLink = streamName.OriginalName.Contains('-');
		var categoryByteString = ByteString.CopyFromUtf8($"$ce-{streamName.Category}");
		var categoryStreamName = StreamName.Create(categoryByteString);
		var categoryMessageBytes = ArrayPool<byte>.Shared.Rent(categoryByteString.Span.Length + 16);

		var eventIds = new List<byte[]>();
		var streamIds = new List<long>();
		var streamVersions = new List<long>();
		var positions = new List<long>();
		var createdUtcList = new List<string>();
		var contentTypes = new List<string>();
		var types = new List<string>();
		var dataList = new List<byte[]>();
		var metadataList = new List<byte[]>();
		var linkTargetPositions = new List<long?>();

		var streamFinalVersion = new Dictionary<long, long>();
		var streamFinalPosition = new Dictionary<long, long>();
		var updatedHeaders = new Dictionary<string, StreamHeaderCacheEntry>();
		var batchOverlay = new Dictionary<string, StreamHeaderCacheEntry>();

		long categoryStreamIdInternal = 0;
		long categoryVersion = -1;
		if (writeCategoryLink) {
			categoryByteString.Span.CopyTo(categoryMessageBytes);
			(categoryStreamIdInternal, categoryVersion, _, _) =
				GetOrCreateStreamHeader(writer, command, categoryStreamName, batchOverlay);
		}

		// $streams is the stream-enumeration index (mirrors ESDB's IndexStreams "$streams" standard projection):
		// when a (non-system) stream is created — i.e. its event 0 is written — emit one $> link "0@<stream>" into
		// $streams. `revision` here is the stream's version BEFORE this append, so revision < 0 means a brand-new
		// stream. Resolve the $streams header once up front.
		var writeStreamsIndexLink = revision < 0 && !streamName.OriginalName.StartsWith('$');
		var streamsIndexName = StreamName.Create(ByteString.CopyFromUtf8(Constants.Streams.StreamsIndex));
		long streamsIndexStreamIdInternal = 0;
		long streamsIndexVersion = -1;
		if (writeStreamsIndexLink) {
			(streamsIndexStreamIdInternal, streamsIndexVersion, _, _) =
				GetOrCreateStreamHeader(writer, command, streamsIndexName, batchOverlay);
		}

		try {
			foreach (var (eventId, eventType, contentType, data, metadata) in events) {
				var refEventId = eventId;
				Span<long> msbLsb = MemoryMarshal.Cast<Uuid, long>(MemoryMarshal.CreateSpan(ref refEventId, 1));

				var eventTypeByteStream = ByteString.CopyFromUtf8($"$et-{eventType}");
				var eventTypeStreamName = StreamName.Create(eventTypeByteStream);
				var eventTypeMessageBytes = ArrayPool<byte>.Shared.Rent(eventTypeByteStream.Span.Length + 16);

				try {
					var eventTypeNameLength = eventTypeByteStream.Span.Length;
					eventTypeByteStream.Span.CopyTo(eventTypeMessageBytes);
					BitConverter.TryWriteBytes(eventTypeMessageBytes.AsSpan(eventTypeNameLength), msbLsb[0]);
					BitConverter.TryWriteBytes(eventTypeMessageBytes.AsSpan(eventTypeNameLength + sizeof(long)),
						msbLsb[1]);

					var eventTypeEventId = _eventTypeDeterministicGuidGenerator.Create(
						eventTypeMessageBytes.AsSpan(0, eventTypeNameLength + 16));

					Guid categoryEventId = default;
					if (writeCategoryLink) {
						var categoryNameLength = categoryByteString.Span.Length;
						BitConverter.TryWriteBytes(categoryMessageBytes.AsSpan(categoryNameLength), msbLsb[0]);
						BitConverter.TryWriteBytes(categoryMessageBytes.AsSpan(categoryNameLength + sizeof(long)),
							msbLsb[1]);
						categoryEventId = _categoryDeterministicGuidGenerator.Create(
							categoryMessageBytes.AsSpan(0, categoryNameLength + 16));
					}

					var (eventTypeStreamIdInternal, eventTypeVersionInternal, _, _) =
						GetOrCreateStreamHeader(writer, command, eventTypeStreamName, batchOverlay);

					var createdUtc = _systemClock.UtcNow.ToString("O");
					var userRevision = ++revision;
					var userPosition = ++position;

					AddRow(eventIds, streamIds, streamVersions, positions, createdUtcList, contentTypes, types,
						dataList, metadataList, linkTargetPositions,
						eventId.ToGuid().ToByteArray(), streamIdInternal, userRevision, userPosition, createdUtc,
						contentType, eventType, data, metadata, null);

					var etRevision = eventTypeVersionInternal + 1;
					var etPosition = ++position;
					AddRow(eventIds, streamIds, streamVersions, positions, createdUtcList, contentTypes, types,
						dataList, metadataList, linkTargetPositions,
						eventTypeEventId.ToByteArray(), eventTypeStreamIdInternal, etRevision, etPosition, createdUtc,
						Constants.Metadata.ContentTypes.ApplicationOctetStream, Constants.EventTypes.LinkTo,
						Encoding.UTF8.GetBytes($"{userRevision}@{streamName.OriginalName}"), Array.Empty<byte>(),
						userPosition);

					batchOverlay[eventTypeStreamName.HashedName] =
						new StreamHeaderCacheEntry(eventTypeStreamIdInternal, etRevision, false);
					updatedHeaders[eventTypeStreamName.HashedName] =
						new StreamHeaderCacheEntry(eventTypeStreamIdInternal, etRevision, false);

					if (writeCategoryLink) {
						var ceRevision = ++categoryVersion;
						var cePosition = ++position;
						AddRow(eventIds, streamIds, streamVersions, positions, createdUtcList, contentTypes, types,
							dataList, metadataList, linkTargetPositions,
							categoryEventId.ToByteArray(), categoryStreamIdInternal, ceRevision, cePosition,
							createdUtc,
							Constants.Metadata.ContentTypes.ApplicationOctetStream, Constants.EventTypes.LinkTo,
							Encoding.UTF8.GetBytes($"{userRevision}@{streamName.OriginalName}"), Array.Empty<byte>(),
							userPosition);

						streamFinalVersion[categoryStreamIdInternal] = ceRevision;
						streamFinalPosition[categoryStreamIdInternal] = cePosition;
						batchOverlay[categoryStreamName.HashedName] =
							new StreamHeaderCacheEntry(categoryStreamIdInternal, ceRevision, false);
						updatedHeaders[categoryStreamName.HashedName] =
							new StreamHeaderCacheEntry(categoryStreamIdInternal, ceRevision, false);
					}

					if (writeStreamsIndexLink && userRevision == 0) {
						var siRevision = ++streamsIndexVersion;
						var siPosition = ++position;
						AddRow(eventIds, streamIds, streamVersions, positions, createdUtcList, contentTypes, types,
							dataList, metadataList, linkTargetPositions,
							_streamsIndexDeterministicGuidGenerator.Create(
								Encoding.UTF8.GetBytes(streamName.OriginalName)).ToByteArray(),
							streamsIndexStreamIdInternal, siRevision, siPosition, createdUtc,
							Constants.Metadata.ContentTypes.ApplicationOctetStream, Constants.EventTypes.LinkTo,
							Encoding.UTF8.GetBytes($"0@{streamName.OriginalName}"), Array.Empty<byte>(), userPosition);

						streamFinalVersion[streamsIndexStreamIdInternal] = siRevision;
						streamFinalPosition[streamsIndexStreamIdInternal] = siPosition;
						batchOverlay[streamsIndexName.HashedName] =
							new StreamHeaderCacheEntry(streamsIndexStreamIdInternal, siRevision, false);
						updatedHeaders[streamsIndexName.HashedName] =
							new StreamHeaderCacheEntry(streamsIndexStreamIdInternal, siRevision, false);
					}

					streamFinalVersion[streamIdInternal] = userRevision;
					streamFinalPosition[streamIdInternal] = userPosition;
					streamFinalVersion[eventTypeStreamIdInternal] = etRevision;
					streamFinalPosition[eventTypeStreamIdInternal] = etPosition;
				} finally {
					ArrayPool<byte>.Shared.Return(eventTypeMessageBytes);
				}
			}
		} finally {
			ArrayPool<byte>.Shared.Return(categoryMessageBytes);
		}

		updatedHeaders[streamName.HashedName] = new StreamHeaderCacheEntry(streamIdInternal, revision, false);

		var updateStreamIds = new List<long>();
		var updateVersions = new List<long>();
		var updatePositions = new List<long>();
		foreach (var (id, ver) in streamFinalVersion) {
			updateStreamIds.Add(id);
			updateVersions.Add(ver);
			updatePositions.Add(streamFinalPosition[id]);
		}

		return new AppendBatchPlan {
			EventIds = eventIds,
			StreamIds = streamIds,
			StreamVersions = streamVersions,
			Positions = positions,
			CreatedUtc = createdUtcList,
			ContentTypes = contentTypes,
			Types = types,
			Data = dataList,
			Metadata = metadataList,
			LinkTargetPositions = linkTargetPositions,
			UpdateStreamIds = updateStreamIds,
			UpdateVersions = updateVersions,
			UpdatePositions = updatePositions,
			FinalUserRevision = revision,
			FinalPosition = position,
			UpdatedHeaders = updatedHeaders
		};
	}

	private static void AddRow(
		List<byte[]> eventIds, List<long> streamIds, List<long> streamVersions, List<long> positions,
		List<string> createdUtcList, List<string> contentTypes, List<string> types, List<byte[]> dataList,
		List<byte[]> metadataList, List<long?> linkTargetPositions,
		byte[] eventId, long streamIdInternal, long streamVersion, long rowPosition, string createdUtc,
		string contentType, string type, byte[] data, byte[] metadata, long? linkTargetPosition) {
		eventIds.Add(eventId);
		streamIds.Add(streamIdInternal);
		streamVersions.Add(streamVersion);
		positions.Add(rowPosition);
		createdUtcList.Add(createdUtc);
		contentTypes.Add(contentType);
		types.Add(type);
		dataList.Add(data);
		metadataList.Add(metadata);
		linkTargetPositions.Add(linkTargetPosition);
	}

	private void ExecutePostgresAppendBatch(DbCommand command, AppendBatchPlan plan) {
		command.Parameters.Clear();
		command.CommandText =
			"""
			SELECT streamstore_append_batch(
			    @event_id, @stream_id_internal, @stream_version, @msg_position,
			    @created_utc, @content_type, @type, @data, @metadata, @link_target_position,
			    @update_stream_id, @update_version, @update_msg_position);
			""";

		command.Parameters.Add(new NpgsqlParameter("event_id", NpgsqlDbType.Bytea | NpgsqlDbType.Array) {
			Value = plan.EventIds.ToArray()
		});
		command.Parameters.Add(new NpgsqlParameter("stream_id_internal", NpgsqlDbType.Bigint | NpgsqlDbType.Array) {
			Value = plan.StreamIds.ToArray()
		});
		command.Parameters.Add(new NpgsqlParameter("stream_version", NpgsqlDbType.Bigint | NpgsqlDbType.Array) {
			Value = plan.StreamVersions.ToArray()
		});
		command.Parameters.Add(new NpgsqlParameter("msg_position", NpgsqlDbType.Bigint | NpgsqlDbType.Array) {
			Value = plan.Positions.ToArray()
		});
		command.Parameters.Add(new NpgsqlParameter("created_utc", NpgsqlDbType.Text | NpgsqlDbType.Array) {
			Value = plan.CreatedUtc.ToArray()
		});
		command.Parameters.Add(new NpgsqlParameter("content_type", NpgsqlDbType.Text | NpgsqlDbType.Array) {
			Value = plan.ContentTypes.ToArray()
		});
		command.Parameters.Add(new NpgsqlParameter("type", NpgsqlDbType.Text | NpgsqlDbType.Array) {
			Value = plan.Types.ToArray()
		});
		command.Parameters.Add(new NpgsqlParameter("data", NpgsqlDbType.Bytea | NpgsqlDbType.Array) {
			Value = plan.Data.ToArray()
		});
		command.Parameters.Add(new NpgsqlParameter("metadata", NpgsqlDbType.Bytea | NpgsqlDbType.Array) {
			Value = plan.Metadata.ToArray()
		});
		command.Parameters.Add(new NpgsqlParameter("link_target_position", NpgsqlDbType.Bigint | NpgsqlDbType.Array) {
			Value = plan.LinkTargetPositions.ToArray()
		});
		command.Parameters.Add(new NpgsqlParameter("update_stream_id", NpgsqlDbType.Bigint | NpgsqlDbType.Array) {
			Value = plan.UpdateStreamIds.ToArray()
		});
		command.Parameters.Add(new NpgsqlParameter("update_version", NpgsqlDbType.Bigint | NpgsqlDbType.Array) {
			Value = plan.UpdateVersions.ToArray()
		});
		command.Parameters.Add(new NpgsqlParameter("update_msg_position", NpgsqlDbType.Bigint | NpgsqlDbType.Array) {
			Value = plan.UpdatePositions.ToArray()
		});

		var result = command.ExecuteScalarLogged(_logger);
		var finalPosition = result switch {
			long l => l,
			int i => i,
			decimal d => (long)d,
			_ => throw new InvalidOperationException(
				$"streamstore_append_batch returned unexpected type: {result?.GetType().Name ?? "null"}")
		};
		if (finalPosition != plan.FinalPosition) {
			throw new InvalidOperationException(
				$"streamstore_append_batch returned unexpected position: {finalPosition}, expected {plan.FinalPosition}.");
		}
	}

	// SQLite caps bound parameters per statement (SQLITE_MAX_VARIABLE_NUMBER). At 10 params/row a single
	// INSERT would overflow for large appends, so the rows are chunked across multiple INSERTs inside the
	// one append transaction. 500 rows (5000 params) stays well under the limit on any supported SQLite.
	private const int SqliteInsertRowsPerStatement = 500;

	private void ExecuteSqliteAppendBatch(DbCommand command, AppendBatchPlan plan) {
		var rowCount = plan.EventIds.Count;
		if (rowCount == 0) {
			return;
		}

		for (var offset = 0; offset < rowCount; offset += SqliteInsertRowsPerStatement) {
			var chunkRows = Math.Min(SqliteInsertRowsPerStatement, rowCount - offset);

			var values = new StringBuilder();
			for (var i = 0; i < chunkRows; i++) {
				if (i > 0) {
					values.Append(',');
				}

				values.Append(
					$"(@eventId{i}, @streamId{i}, @position{i}, @streamVersion{i}, @createdUtc{i}, @contentType{i}, @type{i}, @data{i}, @metadata{i}, @linkTarget{i})");
			}

			command.Parameters.Clear();
			command.CommandText =
				$"""
				INSERT INTO messages(
				    event_id, stream_id_internal, [position], stream_version, created_utc, content_type, type, data, metadata, link_target_position
				)
				VALUES {values};
				""";

			for (var i = 0; i < chunkRows; i++) {
				var row = offset + i;
				command.AddWithValue($"@eventId{i}", plan.EventIds[row]);
				command.AddWithValue($"@streamId{i}", plan.StreamIds[row]);
				command.AddWithValue($"@position{i}", plan.Positions[row]);
				command.AddWithValue($"@streamVersion{i}", plan.StreamVersions[row]);
				command.AddWithValue($"@createdUtc{i}", plan.CreatedUtc[row]);
				command.AddWithValue($"@contentType{i}", plan.ContentTypes[row]);
				command.AddWithValue($"@type{i}", plan.Types[row]);
				command.AddWithValue($"@data{i}", plan.Data[row]);
				command.AddWithValue($"@metadata{i}", plan.Metadata[row]);
				command.AddWithValue($"@linkTarget{i}", plan.LinkTargetPositions[row]);
			}

			command.ExecuteNonQueryLogged(_logger);
		}

		for (var i = 0; i < plan.UpdateStreamIds.Count; i++) {
			command.Parameters.Clear();
			command.CommandText =
				"""
				UPDATE streams
				SET version = @version, [position] = @position
				WHERE id_internal = @id;
				""";
			command.AddWithValue("@id", plan.UpdateStreamIds[i]);
			command.AddWithValue("@version", plan.UpdateVersions[i]);
			command.AddWithValue("@position", plan.UpdatePositions[i]);
			command.ExecuteNonQueryLogged(_logger);
		}

		command.Parameters.Clear();
	}
}
