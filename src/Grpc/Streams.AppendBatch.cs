using System.Buffers;
using System.Data;
using System.Data.Common;
using System.Runtime.InteropServices;
using System.Text;
using Google.Protobuf;
using Npgsql;
using NpgsqlTypes;
using ReactiveDomain.StreamStore.Streams;
using Uuid = KurrentDB.Client.Uuid;

// ReSharper disable once CheckNamespace
namespace ReactiveDomain.StreamStore.Grpc;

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

		// Validate before any DB work (covers every entry, including the idempotent-retry re-entry): a rejected
		// metastream write leaves no partial state.
		if (IsMetastream(streamName)) {
			foreach (var (_, _, _, data, _) in events) {
				ValidateMetastreamEventData(streamName, data);
			}
		}

		if (events.Count == 0) {
			using var emptyCommand = writer.Connection.CreateCommand();
			var (_, emptyRevision, emptyPosition, emptyState) =
				GetOrCreateStreamHeader(writer, emptyCommand, streamName);

			// This path serves both genuine zero-event appends and the idempotent-retry re-entry after every
			// proposed event was stripped as a duplicate. Either way nothing is written, so nothing can un-delete
			// a soft-deleted stream — returning Success would tell the client its events are stored while the
			// stream still reads NotFound. Surface the true lifecycle state instead (hard OR soft deleted).
			if (emptyState != Constants.Streams.StateActive) {
				throw RpcExceptions.StreamDeleted(streamName.OriginalName);
			}

			// A tombstoned stream's metastream is read-only; mirror the non-empty path's guard so an empty append
			// to $$<stream> cannot report the metadata write path open. Owner SOFT delete is deliberately allowed
			// here: an empty metastream append cannot un-delete, and failing a benign idempotent $metadata retry
			// after the owner's recreate already committed would be wrong.
			if (IsMetastream(streamName)
			    && GetState(emptyCommand, OriginalStreamOf(streamName)) == Constants.Streams.StateHardDeleted) {
				throw RpcExceptions.StreamDeleted(OriginalStreamOf(streamName).OriginalName);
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
			var (streamIdInternal, revision, position, state) = GetOrCreateStreamHeader(writer, command, streamName);

			if (state == Constants.Streams.StateHardDeleted) {
				throw RpcExceptions.StreamDeleted(streamName.OriginalName);
			}

			// The target's own tri-state comes from the (coherent, single-writer) header cache; a metastream's
			// OWNER state still needs one direct lookup — compute the owner name and its state exactly once.
			var isMetastream = IsMetastream(streamName);
			var ownerStream = isMetastream ? OriginalStreamOf(streamName) : streamName;
			var ownerState = isMetastream ? GetState(command, ownerStream) : state;

			// A hard-deleted stream's metastream stays READABLE but not WRITEABLE: once the underlying stream is
			// tombstoned, reject metadata writes to $$<stream> (the metastream row itself is not tombstoned, so it
			// can still be read for the $streamHardDeleted marker).
			if (isMetastream && ownerState == Constants.Streams.StateHardDeleted) {
				throw RpcExceptions.StreamDeleted(ownerStream.OriginalName);
			}

			var softDeletedStream = !isMetastream && state == Constants.Streams.StateSoftDeleted;
			var softDeletedMeta = isMetastream && ownerState == Constants.Streams.StateSoftDeleted;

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
				// spurious WrongExpectedVersion (or hide a tombstone / soft delete).
				(streamIdInternal, revision, position, state) = LoadStreamHeaderFromDb(writer, command, streamName);
				PutStreamHeaderCache(writer, streamName, streamIdInternal, revision, state);

				if (state == Constants.Streams.StateHardDeleted) {
					throw RpcExceptions.StreamDeleted(streamName.OriginalName);
				}

				softDeletedStream = !isMetastream && state == Constants.Streams.StateSoftDeleted;

				if (!VersionSatisfied(revision)) {
					RollbackStreamHeaderCacheScope(writer);
					return BuildWrongExpectedVersionResponse(expectedVersion, revision);
				}
			}

			var plan = BuildAppendBatchPlan(writer, command, streamName, streamIdInternal, revision, position, events,
				undeletingCurrentStream: softDeletedStream);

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
			if (softDeletedStream || softDeletedMeta) {
				// Un-deleting a soft-deleted stream: soft delete only flips a state flag (the events were never
				// removed), so un-delete RESTORES the pre-delete events rather than hiding them behind a truncate
				// floor. WriteUndeleteTransition writes an explicit $streamUndeleted marker carrying the preserved
				// metadata as-is ($maxCount/$acl and any real $tb the client set survive) and flips state to Active.
				// Deliberate divergence from KurrentDB (whose recreate hides the old generation); if a future
				// scavenge physically removes events they cannot be restored, but nothing removes them today.
				//
				// Two entry shapes: appending to the user stream (softDeletedStream) writes the marker to its
				// metastream; writing $metadata directly to the metastream (softDeletedMeta) — that very metastream
				// IS the stream being appended to, so the marker bumps it and its head becomes the reported revision.
				var metastream = softDeletedStream ? MetastreamOf(streamName) : streamName;
				var streamToActivate = softDeletedStream ? streamName : OriginalStreamOf(streamName);
				(position, var metastreamHeader) = WriteUndeleteTransition(writer, command, metastream, streamToActivate, position);
				plan.UpdatedHeaders[metastream.HashedName] = metastreamHeader;
				if (softDeletedMeta) {
					revision = metastreamHeader.Version;
				}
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

			// A direct-metastream recreate (softDeletedMeta) flipped the OWNER stream's state to Active, but only
			// the metastream's header is in UpdatedHeaders — evict the owner's entry so the next read-through
			// rebuilds it with the new state instead of serving a stale SoftDeleted header.
			if (softDeletedMeta) {
				RemoveStreamHeaderCache(writer, ownerStream);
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
		List<(Uuid eventId, string eventType, string contentType, byte[] data, byte[] metadata)> events,
		bool undeletingCurrentStream = false) {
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

		// revision -> global position for events appended to the current stream in THIS batch, so a user $> link
		// pointing at an earlier event of the same batch resolves without a DB round-trip (the batch's own rows
		// are not yet committed and therefore invisible to an in-transaction lookup).
		var currentStreamBatchPositions = new Dictionary<long, long>();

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
			// The discarded state is safe: $streams (like the $ce-/$et- headers above) is a $-prefixed system
			// stream, and those can never be deleted (CannotDeleteSystemStream guards in Streams.Delete.cs).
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

					// Custom $> link events are mapped and validated at creation: resolve {revision}@{target} to the
					// target event's global position so reads use the fast self-join (ResolutionColumns) instead of the
					// per-row ResolveLink fallback, and reject dangling/malformed links up front. This is a deliberate
					// divergence from KurrentDB, which writes links permissively and resolves them lazily at read time.
					var userLinkTarget = eventType == Constants.EventTypes.LinkTo
						? ResolveUserLinkTargetPosition(writer, command, data, streamName, currentStreamBatchPositions,
							undeletingCurrentStream)
						: (long?)null;

					AddRow(eventIds, streamIds, streamVersions, positions, createdUtcList, contentTypes, types,
						dataList, metadataList, linkTargetPositions,
						eventId.ToGuid().ToByteArray(), streamIdInternal, userRevision, userPosition, createdUtc,
						contentType, eventType, data, metadata, userLinkTarget);

					currentStreamBatchPositions[userRevision] = userPosition;

					var etRevision = eventTypeVersionInternal + 1;
					var etPosition = ++position;
					AddRow(eventIds, streamIds, streamVersions, positions, createdUtcList, contentTypes, types,
						dataList, metadataList, linkTargetPositions,
						eventTypeEventId.ToByteArray(), eventTypeStreamIdInternal, etRevision, etPosition, createdUtc,
						Constants.Metadata.ContentTypes.ApplicationOctetStream, Constants.EventTypes.LinkTo,
						Encoding.UTF8.GetBytes($"{userRevision}@{streamName.OriginalName}"), Array.Empty<byte>(),
						userPosition);

					batchOverlay[eventTypeStreamName.HashedName] =
						new StreamHeaderCacheEntry(eventTypeStreamIdInternal, etRevision, Constants.Streams.StateActive);
					updatedHeaders[eventTypeStreamName.HashedName] =
						new StreamHeaderCacheEntry(eventTypeStreamIdInternal, etRevision, Constants.Streams.StateActive);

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
							new StreamHeaderCacheEntry(categoryStreamIdInternal, ceRevision, Constants.Streams.StateActive);
						updatedHeaders[categoryStreamName.HashedName] =
							new StreamHeaderCacheEntry(categoryStreamIdInternal, ceRevision, Constants.Streams.StateActive);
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
							new StreamHeaderCacheEntry(streamsIndexStreamIdInternal, siRevision, Constants.Streams.StateActive);
						updatedHeaders[streamsIndexName.HashedName] =
							new StreamHeaderCacheEntry(streamsIndexStreamIdInternal, siRevision, Constants.Streams.StateActive);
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

		// Post-commit the appended-to stream is always Active: a soft-deleted stream is un-deleted by this very
		// append (WriteUndeleteTransition), and a hard-deleted one was rejected before planning.
		updatedHeaders[streamName.HashedName] =
			new StreamHeaderCacheEntry(streamIdInternal, revision, Constants.Streams.StateActive);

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

	// Resolves a user-authored $> link payload ({revision}@{targetStream}) to the target event's global position,
	// validating the target exists at append time. Resolution order: (1) an earlier event of the same stream in this
	// uncommitted batch, then (2) committed state via a single in-transaction lookup on the write connection (already
	// pinned to the partition's schema). A malformed payload or a target event that does not exist (dangling link) is
	// rejected with InvalidArgument — a deliberate divergence from KurrentDB's permissive, lazily-resolved links.
	//
	// Notes:
	// - The link payload bytes are stored VERBATIM (the client's authored name, prefixed in a non-public partition);
	//   only the lookup target is normalized here. This keeps GetStreamMetadata/raw reads returning exactly what the
	//   client wrote, while the materialized link_target_position + DenormalizeForClient give correct resolution. The
	//   read-time fallback (ResolveLink) normalizes identically, so both paths agree.
	// - Only BACKWARD same-batch references resolve (a target earlier in this batch). A forward reference to a
	//   not-yet-emitted later event of the same batch is rejected as dangling — atomic forward self-links are not
	//   supported (another divergence from KurrentDB); reorder the events so the target precedes the link.
	private long ResolveUserLinkTargetPosition(PartitionWriter writer, DbCommand command, byte[] linkData,
		StreamName currentStream, Dictionary<long, long> currentStreamBatchPositions,
		bool acceptSoftDeletedCurrentStream) {
		var text = Encoding.UTF8.GetString(linkData);
		if (!TryParseLinkPayload(text, writer.Schema, out var targetRevision, out var targetName)) {
			throw RpcExceptions.MalformedLinkPayload(text);
		}

		// Same-batch backward reference: a link to an earlier event of the very stream being appended. Those rows are
		// not committed yet, so they are invisible to the DB lookup below; serve them from the batch's own positions.
		if (targetName.HashedName == currentStream.HashedName
		    && currentStreamBatchPositions.TryGetValue(targetRevision, out var inBatchPosition)) {
			return inBatchPosition;
		}

		// Resolve only against a LIVE, READABLE target: a link to a soft- or hard-deleted stream — or to an event
		// already trimmed away by $tb/$maxCount (the visibility-floor predicate, shared with read-time resolution) —
		// is rejected as dangling. A target deleted or truncated AFTER the link is written is fine — it was readable
		// at creation, so resolution succeeded and the link simply reads as unresolved once the target goes away
		// (governed by the read-time visibility flag, not by this append-time check).
		//
		// One carve-out: when this append is itself un-deleting the current stream (recreate), a link to one of its
		// own pre-delete events must resolve — the state flips to Active only after plan building, and the very same
		// commit restores those events. Links to OTHER soft-deleted streams stay rejected.
		var allowSoftDeletedTarget =
			acceptSoftDeletedCurrentStream && targetName.HashedName == currentStream.HashedName;

		command.Parameters.Clear();
		command.CommandText =
			$"""
			SELECT m.position
			FROM messages m INNER JOIN streams s ON m.stream_id_internal = s.id_internal
			WHERE s.id = @linkTargetId AND m.stream_version = @linkTargetVersion
			  AND s.state IN (@activeState, @allowedState)
			  AND m.stream_version >= {VisibilityFloorExprFor("s")}
			LIMIT 1;
			""";
		command.AddWithValue("@linkTargetId", targetName.HashedName);
		command.AddWithValue("@linkTargetVersion", targetRevision);
		command.AddWithValue("@activeState", Constants.Streams.StateActive);
		command.AddWithValue("@allowedState",
			allowSoftDeletedTarget ? Constants.Streams.StateSoftDeleted : Constants.Streams.StateActive);

		var result = command.ExecuteScalarLogged(_logger);
		command.Parameters.Clear();

		if (result is null or DBNull) {
			throw RpcExceptions.DanglingLink(text);
		}

		return Convert.ToInt64(result);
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
