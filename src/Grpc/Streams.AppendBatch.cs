using System.Buffers;
using System.Data;
using System.Data.Common;
using System.Runtime.InteropServices;
using System.Text;
using Google.Protobuf;
using ReactiveDomain.StreamStore.Storage;
using ReactiveDomain.StreamStore.Streams;
using Uuid = KurrentDB.Client.Uuid;

// ReSharper disable once CheckNamespace
namespace ReactiveDomain.StreamStore.Grpc;

partial class Streams {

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
			var (emptyRevision, emptyDeleted, _, emptySoftDeleted) = GetStreamReadState(emptyCommand, streamName);
			var emptyPosition = CurrentGlobalPosition(writer, emptyCommand);
			var emptyState = emptyDeleted
				? Constants.Streams.StateHardDeleted
				: emptySoftDeleted
					? Constants.Streams.StateSoftDeleted
					: Constants.Streams.StateActive;

			// This path serves both genuine zero-event appends and the idempotent-retry re-entry after every
			// proposed event was stripped as a duplicate. Either way nothing is written, so nothing can un-delete
			// a soft-deleted stream — returning Success would tell the client its events are stored while the
			// stream still reads NotFound. Surface the true lifecycle state instead (hard OR soft deleted).
			if (emptyState != Constants.Streams.StateActive) {
				throw RpcExceptions.StreamDeleted(DenormalizeForClient(streamName.OriginalName, writer.Schema));
			}

			// A tombstoned stream's metastream is read-only; mirror the non-empty path's guard so an empty append
			// to $$<stream> cannot report the metadata write path open. Owner SOFT delete is deliberately allowed
			// here: an empty metastream append cannot un-delete, and failing a benign idempotent $metadata retry
			// after the owner's recreate already committed would be wrong.
			if (IsMetastream(streamName)
			    && GetState(emptyCommand, OriginalStreamOf(streamName)) == Constants.Streams.StateHardDeleted) {
				throw RpcExceptions.StreamDeleted(DenormalizeForClient(OriginalStreamOf(streamName).OriginalName, writer.Schema));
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
				throw RpcExceptions.StreamDeleted(DenormalizeForClient(streamName.OriginalName, writer.Schema));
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
				throw RpcExceptions.StreamDeleted(DenormalizeForClient(ownerStream.OriginalName, writer.Schema));
			}

			var softDeletedStream = !isMetastream && state == Constants.Streams.StateSoftDeleted;
			var softDeletedMeta = isMetastream && ownerState == Constants.Streams.StateSoftDeleted;

			if (softDeletedStream && expectedVersion == -4) {
				throw RpcExceptions.StreamDeleted(DenormalizeForClient(streamName.OriginalName, writer.Schema));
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
					throw RpcExceptions.StreamDeleted(DenormalizeForClient(streamName.OriginalName, writer.Schema));
				}

				softDeletedStream = !isMetastream && state == Constants.Streams.StateSoftDeleted;

				if (!VersionSatisfied(revision)) {
					RollbackStreamHeaderCacheScope(writer);
					if (state == Constants.Streams.StateActive
						&& FindStoredAppend(command, streamName, streamIdInternal, expectedVersion, events) is { } stored) {
						return BuildStoredAppendResponse(command, streamName, stored.Revision, stored.Position);
					}

					return BuildWrongExpectedVersionResponse(expectedVersion, revision);
				}
			}

			var plan = BuildAppendBatchPlan(writer, command, streamName, streamIdInternal, revision, position, events,
				undeletingCurrentStream: softDeletedStream);

			_engine.ExecuteAppendBatch(command, plan, _logger);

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
			writer.NotifyWriteSucceeded();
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

	// Recognises the retry of an append whose acknowledgement was lost: exactly these events, in this order, directly
	// after the revision the caller pinned. Anything less is a real conflict. Returns where the last of them is stored.
	private (long Revision, long Position)? FindStoredAppend(DbCommand command, StreamName streamName,
		long streamIdInternal, long expectedVersion,
		List<(Uuid eventId, string eventType, string contentType, byte[] data, byte[] metadata)> events) {
		// Below NoStream (-1) are Any and StreamExists, which pin no revision.
		if (expectedVersion < -1) {
			return null;
		}

		var position = FindEventsAfter(command, streamIdInternal, expectedVersion, events);
		var after = expectedVersion;
		if (position is null && expectedVersion == -1
							 && FindRecreate(command, streamName, streamIdInternal, events[0].eventId) is { } recreatedAfter) {
			after = recreatedAfter;
			position = FindEventsAfter(command, streamIdInternal, after, events);
		}

		return position is null ? null : (after + events.Count, position.Value);
	}

	// Answers a retry with where its own events ended, not the head of the stream or of the log: events written since are
	// news to this caller.
	private AppendResp BuildStoredAppendResponse(DbCommand command, StreamName streamName, long revision, long position) {
		// Writing metadata to a soft-deleted stream un-deletes it, and that append then ends at the marker rather than at
		// its own last event. A marker can only directly follow metadata that was written that way.
		if (IsMetastream(streamName) && FindUndeleteMarkerAt(command, streamName, revision + 1) is { } marker) {
			(revision, position) = (revision + 1, marker);
		}

		return new AppendResp {
			Success = new AppendResp.Types.Success {
				CurrentRevision = (ulong)revision,
				Position = new() { CommitPosition = (ulong)position, PreparePosition = (ulong)position }
			}
		};
	}

	// The position of the last of these events, if they are stored in this order directly after a revision.
	private long? FindEventsAfter(DbCommand command, long streamIdInternal, long after,
		List<(Uuid eventId, string eventType, string contentType, byte[] data, byte[] metadata)> events) {
		command.Parameters.Clear();
		command.CommandText =
			"""
			SELECT event_id, position
			FROM messages
			WHERE stream_id_internal = @id AND stream_version > @after AND stream_version <= @last
			ORDER BY stream_version;
			""";
		command.AddWithValue("@id", streamIdInternal);
		command.AddWithValue("@after", after);
		command.AddWithValue("@last", after + events.Count);

		var found = 0;
		var position = 0L;
		using (var reader = command.ExecuteReaderLogged(_logger)) {
			while (reader.Read()) {
				if (new Guid((byte[])reader.GetValue(0)) != events[found].eventId.ToGuid()) {
					return null;
				}

				position = reader.GetInt64(1);
				found++;
			}
		}

		command.Parameters.Clear();
		return found == events.Count ? position : null;
	}

	// A soft-deleted stream accepts NoStream and keeps its old events, so what recreated it is stored after them. Returns
	// the revision before this event if the stream was soft-deleted between the two.
	private long? FindRecreate(DbCommand command, StreamName streamName, long streamIdInternal, Uuid eventId) {
		command.Parameters.Clear();
		command.CommandText =
			"""
			SELECT p.stream_version
			FROM messages e INNER JOIN messages p
				ON p.stream_id_internal = e.stream_id_internal AND p.stream_version = e.stream_version - 1
			WHERE e.stream_id_internal = @id AND e.event_id = @eventId AND @softDeleted = (
				SELECT m.type
				FROM messages m INNER JOIN streams s ON m.stream_id_internal = s.id_internal
				WHERE s.id = @metastream AND m.type IN (@softDeleted, @undeleted)
				  AND m.position > p.position AND m.position < e.position
				ORDER BY m.stream_version DESC
				LIMIT 1);
			""";
		command.AddWithValue("@id", streamIdInternal);
		command.AddWithValue("@eventId", eventId.ToGuid().ToByteArray());
		command.AddWithValue("@metastream", MetastreamOf(streamName).HashedName);
		command.AddWithValue("@softDeleted", Constants.EventTypes.StreamSoftDeleted);
		command.AddWithValue("@undeleted", Constants.EventTypes.StreamUndeleted);
		return ReadNullableLong(command);
	}

	private long? FindUndeleteMarkerAt(DbCommand command, StreamName metastream, long revision) {
		command.Parameters.Clear();
		command.CommandText =
			"""
			SELECT m.position
			FROM messages m INNER JOIN streams s ON m.stream_id_internal = s.id_internal
			WHERE s.id = @id AND m.stream_version = @revision AND m.type = @type;
			""";
		command.AddWithValue("@id", metastream.HashedName);
		command.AddWithValue("@revision", revision);
		command.AddWithValue("@type", Constants.EventTypes.StreamUndeleted);
		return ReadNullableLong(command);
	}

	private long? ReadNullableLong(DbCommand command) {
		var result = command.ExecuteScalarLogged(_logger);
		command.Parameters.Clear();
		return result is null or DBNull ? null : Convert.ToInt64(result);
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
}
