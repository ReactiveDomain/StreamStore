// Copyright (c) Event Store Ltd and/or licensed to Event Store Ltd under one or more agreements.
// Event Store Ltd licenses this file to you under the Event Store License v2 (see LICENSE.md).

using System.Buffers;
using System.Data;
using System.Runtime.InteropServices;
using System.Text;
using Google.Protobuf;
using Grpc.Core;
using Microsoft.Data.Sqlite;
using PowerModels.Persistence.Streams;
using Uuid = KurrentDB.Client.Uuid;

// ReSharper disable once CheckNamespace
namespace PowerModels.Persistence.Grpc;

partial class Streams {
	public override async Task<AppendResp> Append(
		IAsyncStreamReader<AppendReq> requestStream,
		ServerCallContext context) {
		if (!await requestStream.MoveNext())
			throw new InvalidOperationException();

		if (requestStream.Current.ContentCase != AppendReq.ContentOneofCase.Options)
			throw new InvalidOperationException();

		var options = requestStream.Current.Options;

		var expectedVersion = options.ExpectedStreamRevisionCase switch {
			AppendReq.Types.Options.ExpectedStreamRevisionOneofCase.Revision => Convert.ToInt64(options.Revision),
			AppendReq.Types.Options.ExpectedStreamRevisionOneofCase.Any => -2,
			AppendReq.Types.Options.ExpectedStreamRevisionOneofCase.StreamExists => -3,
			AppendReq.Types.Options.ExpectedStreamRevisionOneofCase.NoStream => -1,
			_ => throw RpcExceptions.InvalidArgument(options.ExpectedStreamRevisionCase)
		};

		var correlationId = Guid.NewGuid(); // TODO: JPB use request id?

		var events = new List<(
			Uuid eventId,
			string eventType,
			string contentType,
			byte[] data,
			byte[] jsonMetadata)>();

		var size = 0;
		while (await requestStream.MoveNext()) {
			if (requestStream.Current.ContentCase != AppendReq.ContentOneofCase.ProposedMessage)
				throw new InvalidOperationException();

			var proposedMessage = requestStream.Current.ProposedMessage;
			var data = proposedMessage.Data.ToByteArray();
			var metadata = proposedMessage.CustomMetadata.ToByteArray();

			if (!proposedMessage.Metadata.TryGetValue(Constants.Metadata.Type, out var eventType)) {
				throw RpcExceptions.RequiredMetadataPropertyMissing(Constants.Metadata.Type);
			}

			if (!proposedMessage.Metadata.TryGetValue(Constants.Metadata.ContentType, out var contentType)) {
				throw RpcExceptions.RequiredMetadataPropertyMissing(Constants.Metadata.ContentType);
			}

			var eventSize = //Event.SizeOnDisk(eventType, data, metadata);
				data.Length + metadata.Length + eventType.Length;
			if (eventSize > _maxEventSize) {
				throw RpcExceptions.MaxAppendEventSizeExceeded(proposedMessage.Id.ToString(), eventSize,
					_maxEventSize);
			}

			// The per-write limit counts event data only, matching how the client measures an append
			// (KurrentDBTemporaryFixture.CreateTestEventsUpToMaxSize sums EventData.Data.Length). Counting
			// metadata/type here would diverge from the client's view and reject appends it considers legal.
			size += data.Length;

			if (size > _maxAppendSize) {
				throw RpcExceptions.MaxAppendSizeExceeded(_maxAppendSize);
			}

			events.Add((
				Uuid.FromInt64(proposedMessage.Id.Structured.MostSignificantBits,
					proposedMessage.Id.Structured.LeastSignificantBits),
				eventType,
				contentType,
				data,
				metadata));
		}

		var tcs = new TaskCompletionSource<AppendResp>();
		await _writes.Writer.WriteAsync(new WriteMessage.Append(StreamName.Create(options.StreamIdentifier.StreamName),
			expectedVersion, events, tcs));
		return await tcs.Task;
	}

	// Append idempotency model (StreamStore, diverges from ESDB):
	//
	// The hot path performs no per-event existence probe. Events are inserted directly and
	// duplicate detection is delegated to the UNIQUE (stream_id_internal, event_id) constraint
	// in the messages table. This keeps every write a single batched transaction with no extra
	// round-trips per event.
	//
	// When a batch collides with the constraint (SQLite error 19) we treat it as an idempotent
	// retry: the transaction rolls back, we strip the events that already exist in the stream,
	// and we append only the genuinely new suffix. Unlike ESDB, idempotency here is keyed purely
	// on the event id, NOT on expected version. Consequences:
	//   - Re-writing an event id that already exists is always a no-op, even at the explicit tail
	//     revision (ESDB would store a second copy).
	//   - The same event id can never appear twice in one stream.
	// This was a deliberate trade-off: per-event idempotency scanning on every write was too
	// expensive, and the ESDB expected-version idempotency rules are an awkward model to reason
	// about. Write speed wins.
	//
	// Data-storage concerns of this design:
	//   - The UNIQUE (stream_id_internal, event_id) index must exist and stay in sync; it is the
	//     sole guarantor of dedupe. Dropping/altering it silently re-enables duplicate event ids.
	//   - The cold path (GetExistingEventIds) loads ALL event ids for the stream into memory. For
	//     very long streams a colliding retry can be expensive and allocate proportionally to
	//     stream length. Acceptable because it only runs on an actual conflict, but it is unbounded.
	//   - Recovery runs in a second transaction after the first rolled back, so an append that hits
	//     the cold path is not atomic with the conflict detection; a concurrent writer could change
	//     the tail in between. The retry's own UNIQUE constraint still prevents duplicates, but the
	//     resolved suffix is computed against a snapshot that may already be stale.
	//   - event_id is stored as a 16-byte blob; GetExistingEventIds compares via Guid, so the blob
	//     byte order must match Guid round-tripping (see ToGuid()/Guid(byte[])).
	private AppendResp AppendToStreamInternal(StreamName streamName, long expectedVersion,
		List<(Uuid eventId, string eventType, string contentType, byte[] data, byte[] metadata)> events) {
		try {
			return AppendToStreamCore(streamName, expectedVersion, events);
		} catch (SqliteException ex) when (ex.SqliteErrorCode == 19) {
			// UNIQUE (stream_id_internal, event_id) violation: at least one event in the batch is
			// already persisted in this stream. The failed transaction has rolled back. Re-run the
			// append with the already-present events stripped (see model note above).
			return RetryAppendStrippingIdempotentEvents(streamName, expectedVersion, events);
		}
	}

	private AppendResp RetryAppendStrippingIdempotentEvents(StreamName streamName, long expectedVersion,
		List<(Uuid eventId, string eventType, string contentType, byte[] data, byte[] metadata)> events) {
		var existing = GetExistingEventIds(streamName);

		// Strip the leading run of events that already exist (the idempotent overlap with the
		// stream tail). The first event whose id is not present begins the new suffix.
		var firstNew = 0;
		while (firstNew < events.Count && existing.Contains(events[firstNew].eventId.ToGuid())) {
			firstNew++;
		}

		var newEvents = events.GetRange(firstNew, events.Count - firstNew);

		// Any event in the new suffix that also already exists means the batch is not a clean
		// tail-overlap (interleaved/out-of-order duplicate) — a genuine conflict.
		if (newEvents.Any(e => existing.Contains(e.eventId.ToGuid()))) {
			using var command = new SqliteCommand { Connection = _writeConnection };
			return BuildWrongExpectedVersionResponse(expectedVersion, GetStreamVersion(command, streamName));
		}

		// Append the new suffix at the current tail (overlap already validated). An empty suffix
		// is a full idempotent no-op; the core returns the current revision/position.
		return AppendToStreamCore(streamName, -2 /* Any */, newEvents);
	}

	private HashSet<Guid> GetExistingEventIds(StreamName streamName) {
		using var command = new SqliteCommand {
			Connection = _writeConnection,
			CommandText =
				// language=SQLite
				"""
				SELECT m.event_id
				FROM messages m JOIN streams s ON s.id_internal = m.stream_id_internal
				WHERE s.id = @id;
				"""
		};
		command.Parameters.AddWithValue("@id", streamName.HashedName);

		var result = new HashSet<Guid>();
		using var reader = command.ExecuteReaderLogged(_logger);
		while (reader.Read()) {
			result.Add(new Guid((byte[])reader.GetValue(0)));
		}

		return result;
	}

	private AppendResp AppendToStreamCore(StreamName streamName, long expectedVersion,
		List<(Uuid eventId, string eventType, string contentType, byte[] data, byte[] metadata)> events) {
		using var streamScope = _logger.BeginScope(new {
			streamName, expectedVersion
		});

		using var transaction = _writeConnection.BeginTransaction(IsolationLevel.Serializable);
		using var command = new SqliteCommand { Connection = _writeConnection, Transaction = transaction };

		var (streamIdInternal, revision, position, deleted) = GetOrCreateStreamHeader(command, streamName);

		if (_logger.IsEnabled(LogLevel.Trace)) {
			_logger.LogTrace("Stream header: id={streamIdInternal}, revision={revision}, position={position}",
				streamIdInternal, revision, position);
		}

		// A hard-deleted (tombstoned) stream rejects all further writes regardless of expected version.
		if (deleted) {
			throw RpcExceptions.StreamDeleted(streamName.OriginalName);
		}

		// Soft-delete recreation flags, captured before any write changes the metadata:
		//   softDeletedStream  : appending to a soft-deleted regular stream re-creates it.
		//   softDeletedMeta    : appending metadata to the metastream of a soft-deleted stream
		//                        also re-creates that stream (SoftUndeleteMetastream).
		var revisionBeforeAppend = revision;
		var softDeletedStream = !IsMetastream(streamName) && IsSoftDeleted(command, streamName);
		var softDeletedMeta = IsMetastream(streamName) && IsSoftDeleted(command, OriginalStreamOf(streamName));

		// StreamExists asserts the stream currently holds events; a soft-deleted stream holds none,
		// so this is rejected as a deletion rather than recreated.
		if (softDeletedStream && expectedVersion == -3) {
			throw RpcExceptions.StreamDeleted(streamName.OriginalName);
		}

		// StreamExists (-3) is satisfied when the stream currently holds events, or when only its
		// metastream exists (metadata was set without writing events).
		var streamExistsSatisfied = expectedVersion == -3
			&& (revision >= 0 || GetStreamVersion(command, MetastreamOf(streamName)) >= 0);

		// NoStream is accepted against a soft-deleted stream (the stream reads as not-found), but the
		// appended events still continue the existing revision sequence.
		var versionOk = expectedVersion == -2 || expectedVersion == revision
			|| (softDeletedStream && expectedVersion == -1)
			|| streamExistsSatisfied;

		if (!versionOk) {
			if (_logger.IsEnabled(LogLevel.Trace)) {
				_logger.LogTrace("Append failed due to wrong expected version {expectedVersion}: {revision}",
					expectedVersion, revision);
			}

			return BuildWrongExpectedVersionResponse(expectedVersion, revision);
		}

		var categoryByteString = ByteString.CopyFromUtf8($"$ce-{streamName.Category}");
		var categoryStreamName = StreamName.Create(categoryByteString);
		var categoryMessageBytes = ArrayPool<byte>.Shared.Rent(categoryByteString.Span.Length + 16);

		// $by_category only links streams whose name contains the category separator ('-'); a
		// separator-less stream has no category, so (matching ESDB) no $ce- link is written for it.
		var writeCategoryLink = streamName.OriginalName.Contains('-');

		try {
			categoryByteString.Span.CopyTo(categoryMessageBytes);

			var (categoryStreamIdInternal, categoryVersionInternal, _, _) = writeCategoryLink
				? GetOrCreateStreamHeader(command, categoryStreamName)
				: (0L, -1L, 0L, false);


			foreach (var (eventId, eventType, contentType, data, metadata) in events) {
				using var scope = _logger.BeginScope(new {
					eventId, eventType
				});

				var refEventId = eventId;

				Span<long> msbLsb = MemoryMarshal.Cast<Uuid, long>(MemoryMarshal.CreateSpan(ref refEventId, 1));

				var eventTypeByteStream = ByteString.CopyFromUtf8($"$et-{eventType}");
				var eventTypeStreamName = StreamName.Create(eventTypeByteStream);
				var eventTypeMessageBytes = ArrayPool<byte>.Shared.Rent(eventTypeByteStream.Span.Length + 16);

				try {
					// The deterministic link id is hashed over "{name}{16-byte source event id}". The 16
					// source-id bytes go AFTER the name (the buffer was rented as name.Length + 16), and the
					// hash is taken over exactly that slice — ArrayPool.Rent can return a longer array, so the
					// trailing bytes beyond our 16 must never reach the hash or the id stops being deterministic.
					var eventTypeNameLength = eventTypeByteStream.Span.Length;
					eventTypeByteStream.Span.CopyTo(eventTypeMessageBytes);

					BitConverter.TryWriteBytes(eventTypeMessageBytes.AsSpan(eventTypeNameLength), msbLsb[0]);
					BitConverter.TryWriteBytes(eventTypeMessageBytes.AsSpan(eventTypeNameLength + sizeof(long)),
						msbLsb[1]);

					var eventTypeEventId = _eventTypeDeterministicGuidGenerator.Create(
						eventTypeMessageBytes.AsSpan(0, eventTypeNameLength + 16));

					var categoryNameLength = categoryByteString.Span.Length;
					BitConverter.TryWriteBytes(categoryMessageBytes.AsSpan(categoryNameLength), msbLsb[0]);
					BitConverter.TryWriteBytes(categoryMessageBytes.AsSpan(categoryNameLength + sizeof(long)),
						msbLsb[1]);

					var categoryEventId = writeCategoryLink
						? _categoryDeterministicGuidGenerator.Create(
							categoryMessageBytes.AsSpan(0, categoryNameLength + 16))
						: default;

					var (eventTypeStreamIdInternal, eventTypeVersionInternal, _, _) =
						GetOrCreateStreamHeader(command, eventTypeStreamName);

					var createdUtc = _systemClock.UtcNow;

					command.CommandText =
						// language=SQLite
						"""
						INSERT INTO messages(
							event_id,
							stream_id_internal,
						    [position],
						    stream_version,
						    created_utc,
						    [content_type],
						    [type],
						    data,
						    metadata
						)
						VALUES(
						    @eventId,
						    @id,
						    @position,
						    @streamVersion,
						    @createdUtc,
						    @contentType,
						    @type,
						    @data,
						    @metadata
						);
						UPDATE streams
						SET version = @streamVersion, [position] = @position
						WHERE streams.id_internal = @id;
						""";

					var streamIdInternalParam = command.Parameters.AddWithValue("@id", streamIdInternal);
					var eventIdParam = command.Parameters.AddWithValue("@eventId", eventId.ToGuid().ToByteArray());
					var positionParam = command.Parameters.AddWithValue("@position", ++position);
					var streamVersionParam = command.Parameters.AddWithValue("@streamVersion", ++revision);
					command.Parameters.AddWithValue("@createdUtc", createdUtc);
					var contentTypeParam = command.Parameters.AddWithValue("@contentType", contentType);
					var typeParam = command.Parameters.AddWithValue("@type", eventType);
					var dataParam = command.Parameters.AddWithValue("@data", data);
					var metadataParam = command.Parameters.AddWithValue("@metadata", metadata);

					if (_logger.IsEnabled(LogLevel.Trace)) {
						_logger.LogTrace("Appending to stream @{revision} and position {position}", revision, position);
					}

					command.ExecuteNonQueryLogged(_logger);

					// The $et-/$ce- index rows are real link events. ESDB records links with the reserved
					// "$>" type (not the source event type, so user event-type filters over $all never match
					// them) and a body of "{sourceRevision}@{sourceStream}" so resolveLinkTos can fetch the
					// original event. The link itself carries no custom metadata and is octet-stream.
					typeParam.Value = Constants.EventTypes.LinkTo;
					dataParam.Value = Encoding.UTF8.GetBytes($"{revision}@{streamName.OriginalName}");
					metadataParam.Value = Array.Empty<byte>();
					contentTypeParam.Value = Constants.Metadata.ContentTypes.ApplicationOctetStream;

					streamIdInternalParam.Value = eventTypeStreamIdInternal;
					eventIdParam.Value = eventTypeEventId.ToByteArray();
					positionParam.Value = ++position;
					streamVersionParam.Value = eventTypeVersionInternal + 1;

					command.ExecuteNonQueryLogged(_logger);

					if (writeCategoryLink) {
						streamIdInternalParam.Value = categoryStreamIdInternal;
						eventIdParam.Value = categoryEventId.ToByteArray();
						positionParam.Value = ++position;
						streamVersionParam.Value = ++categoryVersionInternal;

						command.ExecuteNonQueryLogged(_logger);
					}

					command.Parameters.Clear();
				} finally {
					ArrayPool<byte>.Shared.Return(eventTypeMessageBytes);
				}
			}

			// Soft-undelete: writing to a soft-deleted stream (or its metastream) re-creates it by
			// rewriting $tb to the recreation point so the old events stay hidden but new ones show.
			if (softDeletedStream) {
				var existingMeta = GetLatestMetadataJson(command, streamName);
				WriteMetadataEvent(command, MetastreamOf(streamName),
					WithTruncateBefore(existingMeta, revisionBeforeAppend + 1));
			} else if (softDeletedMeta) {
				var originalStream = OriginalStreamOf(streamName);
				var recreateFrom = GetStreamVersion(command, originalStream) + 1;
				// The just-written client metadata is the latest event on this metastream.
				var existingMeta = GetLatestMetadataJson(command, originalStream);
				WriteMetadataEvent(command, streamName, WithTruncateBefore(existingMeta, recreateFrom));
			}

			transaction.Commit();

			return new() {
				Success = new() {
					CurrentRevision = (ulong)revision,
					Position = new() { CommitPosition = (ulong)position, PreparePosition = (ulong)position }
				}
			};
		} finally {
			ArrayPool<byte>.Shared.Return(categoryMessageBytes);
		}
	}

	private AppendResp BuildWrongExpectedVersionResponse(long expectedVersion, long currentRevision) {
		var response = new AppendResp { WrongExpectedVersion = new() };

		// Report the stream's actual current state so the client can surface ActualStreamState.
		if (currentRevision >= 0) {
			response.WrongExpectedVersion.CurrentRevision = (ulong)currentRevision;
			response.WrongExpectedVersion.CurrentRevision2060 = (ulong)currentRevision;
		} else {
			response.WrongExpectedVersion.CurrentNoStream = new Empty();
			response.WrongExpectedVersion.NoStream2060 = new Empty();
		}

		switch (expectedVersion) {
			case -3:
				response.WrongExpectedVersion.ExpectedStreamExists = new Empty();
				response.WrongExpectedVersion.StreamExists2060 = new Empty();
				break;
			case -2:
				response.WrongExpectedVersion.ExpectedAny = new Empty();
				response.WrongExpectedVersion.Any2060 = new Empty();
				break;
			case -1:
				response.WrongExpectedVersion.ExpectedNoStream = new Empty();
				response.WrongExpectedVersion.ExpectedRevision2060 = ulong.MaxValue;
				break;
			case >= 0:
				response.WrongExpectedVersion.ExpectedRevision = (ulong)expectedVersion;
				response.WrongExpectedVersion.ExpectedRevision2060 = (ulong)expectedVersion;
				break;
			default:
				throw new ArgumentOutOfRangeException(nameof(expectedVersion));
		}

		return response;
	}

	private (long id, long version, long position, bool deleted)
		GetOrCreateStreamHeader(SqliteCommand command, StreamName streamName) {
		command.CommandText =
			// language=SQLite
			"""
			SELECT MAX([position])
			FROM messages;

			SELECT id_internal, version, deleted
			FROM streams
			WHERE id = @id;
			""";

		command.Parameters.AddWithValue("@id", streamName.HashedName);

		using var reader = command.ExecuteReaderLogged(_logger);
		reader.Read();
		var position = reader.IsDBNull(0)
			? 0
			: reader.GetInt64(0);
		reader.NextResult();

		if (reader.Read()) {
			command.Parameters.Clear();
			return (reader.GetInt64(0), reader.GetInt64(1), position, reader.GetInt64(2) != 0);
		}

		reader.Close();

		command.CommandText =
			// language=SQLite
			"""
			INSERT INTO streams (
				id,
			    id_original
			)
			VALUES (
			    @id,
			    @streamId
			);
			SELECT LAST_INSERT_ROWID();
			""";

		command.Parameters.AddWithValue("@streamId", streamName.OriginalName);

		int streamIdInternal = command.ExecuteScalarLogged(_logger) switch {
			long l => (int)l,
			_ => throw new InvalidOperationException()
		};

		command.Parameters.Clear();
		return (streamIdInternal, -1, position, false);
	}
}
