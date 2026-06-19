using System.Buffers;
using System.Data.Common;
using System.Runtime.InteropServices;
using System.Text;
using Google.Protobuf;
using Grpc.Core;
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

			var eventSize = data.Length + metadata.Length + eventType.Length;
			if (eventSize > _maxEventSize) {
				throw RpcExceptions.MaxAppendEventSizeExceeded(proposedMessage.Id.ToString(), eventSize,
					_maxEventSize);
			}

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

	private AppendResp AppendToStreamInternal(StreamName streamName, long expectedVersion,
		List<(Uuid eventId, string eventType, string contentType, byte[] data, byte[] metadata)> events) {
		try {
			return AppendToStreamCore(streamName, expectedVersion, events);
		} catch (Exception ex) when (IsStreamEventIdConstraintViolation(ex)) {
			return RetryAppendStrippingIdempotentEvents(streamName, expectedVersion, events);
		}
	}

	private AppendResp RetryAppendStrippingIdempotentEvents(StreamName streamName, long expectedVersion,
		List<(Uuid eventId, string eventType, string contentType, byte[] data, byte[] metadata)> events) {
		var existing = GetExistingEventIds(streamName);

		var firstNew = 0;
		while (firstNew < events.Count && existing.Contains(events[firstNew].eventId.ToGuid())) {
			firstNew++;
		}

		var newEvents = events.GetRange(firstNew, events.Count - firstNew);

		if (newEvents.Any(e => existing.Contains(e.eventId.ToGuid()))) {
			using var command = _writeConnection.CreateCommand();
			return BuildWrongExpectedVersionResponse(expectedVersion, GetStreamVersion(command, streamName));
		}

		return AppendToStreamCore(streamName, -2 /* Any */, newEvents);
	}

	private HashSet<Guid> GetExistingEventIds(StreamName streamName) {
		using var command = _writeConnection.CreateCommand();
		command.CommandText =
			"""
			SELECT m.event_id
			FROM messages m JOIN streams s ON s.id_internal = m.stream_id_internal
			WHERE s.id = @id;
			""";
		command.AddWithValue("@id", streamName.HashedName);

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

		using var transaction = BeginWriteTransaction();
		using var command = _writeConnection.CreateCommand();
		command.Transaction = transaction;

		var (streamIdInternal, revision, position, deleted) = GetOrCreateStreamHeader(command, streamName);

		if (_logger.IsEnabled(LogLevel.Trace)) {
			_logger.LogTrace("Stream header: id={streamIdInternal}, revision={revision}, position={position}",
				streamIdInternal, revision, position);
		}

		if (deleted) {
			throw RpcExceptions.StreamDeleted(streamName.OriginalName);
		}

		var revisionBeforeAppend = revision;
		var softDeletedStream = !IsMetastream(streamName) && IsSoftDeleted(command, streamName);
		var softDeletedMeta = IsMetastream(streamName) && IsSoftDeleted(command, OriginalStreamOf(streamName));

		if (softDeletedStream && expectedVersion == -3) {
			throw RpcExceptions.StreamDeleted(streamName.OriginalName);
		}

		var streamExistsSatisfied = expectedVersion == -3
		                            && (revision >= 0 || GetStreamVersion(command, MetastreamOf(streamName)) >= 0);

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

		var writeCategoryLink = streamName.OriginalName.Contains('-');

		try {
			categoryByteString.Span.CopyTo(categoryMessageBytes);

			var (categoryStreamIdInternal, categoryVersionInternal, _, _) = writeCategoryLink
				? GetOrCreateStreamHeader(command, categoryStreamName)
				: (0L, -1L, 0L, false);

			var positionColumn = PositionColumn;
			var insertSql =
				$"""
				INSERT INTO messages(
					event_id,
					stream_id_internal,
				    {positionColumn},
				    stream_version,
				    created_utc,
				    content_type,
				    type,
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
				SET version = @streamVersion, {positionColumn} = @position
				WHERE streams.id_internal = @id;
				""";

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

					command.CommandText = insertSql;

					var streamIdInternalParam = command.AddWithValue("@id", streamIdInternal);
					var eventIdParam = command.AddWithValue("@eventId", eventId.ToGuid().ToByteArray());
					var positionParam = command.AddWithValue("@position", ++position);
					var streamVersionParam = command.AddWithValue("@streamVersion", ++revision);
					command.AddWithValue("@createdUtc", createdUtc.ToString("O"));
					var contentTypeParam = command.AddWithValue("@contentType", contentType);
					var typeParam = command.AddWithValue("@type", eventType);
					var dataParam = command.AddWithValue("@data", data);
					var metadataParam = command.AddWithValue("@metadata", metadata);

					if (_logger.IsEnabled(LogLevel.Trace)) {
						_logger.LogTrace("Appending to stream @{revision} and position {position}", revision, position);
					}

					command.ExecuteNonQueryLogged(_logger);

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

			if (softDeletedStream) {
				var existingMeta = GetLatestMetadataJson(command, streamName);
				position = WriteMetadataEvent(command, MetastreamOf(streamName),
					WithTruncateBefore(existingMeta, revisionBeforeAppend + 1), position);
			} else if (softDeletedMeta) {
				var originalStream = OriginalStreamOf(streamName);
				var recreateFrom = GetStreamVersion(command, originalStream) + 1;
				var existingMeta = GetLatestMetadataJson(command, originalStream);
				position = WriteMetadataEvent(command, streamName, WithTruncateBefore(existingMeta, recreateFrom),
					position);
			}

			transaction.Commit();
			CommitWritePosition(position);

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
		GetOrCreateStreamHeader(DbCommand command, StreamName streamName) {
		var position = _backend == StorageBackend.Postgres ? _nextPosition : 0L;
		if (_backend == StorageBackend.Postgres) {
			command.CommandText =
				"""
				SELECT id_internal, version, deleted
				FROM streams
				WHERE id = @id;
				""";
		} else {
			command.CommandText =
				$"""
				SELECT MAX({PositionColumn})
				FROM messages;

				SELECT id_internal, version, deleted
				FROM streams
				WHERE id = @id;
				""";
		}

		command.AddWithValue("@id", streamName.HashedName);

		using var reader = command.ExecuteReaderLogged(_logger);
		if (_backend == StorageBackend.Sqlite) {
			reader.Read();
			position = reader.IsDBNull(0) ? 0 : reader.GetInt64(0);
			reader.NextResult();
		}

		if (reader.Read()) {
			command.Parameters.Clear();
			if (_backend == StorageBackend.Postgres) {
				return (reader.GetInt64(0), reader.GetInt64(1), position, reader.GetInt64(2) != 0);
			}

			return (reader.GetInt64(0), reader.GetInt64(1), position, reader.GetInt64(2) != 0);
		}

		reader.Close();
		command.Parameters.Clear();

		var streamIdInternal = InsertStreamAndGetInternalId(command, streamName);
		command.Parameters.Clear();
		return (streamIdInternal, -1, position, false);
	}
}
