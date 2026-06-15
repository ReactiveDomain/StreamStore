// Copyright (c) Event Store Ltd and/or licensed to Event Store Ltd under one or more agreements.
// Event Store Ltd licenses this file to you under the Event Store License v2 (see LICENSE.md).

using System.Buffers;
using System.Data;
using System.Runtime.InteropServices;
using Google.Protobuf;
using Microsoft.Data.Sqlite;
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
					_maxAppendSize);
			}

			size += eventSize;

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
		using var streamScope = _logger.BeginScope(new {
			streamName, expectedVersion
		});

		using var transaction = _writeConnection.BeginTransaction(IsolationLevel.Serializable);
		using var command = new SqliteCommand { Connection = _writeConnection, Transaction = transaction };

		var (streamIdInternal, revision, position) = GetOrCreateStreamHeader(command, streamName);

		if (_logger.IsEnabled(LogLevel.Trace)) {
			_logger.LogTrace("Stream header: id={streamIdInternal}, revision={revision}, position={position}",
				streamIdInternal, revision, position);
		}

		if (expectedVersion != -2 && expectedVersion != revision) {
			var response = new AppendResp { WrongExpectedVersion = new() };

			if (_logger.IsEnabled(LogLevel.Trace)) {
				_logger.LogTrace("Append failed due to wrong expected version {expectedVersion}: {revision}",
					expectedVersion, revision);
			}

			switch (expectedVersion) {
				case -3:
					response.WrongExpectedVersion.ExpectedStreamExists = new Empty();
					response.WrongExpectedVersion.StreamExists2060 = new Empty();
					break;
				case -1:
					response.WrongExpectedVersion.ExpectedNoStream = new Empty();
					response.WrongExpectedVersion.ExpectedRevision2060 = ulong.MaxValue;
					break;
				case >= 0:
					response.WrongExpectedVersion.ExpectedRevision = unchecked((ulong)-1);
					response.WrongExpectedVersion.ExpectedRevision2060 = unchecked((ulong)-1);
					break;
				default:
					throw new ArgumentOutOfRangeException();
			}

			return response;
		}

		var categoryByteString = ByteString.CopyFromUtf8($"$ce-{streamName.Category}");
		var categoryStreamName = StreamName.Create(categoryByteString);
		var categoryMessageBytes = ArrayPool<byte>.Shared.Rent(categoryByteString.Span.Length + 16);

		try {
			categoryByteString.Span.CopyTo(categoryMessageBytes);

			var (categoryStreamIdInternal, categoryVersionInternal, _) =
				GetOrCreateStreamHeader(command, categoryStreamName);


			foreach (var (eventId, eventType, contentType, data, metadata) in events) {
				using var scope = _logger.BeginScope(new {
					eventId, eventType
				});

				var refEventId = eventId;

				Span<long> msbLsb = MemoryMarshal.Cast<Uuid, long>(MemoryMarshal.CreateSpan(ref refEventId, 1));

				command.CommandText =
					// language=SQLite
					"""
					SELECT COUNT(*)
					FROM messages m LEFT JOIN streams s ON s.id_internal = m.stream_id_internal
					WHERE m.event_id = @eventId AND s.id_internal = @id;
					""";
				command.Parameters.AddWithValue("@id", streamIdInternal);
				command.Parameters.AddWithValue("@eventId", eventId.ToGuid().ToByteArray());

				var hasMessage = command.ExecuteScalarLogged(_logger) is > 0L;

				command.Parameters.Clear();

				if (hasMessage) {
					if (_logger.IsEnabled(LogLevel.Trace)) {
						_logger.LogTrace("Event already exists in stream, skipping");
					}

					continue;
				}

				var eventTypeByteStream = ByteString.CopyFromUtf8($"$et-{eventType}");
				var eventTypeStreamName = StreamName.Create(eventTypeByteStream);
				var eventTypeMessageBytes = ArrayPool<byte>.Shared.Rent(eventTypeByteStream.Span.Length + 16);

				try {
					eventTypeByteStream.Span.CopyTo(eventTypeMessageBytes);

					BitConverter.TryWriteBytes(eventTypeMessageBytes, msbLsb[0]);
					BitConverter.TryWriteBytes(eventTypeMessageBytes, msbLsb[1]);

					var eventTypeEventId = _eventTypeDeterministicGuidGenerator.Create(eventTypeMessageBytes);

					BitConverter.TryWriteBytes(categoryMessageBytes, msbLsb[0]);
					BitConverter.TryWriteBytes(categoryMessageBytes, msbLsb[1]);
					
					var categoryEventId = _categoryDeterministicGuidGenerator.Create(categoryMessageBytes);

					var (eventTypeStreamIdInternal, eventTypeVersionInternal, _) =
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
					command.Parameters.AddWithValue("@contentType", contentType);
					var typeParam = command.Parameters.AddWithValue("@type", eventType);
					command.Parameters.AddWithValue("@data", data);
					command.Parameters.AddWithValue("@metadata", metadata);

					if (_logger.IsEnabled(LogLevel.Trace)) {
						_logger.LogTrace("Appending to stream @{revision} and position {position}", revision, position);
					}

					command.ExecuteNonQueryLogged(_logger);

					// The $et-/$ce- index rows are link events. ESDB records links with the reserved
					// "$>" type, not the source event type, so user event-type filters over $all never
					// match them. Match that here.
					typeParam.Value = Constants.EventTypes.LinkTo;

					streamIdInternalParam.Value = eventTypeStreamIdInternal;
					eventIdParam.Value = eventTypeEventId.ToByteArray();
					positionParam.Value = ++position;
					streamVersionParam.Value = eventTypeVersionInternal + 1;

					command.ExecuteNonQueryLogged(_logger);

					streamIdInternalParam.Value = categoryStreamIdInternal;
					eventIdParam.Value = categoryEventId.ToByteArray();
					positionParam.Value = ++position;
					streamVersionParam.Value = ++categoryVersionInternal;

					command.ExecuteNonQueryLogged(_logger);

					command.Parameters.Clear();
				} finally {
					ArrayPool<byte>.Shared.Return(eventTypeMessageBytes);
				}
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

	private (long id, long version, long position)
		GetOrCreateStreamHeader(SqliteCommand command, StreamName streamName) {
		command.CommandText =
			// language=SQLite
			"""
			SELECT MAX([position])
			FROM messages;

			SELECT id_internal, version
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
			return (reader.GetInt64(0), reader.GetInt64(1), position);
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
		return (streamIdInternal, -1, position);
	}
}
