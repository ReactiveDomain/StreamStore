using System.Data.Common;
using System.Text;
using Grpc.Core;
using ReactiveDomain.StreamStore.Storage;
using ReactiveDomain.StreamStore.Streams;
using Uuid = KurrentDB.Client.Uuid;

// ReSharper disable once CheckNamespace
namespace ReactiveDomain.StreamStore.Grpc;

partial class Streams {
	public override Task<AppendResp> Append(IAsyncStreamReader<AppendReq> requestStream, ServerCallContext context) =>
		RequestDrain.RejectAfterRequest(requestStream, context, () => AppendRequest(requestStream, context));

	private async Task<AppendResp> AppendRequest(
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
			AppendReq.Types.Options.ExpectedStreamRevisionOneofCase.StreamExists => -4,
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
		// A limit violation is deferred rather than thrown mid-stream: on a client-streaming call, throwing
		// while the client is still writing half-closes the call and races the trailing status, so the client
		// sometimes observes Cancelled instead of the InvalidArgument error. We keep reading (draining) the rest
		// of the request stream and throw once it completes, so the client reliably receives the real status.
		RpcException? requestError = null;
		while (await requestStream.MoveNext()) {
			if (requestStream.Current.ContentCase != AppendReq.ContentOneofCase.ProposedMessage)
				throw new InvalidOperationException();

			if (requestError is not null) {
				continue; // already rejected — drain remaining messages without processing them
			}

			var proposedMessage = requestStream.Current.ProposedMessage;
			var data = proposedMessage.Data.ToByteArray();
			var metadata = proposedMessage.CustomMetadata.ToByteArray();

			if (!proposedMessage.Metadata.TryGetValue(Constants.Metadata.Type, out var eventType)) {
				throw RpcExceptions.RequiredMetadataPropertyMissing(Constants.Metadata.Type);
			}

			if (!proposedMessage.Metadata.TryGetValue(Constants.Metadata.ContentType, out var contentType)) {
				throw RpcExceptions.RequiredMetadataPropertyMissing(Constants.Metadata.ContentType);
			}

			// type and content-type are bounded by the messages table in every engine. Enforce the bound HERE so
			// the column is a backstop rather than the gate: the client gets an InvalidArgument naming the
			// offending property instead of a storage-layer fault raised at commit, and no engine gets the
			// chance to coerce an over-long value into range on the way in.
			if (eventType.Length > Constants.Limits.MaxTypeLength) {
				requestError = RpcExceptions.MetadataPropertyTooLong(Constants.Metadata.Type, eventType.Length,
					Constants.Limits.MaxTypeLength);
				continue;
			}

			if (contentType.Length > Constants.Limits.MaxContentTypeLength) {
				requestError = RpcExceptions.MetadataPropertyTooLong(Constants.Metadata.ContentType,
					contentType.Length, Constants.Limits.MaxContentTypeLength);
				continue;
			}

			var eventSize = data.Length + metadata.Length + eventType.Length;
			if (eventSize > _maxEventSize) {
				requestError = RpcExceptions.MaxAppendEventSizeExceeded(proposedMessage.Id.ToString(), eventSize,
					_maxEventSize);
				continue;
			}

			size += data.Length;

			if (size > _maxAppendSize) {
				requestError = RpcExceptions.MaxAppendSizeExceeded(_maxAppendSize);
				continue;
			}

			events.Add((
				Uuid.FromInt64(proposedMessage.Id.Structured.MostSignificantBits,
					proposedMessage.Id.Structured.LeastSignificantBits),
				eventType,
				contentType,
				data,
				metadata));
		}

		if (requestError is not null) {
			throw requestError;
		}

		var partition = ResolvePartition(context);
		var writer = EnsurePartition(partition);
		var streamName = NormalizeRequestStream(options.StreamIdentifier, partition);

		var tcs = new TaskCompletionSource<AppendResp>(TaskCreationOptions.RunContinuationsAsynchronously);
		await writer.Enqueue(new WriteMessage.Append(streamName, expectedVersion, events, tcs));
		return await tcs.Task;
	}

	private AppendResp AppendToStreamInternal(PartitionWriter writer, StreamName streamName, long expectedVersion,
		List<(Uuid eventId, string eventType, string contentType, byte[] data, byte[] metadata)> events) {
		try {
			return AppendToStreamCore(writer, streamName, expectedVersion, events);
		} catch (Exception ex) when (IsStreamEventIdConstraintViolation(ex)) {
			return RetryAppendStrippingIdempotentEvents(writer, streamName, expectedVersion, events);
		}
	}

	private AppendResp RetryAppendStrippingIdempotentEvents(PartitionWriter writer, StreamName streamName,
		long expectedVersion,
		List<(Uuid eventId, string eventType, string contentType, byte[] data, byte[] metadata)> events) {
		var existing = GetExistingEventIds(writer, streamName, events);

		var firstNew = 0;
		while (firstNew < events.Count && existing.Contains(events[firstNew].eventId.ToGuid())) {
			firstNew++;
		}

		var newEvents = events.GetRange(firstNew, events.Count - firstNew);

		if (newEvents.Any(e => existing.Contains(e.eventId.ToGuid()))) {
			using var command = writer.Connection.CreateCommand();
			return BuildWrongExpectedVersionResponse(expectedVersion, GetStreamVersion(command, streamName));
		}

		var response = AppendToStreamCore(writer, streamName,
			ShiftExpectedVersionPastDuplicates(expectedVersion, firstNew), newEvents);

		// The retry ran against a SHIFTED expected version, which is an internal detail of stripping duplicates.
		// A conflict has to be reported against the version the caller actually pinned, or the client is told it
		// expected something it never asked for.
		if (response.ResultCase == AppendResp.ResultOneofCase.WrongExpectedVersion) {
			using var conflictCommand = writer.Connection.CreateCommand();
			return BuildWrongExpectedVersionResponse(expectedVersion,
				GetStreamVersion(conflictCommand, streamName));
		}

		return response;
	}

	// The retry re-appends only the events that are NOT already stored, so the caller's expected version has to be
	// advanced by exactly the number of leading duplicates that were stripped — those events are already at the head.
	// Re-appending with Any instead would be simpler and wrong: it discards the caller's optimistic-concurrency check
	// outright, and because VersionSatisfied(-2) is unconditionally true it also disables the DB-reconcile fallback in
	// AppendToStreamCore, so a writer working from a stale header cache never learns the real version and can commit
	// on top of a concurrent write it never saw.
	private static long ShiftExpectedVersionPastDuplicates(long expectedVersion, int strippedDuplicates) =>
		expectedVersion switch {
			// Any / StreamExists carry no revision to shift, and stripping duplicates only ever makes the stream
			// MORE likely to exist, so both hold unchanged.
			//
			// NoStream is passed through deliberately rather than shifted. The only way it reaches this retry with
			// duplicates to strip is a SOFT-DELETED stream — VersionSatisfied admits -1 there, and StreamStore
			// preserves the pre-delete events rather than hiding them. Shifting to a concrete revision would then be
			// measured against that preserved head and turn a working recreate into a spurious conflict. Passing it
			// through opens no OCC hole either: unlike Any, VersionSatisfied(-1) is NOT unconditionally true, so the
			// DB-reconcile fallback stays live. With no soft delete in play a NoStream stream has no events at all,
			// so nothing can be stripped and this arm is the identity anyway.
			-2 or -4 or -1 => expectedVersion,
			// A concrete revision advances one per duplicate already stored.
			_ => expectedVersion + strippedDuplicates
		};

	// Probes which of the incoming batch's event ids already exist in the stream — only those can be idempotent
	// duplicates, so scope the query to them rather than loading the whole stream (O(batch) not O(stream length)).
	// Ids are de-duped first (a batch may legitimately repeat one) and the probe is chunked to stay under SQLite's
	// bound-parameter cap.
	private const int EventIdProbeChunkSize = 500;

	private HashSet<Guid> GetExistingEventIds(PartitionWriter writer, StreamName streamName,
		List<(Uuid eventId, string eventType, string contentType, byte[] data, byte[] metadata)> events) {
		var candidateIds = new List<Guid>();
		var result = new HashSet<Guid>();
		foreach (var (eventId, _, _, _, _) in events) {
			var id = eventId.ToGuid();
			if (result.Add(id)) {
				candidateIds.Add(id);
			}
		}

		// result was reused above to de-dupe candidateIds; reset it to hold the actual hits.
		result.Clear();
		if (candidateIds.Count == 0) {
			return result;
		}

		using var command = writer.Connection.CreateCommand();
		for (var offset = 0; offset < candidateIds.Count; offset += EventIdProbeChunkSize) {
			var chunk = Math.Min(EventIdProbeChunkSize, candidateIds.Count - offset);

			var placeholders = new StringBuilder();
			for (var i = 0; i < chunk; i++) {
				if (i > 0) {
					placeholders.Append(',');
				}

				placeholders.Append("@e").Append(i);
			}

			command.Parameters.Clear();
			command.CommandText =
				$"""
				SELECT m.event_id
				FROM messages m JOIN streams s ON s.id_internal = m.stream_id_internal
				WHERE s.id = @id AND m.event_id IN ({placeholders});
				""";
			command.AddWithValue("@id", streamName.HashedName);
			for (var i = 0; i < chunk; i++) {
				command.AddWithValue($"@e{i}", candidateIds[offset + i].ToByteArray());
			}

			using var reader = command.ExecuteReaderLogged(_logger);
			while (reader.Read()) {
				result.Add(new Guid((byte[])reader.GetValue(0)));
			}
		}

		command.Parameters.Clear();
		return result;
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
			case -4:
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

	// DB-only header lookup; does not read or write the in-memory cache. Used inside uncommitted
	// host-side writes where callers publish cache entries explicitly after commit.
	private (long id, long version, long position, int state)
		GetOrCreateStreamHeaderFromDb(PartitionWriter writer, DbCommand command, StreamName streamName) =>
		LoadStreamHeaderFromDb(writer, command, streamName);

	// Read-through cache: the single write loop is the only mutator, so a cached header is authoritative.
	// Serve it on a hit and touch the DB only on a miss. Position is never cached — it always reflects the
	// latest committed global position. batchOverlay supplies in-flight headers for streams touched earlier
	// in the same append batch and takes priority over the persistent cache.
	private (long id, long version, long position, int state)
		GetOrCreateStreamHeader(PartitionWriter writer, DbCommand command, StreamName streamName,
			Dictionary<string, StreamHeaderCacheEntry>? batchOverlay = null) {
		if (batchOverlay?.TryGetValue(streamName.HashedName, out var overlay) == true) {
			// Position is meaningless for an in-flight batch stream (the batch tracks its own running
			// position) and is discarded by the only caller, so skip the per-event global-position lookup —
			// a MAX(position) scan on SQLite that would otherwise run once per event in a large append.
			return (overlay.IdInternal, overlay.Version, 0L, overlay.State);
		}

		if (writer.TryGetHeader(streamName.HashedName, out var cached)) {
			return (cached.IdInternal, cached.Version, CurrentGlobalPosition(writer, command), cached.State);
		}

		var (idInternal, version, position, state) = LoadStreamHeaderFromDb(writer, command, streamName);
		PutStreamHeaderCache(writer, streamName, idInternal, version, state);
		return (idInternal, version, position, state);
	}

	private long CurrentGlobalPosition(PartitionWriter writer, DbCommand command) =>
		_engine.MaintainsWriterPositionCounter ? writer.NextPosition : ReadGlobalMaxPosition(command);

	private (long id, long version, long position, int state)
		LoadStreamHeaderFromDb(PartitionWriter writer, DbCommand command, StreamName streamName) {
		var position = _engine.MaintainsWriterPositionCounter
			? writer.NextPosition
			: ReadGlobalMaxPosition(command);

		command.Parameters.Clear();
		command.CommandText =
			"""
			SELECT id_internal, version, state
			FROM streams
			WHERE id = @id;
			""";
		command.AddWithValue("@id", streamName.HashedName);

		using var reader = command.ExecuteReaderLogged(_logger);
		if (reader.Read()) {
			command.Parameters.Clear();
			// The full lifecycle tri-state (Active/SoftDeleted/HardDeleted) is threaded through the header so
			// append paths derive both the hard-delete guard and the soft-delete recreate decision from one read.
			return (reader.GetInt64(0), reader.GetInt64(1), position, ToInt(reader.GetValue(2)));
		}

		reader.Close();
		command.Parameters.Clear();

		var streamIdInternal = InsertStreamAndGetInternalId(command, streamName);
		command.Parameters.Clear();
		return (streamIdInternal, -1, position, Constants.Streams.StateActive);
	}
}
