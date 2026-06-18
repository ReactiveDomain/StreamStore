// Copyright (c) Event Store Ltd and/or licensed to Event Store Ltd under one or more agreements.
// Event Store Ltd licenses this file to you under the Event Store License v2 (see LICENSE.md).

using System.Collections.Concurrent;
using System.Runtime.CompilerServices;
using System.Runtime.InteropServices;
using System.Security.Cryptography;
using System.Text;
using Google.Protobuf;
using Grpc.Core;
using KurrentDB.Client;
using Microsoft.Data.Sqlite;
using PowerModels.Persistence.Streams;
using static PowerModels.Persistence.Streams.ReadReq.Types.Options;
using static PowerModels.Persistence.Streams.ReadReq.Types.Options.Types;
using static PowerModels.Persistence.Streams.ReadReq.Types.Options.Types.AllOptions;
using static PowerModels.Persistence.Streams.ReadReq.Types.Options.Types.StreamOptions;
using RecordedEvent = (
	PowerModels.Persistence.StreamIdentifier streamName,
	KurrentDB.Client.Uuid eventId,
	ulong eventNumber,
	ulong position,
	string eventType,
	string contentType,
	System.DateTime created,
	byte[] data,
	byte[] metadata);
using Uuid = KurrentDB.Client.Uuid;

// ReSharper disable once CheckNamespace
namespace PowerModels.Persistence.Grpc;

partial class Streams {
	private static readonly ReadResp CaughtUpResponse = new() {
		CaughtUp = new()
	};

	public override async Task Read(
		ReadReq request,
		IServerStreamWriter<ReadResp> responseStream,
		ServerCallContext context) {
		var options = request.Options;
		var countOptionsCase = options.CountOptionCase;
		var streamOptionsCase = options.StreamOptionCase;
		var readDirection = options.ReadDirection;
		var filterOptionsCase = options.FilterOptionCase;
		var compatibility = options.ControlOption?.Compatibility ?? 0;

		var uuidOption = options.UuidOption;
		if (uuidOption == null) {
			throw RpcExceptions.RequiredArgument(nameof(uuidOption), uuidOption);
		}

		await foreach (var readResponse in Enumerate(streamOptionsCase, countOptionsCase, readDirection,
						   filterOptionsCase, options, context.CancellationToken)) {
			await responseStream.WriteAsync(readResponse, context.CancellationToken);
		}
	}

	private static IEventFilter ConvertToEventFilter(FilterOptions filter) => filter.FilterCase switch {
		FilterOptions.FilterOneofCase.StreamIdentifier => string.IsNullOrEmpty(filter.StreamIdentifier.Regex)
			? StreamFilter.Prefix(filter.StreamIdentifier.Prefix.ToArray())
			: StreamFilter.RegularExpression(filter.StreamIdentifier.Regex),
		FilterOptions.FilterOneofCase.EventType => string.IsNullOrEmpty(filter.EventType.Regex)
			? EventTypeFilter.Prefix(filter.EventType.Prefix.ToArray())
			: EventTypeFilter.RegularExpression(filter.EventType.Regex),
		_ => throw RpcExceptions.InvalidArgument(filter)
	};

	private async IAsyncEnumerable<ReadResp> Enumerate(StreamOptionOneofCase streamOptionsCase,
		CountOptionOneofCase countOptionsCase, ReadDirection readDirection,
		FilterOptionOneofCase filterOptionsCase,
		ReadReq.Types.Options options, [EnumeratorCancellation] CancellationToken ct) {
		using var connection = _readConnectionFactory();
		using var command = connection.CreateCommand();

		// Compatibility >= 1 clients expect the FirstStreamPosition / LastStreamPosition control
		// messages bracketing a stream read; older clients (0) do not.
		var compatibility = (long)(options.ControlOption?.Compatibility ?? 0);

		// When set, link events ($> type) are resolved to their target event during the read.
		var resolveLinks = options.ResolveLinks;

		var enumerable = (streamOptionsCase, countOptionsCase, readDirection) switch {
			(StreamOptionOneofCase.Stream, CountOptionOneofCase.Count, ReadDirection.Forwards) => ReadStreamForwards(
				command,
				options.Stream.StreamIdentifier,
				options.Stream.RevisionOptionCase switch {
					RevisionOptionOneofCase.End => -1,
					RevisionOptionOneofCase.Revision => (long)options.Stream.Revision,
					_ => 0
				}, (long)options.Count, compatibility, resolveLinks,
				filterOptionsCase == FilterOptionOneofCase.Filter ? ConvertToEventFilter(options.Filter) : null, ct),
			(StreamOptionOneofCase.Stream, CountOptionOneofCase.Count, ReadDirection.Backwards) => ReadStreamBackwards(
				command,
				options.Stream.StreamIdentifier,
				options.Stream.RevisionOptionCase switch {
					RevisionOptionOneofCase.End => -1,
					RevisionOptionOneofCase.Revision => (long)options.Stream.Revision,
					_ => 0
				}, (long)options.Count, compatibility, resolveLinks,
				filterOptionsCase == FilterOptionOneofCase.Filter ? ConvertToEventFilter(options.Filter) : null, ct),
			(StreamOptionOneofCase.All, CountOptionOneofCase.Count, ReadDirection.Forwards) => ReadAllForwards(
				command,
				options.All.AllOptionCase switch {
					AllOptionOneofCase.End => -1,
					AllOptionOneofCase.Position => (long)options.All.Position.CommitPosition,
					_ => 0
				}, (long)options.Count, resolveLinks,
				filterOptionsCase == FilterOptionOneofCase.Filter ? ConvertToEventFilter(options.Filter) : null, ct),
			(StreamOptionOneofCase.All, CountOptionOneofCase.Count, ReadDirection.Backwards) => ReadAllBackwards(
				command,
				options.All.AllOptionCase switch {
					AllOptionOneofCase.End => -1,
					AllOptionOneofCase.Position => (long)options.All.Position.CommitPosition,
					_ => 0
				}, (long)options.Count, resolveLinks,
				filterOptionsCase == FilterOptionOneofCase.Filter ? ConvertToEventFilter(options.Filter) : null, ct),
			(StreamOptionOneofCase.Stream, CountOptionOneofCase.Subscription, ReadDirection.Forwards) =>
				SubscribeToStream(options.Stream.StreamIdentifier,
					options.Stream.RevisionOptionCase switch {
						RevisionOptionOneofCase.End => -1,
						// A subscription only ever carries an explicit revision via FromStream.After(x),
						// which is EXCLUSIVE: delivery resumes at x + 1. (Plain reads treat the same
						// revision field as inclusive — see the read branches above.)
						RevisionOptionOneofCase.Revision => (long)options.Stream.Revision + 1,
						_ => 0
					}, resolveLinks,
					filterOptionsCase == FilterOptionOneofCase.Filter ? ConvertToEventFilter(options.Filter) : null,
					ct),
			(StreamOptionOneofCase.All, CountOptionOneofCase.Subscription, ReadDirection.Forwards) => SubscribeToAll(
				options.All.AllOptionCase switch {
					AllOptionOneofCase.End => -1,
					// A subscription only ever carries an explicit position via FromAll.After(p), which
					// is EXCLUSIVE: delivery resumes at p + 1. (Plain reads treat the same position
					// field as inclusive — see the read branches above.)
					AllOptionOneofCase.Position => (long)options.All.Position.CommitPosition + 1,
					_ => 0
				}, resolveLinks, filterOptionsCase == FilterOptionOneofCase.Filter ? ConvertToEventFilter(options.Filter) : null,
				filterOptionsCase == FilterOptionOneofCase.Filter ? options.Filter.CheckpointIntervalMultiplier : 0, ct),
			_ => throw RpcExceptions.InvalidCombination((streamOptionsCase, countOptionsCase, readDirection,
				filterOptionsCase))
		};

		await foreach (var readResp in enumerable.WithCancellation(ct)) {
			yield return readResp;
		}
	}

	private static ReadResp.Types.ReadEvent.Types.RecordedEvent ToRecordedEvent(RecordedEvent re) {
		Span<long> msbLsb = MemoryMarshal.Cast<Uuid, long>(MemoryMarshal.CreateSpan(ref re.eventId, 1));
		return new() {
			StreamIdentifier = re.streamName,
			Id = new() {
				Structured = new() {
					MostSignificantBits = msbLsb[1],
					LeastSignificantBits = msbLsb[0],
				}
			},
			Data = ByteString.CopyFrom(re.data),
			CustomMetadata = ByteString.CopyFrom(re.metadata),
			StreamRevision = re.eventNumber,
			CommitPosition = re.position,
			PreparePosition = re.position,
			Metadata = {
				[Constants.Metadata.Type] = re.eventType,
				[Constants.Metadata.Created] = (re.created - DateTime.UnixEpoch).Ticks.ToString(),
				[Constants.Metadata.ContentType] = re.contentType
			},
		};
	}

	private static ReadResp ConvertToReadResp(RecordedEvent re) =>
		new() {
			Event = new() {
				CommitPosition = re.position,
				Event = ToRecordedEvent(re)
			}
		};

	// Builds a ReadResp for a resolved link event: the link is always present, the target event is
	// included only when it resolved (target stream existing, not deleted, and the revision visible).
	// An unresolved link yields Event == null, which the client surfaces as IsResolved == false.
	private static ReadResp ConvertToResolvedReadResp(RecordedEvent? target, RecordedEvent link) =>
		new() {
			Event = new() {
				CommitPosition = link.position,
				Link = ToRecordedEvent(link),
				Event = target is { } resolved ? ToRecordedEvent(resolved) : null
			}
		};

	// Resolves a link event body of the form "{eventNumber}@{streamName}" to the target recorded
	// event, or null when the target stream is deleted/soft-deleted or the revision is truncated or
	// absent. Uses its own command/connection so it can run while the outer read reader is open.
	private RecordedEvent? ResolveLink(SqliteCommand command, byte[] linkData) {
		var text = Encoding.UTF8.GetString(linkData);
		var at = text.IndexOf('@');
		if (at <= 0 || !long.TryParse(text.AsSpan(0, at), out var eventNumber)) {
			return null;
		}

		var targetOriginalName = text[(at + 1)..];
		var targetName = StreamName.Create(ByteString.CopyFromUtf8(targetOriginalName));

		if (IsStreamDeleted(command, targetName)) {
			return null;
		}

		var lastVersion = GetStreamVersion(command, targetName);
		var (minVisible, softDeleted) = GetReadVisibility(command, targetName, lastVersion);
		if (softDeleted || eventNumber < minVisible || eventNumber > lastVersion) {
			return null;
		}

		command.CommandText =
			// language=SQLite
			"""
			SELECT m.event_id, m.stream_version, m.position, m.type, m.content_type, m.created_utc, m.data, m.metadata
			FROM messages m INNER JOIN streams s ON m.stream_id_internal = s.id_internal
			WHERE s.id = @id AND m.stream_version = @version
			LIMIT 1;
			""";
		command.Parameters.Add(new SqliteParameter("@id", targetName.HashedName));
		command.Parameters.Add(new SqliteParameter("@version", eventNumber));

		using var reader = command.ExecuteReaderLogged(_logger);
		command.Parameters.Clear();

		if (!reader.Read()) {
			return null;
		}

		return (
			new StreamIdentifier { StreamName = ByteString.CopyFromUtf8(targetOriginalName) },
			Uuid.FromGuid(new Guid(reader.GetFieldValue<byte[]>(0))),
			(ulong)reader.GetInt64(1),
			(ulong)reader.GetInt64(2),
			reader.GetString(3),
			reader.GetString(4),
			reader.GetDateTime(5),
			(byte[])reader.GetValue(6),
			(byte[])reader.GetValue(7));
	}

	private readonly record struct StreamName(string OriginalName, string HashedName) {
		public static StreamName Create(ByteString value) =>
			new(value.ToStringUtf8(), BitConverter.ToString(SHA1.HashData(value.Span)));

		// Category for the $ce- projection: the stream id up to (not including) the LAST '-', matching
		// KurrentDB's default $by_category projection (StreamCategoryExtractorByLastSeparator). e.g.
		// "unittest.testAggregate-<id>" -> "unittest.testAggregate". (Previously this took the segment
		// AFTER the last '-', i.e. the aggregate id, which mis-keyed every $ce- stream.)
		public string Category { get; } =
			OriginalName.LastIndexOf('-') > 0 ? OriginalName[..OriginalName.LastIndexOf('-')] : OriginalName;
	}

	private (string?, SqliteParameter[]) Filter(IEventFilter? filter) {
		if (filter is null) { return (null, []); }

		var parameters = new SqliteParameter[Math.Max(filter.Prefixes.Length, 1)];
		var builder = new StringBuilder(" AND ");
		var field = filter switch {
			EventTypeFilter => "m.type",
			StreamFilter => "s.id_original",
			_ => throw new ArgumentOutOfRangeException(nameof(filter))
		};

		if (filter.Prefixes.Length > 0) {
			builder.Append('(');
			for (var i = 0; i < filter.Prefixes.Length; i++) {
				if (i > 0) {
					builder.Append(" OR ");
				}

				var paramName = $"@prefix{i}";

				builder.Append(field).Append(" LIKE ").Append(paramName);
				parameters[i] = new SqliteParameter(paramName, $"{filter.Prefixes[i].ToString()}%");
			}

			builder.Append(')');
		} else {
			builder.Append(field).Append(" REGEXP @regex");
			parameters[0] = new SqliteParameter("@regex", filter.Regex.ToString());
		}

		return (builder.ToString(), parameters);
	}

	private bool IsStreamDeleted(SqliteCommand command, StreamName streamName) {
		command.CommandText =
			// language=SQLite
			"SELECT deleted FROM streams WHERE id = @id";
		command.Parameters.Add(new SqliteParameter("@id", streamName.HashedName));
		var deleted = command.ExecuteScalarLogged(_logger) is long d && d != 0;
		command.Parameters.Clear();
		return deleted;
	}

	private async IAsyncEnumerable<ReadResp> ReadStreamForwards(SqliteCommand command,
		StreamIdentifier streamIdentifier, long start,
		long count, long compatibility, bool resolveLinks, IEventFilter? filter,
		[EnumeratorCancellation] CancellationToken ct) {
		var streamName = StreamName.Create(streamIdentifier.StreamName);

		using var transaction = command.Connection!.BeginTransaction(deferred: true);
		command.Transaction = transaction;

		// Link resolution issues lookups while the main reader is open, so it needs its own connection.
		using var resolveConnection = resolveLinks ? _readConnectionFactory() : null;
		using var resolveCommand = resolveConnection?.CreateCommand();

		// A hard-deleted (tombstoned) stream surfaces as an error, not as an empty/not-found result.
		if (IsStreamDeleted(command, streamName)) {
			throw RpcExceptions.StreamDeleted(streamName.OriginalName);
		}

		// Hide events below the stream's visible window ($tb / $maxCount).
		var lastVersion = GetStreamVersion(command, streamName);
		var (minVisible, softDeleted) = GetReadVisibility(command, streamName, lastVersion);
		var requestedStart = start == -1 ? long.MaxValue : start;
		var effectiveStart = Math.Max(requestedStart, minVisible);

		var (optionalWhereClause, extraParameters) = Filter(filter);
		command.CommandText =
			// language=SQLite
			$"""
			 SELECT m.event_id, m.stream_version, m.position, m.type, m.content_type, m.created_utc, m.data, m.metadata
			 FROM messages m INNER JOIN streams s ON m.stream_id_internal = s.id_internal
			 WHERE (s.id = @id AND m.stream_version >= @start){optionalWhereClause}
			 ORDER BY m.stream_version
			 LIMIT @count;
			 """;
		command.Parameters.Add(new SqliteParameter("@id", streamName.HashedName));
		command.Parameters.Add(new SqliteParameter("@start", effectiveStart));
		command.Parameters.Add(new SqliteParameter("@count", count));
		command.Parameters.AddRange(extraParameters);

		using var reader = command.ExecuteReaderLogged(_logger);
		command.Parameters.Clear();

		if (!reader.HasRows) {
			// A soft-deleted stream, or one that never had events, is not-found. A stream that has
			// events but whose entire visible window is truncated reads as an empty (existing) stream.
			if (softDeleted || lastVersion < 0) {
				yield return new ReadResp {
					StreamNotFound = new() { StreamIdentifier = streamIdentifier }
				};
			}

			yield break;
		}

		// Truncation ($tb / $maxCount) skipped events at or before the requested start: announce the
		// first surviving revision so the client surfaces a FirstStreamPosition control message.
		if (compatibility >= 1 && requestedStart < minVisible) {
			yield return new ReadResp { FirstStreamPosition = (ulong)minVisible };
		}

		while (reader.Read() && !ct.IsCancellationRequested) {
			RecordedEvent re = (
				streamIdentifier,
				Uuid.FromGuid(new Guid(reader.GetFieldValue<byte[]>(0))),
				(ulong)reader.GetInt64(1),
				(ulong)reader.GetInt64(2),
				reader.GetString(3),
				reader.GetString(4),
				reader.GetDateTime(5),
				(byte[])reader.GetValue(6),
				(byte[])reader.GetValue(7));

			yield return resolveLinks && re.eventType == Constants.EventTypes.LinkTo
				? ConvertToResolvedReadResp(ResolveLink(resolveCommand!, re.data), re)
				: ConvertToReadResp(re);

			_activity.Writer.TryWrite(default);
		}

		// The stream's current last revision, emitted after the events for compatibility >= 1 clients.
		if (compatibility >= 1) {
			yield return new ReadResp { LastStreamPosition = (ulong)lastVersion };
		}
	}

	private async IAsyncEnumerable<ReadResp> ReadStreamBackwards(SqliteCommand command,
		StreamIdentifier streamIdentifier, long start,
		long count, long compatibility, bool resolveLinks, IEventFilter? filter,
		[EnumeratorCancellation] CancellationToken ct) {
		var streamName = StreamName.Create(streamIdentifier.StreamName);

		using var transaction = command.Connection!.BeginTransaction(deferred: true);
		command.Transaction = transaction;

		// Link resolution issues lookups while the main reader is open, so it needs its own connection.
		using var resolveConnection = resolveLinks ? _readConnectionFactory() : null;
		using var resolveCommand = resolveConnection?.CreateCommand();

		// A hard-deleted (tombstoned) stream surfaces as an error, not as an empty/not-found result.
		if (IsStreamDeleted(command, streamName)) {
			throw RpcExceptions.StreamDeleted(streamName.OriginalName);
		}

		// Hide events below the stream's visible window ($tb / $maxCount).
		var lastVersion = GetStreamVersion(command, streamName);
		var (minVisible, softDeleted) = GetReadVisibility(command, streamName, lastVersion);

		var (optionalWhereClause, extraParameters) = Filter(filter);

		// language=SQLite
		command.CommandText =
			$"""
			 SELECT m.event_id, m.stream_version, m.position, m.type, m.content_type, m.created_utc, m.data, m.metadata
			 FROM messages m INNER JOIN streams s ON m.stream_id_internal = s.id_internal
			 WHERE (s.id = @id AND m.stream_version <= @start AND m.stream_version >= @minVisible){optionalWhereClause}
			 ORDER BY stream_version DESC
			 LIMIT @count;
			 """;
		command.Parameters.Add(new SqliteParameter("@id", streamName.HashedName));
		command.Parameters.Add(new SqliteParameter("@start", start == -1 ? long.MaxValue : start));
		command.Parameters.Add(new SqliteParameter("@minVisible", minVisible));
		command.Parameters.Add(new SqliteParameter("@count", count));
		command.Parameters.AddRange(extraParameters);

		using var reader = command.ExecuteReaderLogged(_logger);
		command.Parameters.Clear();

		if (!reader.HasRows) {
			// A soft-deleted stream, or one that never had events, is not-found. A stream that has
			// events but whose entire visible window is truncated reads as an empty (existing) stream.
			if (softDeleted || lastVersion < 0) {
				yield return new ReadResp {
					StreamNotFound = new() { StreamIdentifier = streamIdentifier }
				};
			}

			yield break;
		}

		while (reader.Read() && !ct.IsCancellationRequested) {
			RecordedEvent re = (
				streamIdentifier,
				Uuid.FromGuid(new Guid(reader.GetFieldValue<byte[]>(0))),
				(ulong)reader.GetInt64(1),
				(ulong)reader.GetInt64(2),
				reader.GetString(3),
				reader.GetString(4),
				reader.GetDateTime(5),
				(byte[])reader.GetValue(6),
				(byte[])reader.GetValue(7));

			yield return resolveLinks && re.eventType == Constants.EventTypes.LinkTo
				? ConvertToResolvedReadResp(ResolveLink(resolveCommand!, re.data), re)
				: ConvertToReadResp(re);

			_activity.Writer.TryWrite(default);
		}

		// The stream's current last revision, emitted after the events for compatibility >= 1 clients.
		if (compatibility >= 1) {
			yield return new ReadResp { LastStreamPosition = (ulong)lastVersion };
		}
	}

	private async IAsyncEnumerable<ReadResp> ReadAllForwards(SqliteCommand command, long start, long count,
		bool resolveLinks, IEventFilter? filter, [EnumeratorCancellation] CancellationToken ct) {
		using var transaction = command.Connection!.BeginTransaction(deferred: true);
		command.Transaction = transaction;

		// Link resolution issues lookups while the main reader is open, so it needs its own connection.
		using var resolveConnection = resolveLinks ? _readConnectionFactory() : null;
		using var resolveCommand = resolveConnection?.CreateCommand();

		// $all contains the $et-/$ce- index streams: projections are always on in this system, so the
		// $by_event_type / $by_category link events are part of the log just like in ESDB with the
		// system projections running. They carry the reserved "$>" type and resolve to their targets.
		var (optionalWhereClause, extraParameters) = Filter(filter);
		// language=SQLite
		command.CommandText =
			$"""
			 SELECT s.id_original, m.event_id, m.stream_version, m.position, m.type, m.content_type, m.created_utc,
			        m.data, m.metadata
			 FROM messages m INNER JOIN streams s ON m.stream_id_internal = s.id_internal
			 WHERE m.position >= @start{optionalWhereClause}
			 ORDER BY m.position
			 LIMIT @count;
			 """;
		command.Parameters.Add(new SqliteParameter("@start", start == -1 ? long.MaxValue : start));
		command.Parameters.Add(new SqliteParameter("@count", count));
		command.Parameters.AddRange(extraParameters);

		using var reader = command.ExecuteReaderLogged(_logger);
		command.Parameters.Clear();

		while (reader.Read() && !ct.IsCancellationRequested) {
			RecordedEvent re = (
				new StreamIdentifier { StreamName = ByteString.CopyFromUtf8(reader.GetString(0)) },
				Uuid.FromGuid(new Guid(reader.GetFieldValue<byte[]>(1))),
				(ulong)reader.GetInt64(2),
				(ulong)reader.GetInt64(3),
				reader.GetString(4),
				reader.GetString(5),
				reader.GetDateTime(6),
				(byte[])reader.GetValue(7),
				(byte[])reader.GetValue(8));

			yield return resolveLinks && re.eventType == Constants.EventTypes.LinkTo
				? ConvertToResolvedReadResp(ResolveLink(resolveCommand!, re.data), re)
				: ConvertToReadResp(re);

			_activity.Writer.TryWrite(default);
		}
	}

	private async IAsyncEnumerable<ReadResp> ReadAllBackwards(SqliteCommand command, long start, long count,
		bool resolveLinks, IEventFilter? filter, [EnumeratorCancellation] CancellationToken ct) {
		using var transaction = command.Connection!.BeginTransaction(deferred: true);
		command.Transaction = transaction;

		// Link resolution issues lookups while the main reader is open, so it needs its own connection.
		using var resolveConnection = resolveLinks ? _readConnectionFactory() : null;
		using var resolveCommand = resolveConnection?.CreateCommand();

		// $all contains the $et-/$ce- index streams: projections are always on in this system, so the
		// $by_event_type / $by_category link events are part of the log just like in ESDB with the
		// system projections running. They carry the reserved "$>" type and resolve to their targets.
		var (optionalWhereClause, extraParameters) = Filter(filter);
		// language=SQLite
		command.CommandText = $"""
		                       SELECT s.id_original, m.event_id, m.stream_version, m.position, m.type, m.content_type, m.created_utc,
		                              m.data, m.metadata
		                       FROM messages m INNER JOIN streams s ON m.stream_id_internal = s.id_internal
		                       WHERE m.position <= @start{optionalWhereClause}
		                       ORDER BY m.position DESC
		                       LIMIT @count;
		                       """;
		command.Parameters.Add(new SqliteParameter("@start", start == -1 ? long.MaxValue : start));
		command.Parameters.Add(new SqliteParameter("@count", count));
		command.Parameters.AddRange(extraParameters);

		using var reader = command.ExecuteReaderLogged(_logger);
		command.Parameters.Clear();

		while (reader.Read() && !ct.IsCancellationRequested) {
			RecordedEvent re = (
				new StreamIdentifier { StreamName = ByteString.CopyFromUtf8(reader.GetString(0)) },
				Uuid.FromGuid(new Guid(reader.GetFieldValue<byte[]>(1))),
				(ulong)reader.GetInt64(2),
				(ulong)reader.GetInt64(3),
				reader.GetString(4),
				reader.GetString(5),
				reader.GetDateTime(6),
				(byte[])reader.GetValue(7),
				(byte[])reader.GetValue(8));

			yield return resolveLinks && re.eventType == Constants.EventTypes.LinkTo
				? ConvertToResolvedReadResp(ResolveLink(resolveCommand!, re.data), re)
				: ConvertToReadResp(re);

			_activity.Writer.TryWrite(default);
		}
	}

	private readonly ConcurrentDictionary<Guid, SemaphoreSlim> _subscriptions = [];

	private async IAsyncEnumerable<ReadResp> SubscribeToStream(StreamIdentifier streamIdentifier,
		long start, bool resolveLinks,
		IEventFilter? filter, [EnumeratorCancellation] CancellationToken ct) {
		bool caughtUp = false;

		var subscriptionId = Guid.NewGuid();
		using var scope = _logger.BeginScope("SubscriptionId: {SubscriptionId}", subscriptionId);

		using var semaphore = new SemaphoreSlim(0);
		_subscriptions.TryAdd(subscriptionId, semaphore);

		try {
			// Resolve the "from end" start revision BEFORE confirming the subscription. The confirmation
			// yield suspends this iterator until the client requests the next message, which can happen
			// after the caller has already appended events; resolving the current version here (while the
			// wake handle is registered) guarantees every event committed after confirmation is delivered.
			if (start == -1) {
				using var connection = _readConnectionFactory();
				using var command = connection.CreateCommand();
				command.CommandText =
					"""
					SELECT version
					FROM streams
					WHERE id = @id;
					""";
				command.Parameters.Add(
					new SqliteParameter("@id", StreamName.Create(streamIdentifier.StreamName).HashedName));

				start = command.ExecuteScalarLogged(_logger) switch {
					long l => l + 1,
					_ => 0
				};
			}

			if (_logger.IsEnabled(LogLevel.Trace)) {
				_logger.LogTrace("Subscription confirmed");
			}

			yield return new ReadResp { Confirmation = new() { SubscriptionId = subscriptionId.ToString() } };

			// A fresh read connection is opened for each catch-up pass: a long-lived SQLite read
			// connection can stay pinned to the snapshot it observed on its first read, so reusing one
			// connection would never surface events committed after the subscription started.
			// Drain every event already in the log before parking on the wake handle. Writes that land
			// while this iterator is delivering a batch coalesce into a single Release(); re-reading until
			// empty ensures nothing committed during delivery is missed before we sleep.
			while (true) {
				bool deliveredAny;
				do {
					deliveredAny = false;
					using (var connection = _readConnectionFactory())
					using (var command = connection.CreateCommand()) {
						await foreach (var readResp in
									   ReadStreamForwards(command, streamIdentifier, start, long.MaxValue, 0, resolveLinks,
										   filter, ct)) {
							if (ct.IsCancellationRequested) {
								yield break;
							}

							switch (readResp.ContentCase) {
								case ReadResp.ContentOneofCase.StreamNotFound:
									continue;
								case ReadResp.ContentOneofCase.Event:
									deliveredAny = true;
									// Resume at the OriginalEvent's revision: the LINK's position in the subscribed
									// stream for a resolved link ($ce-/$et-), else the event's own. (ReadResp.OriginalEvent
									// => Link ?? Event in KurrentDB; subscriptions resume by OriginalEventNumber.) Using the
									// resolved target's revision here would rewind the cursor and re-deliver in a loop.
									start = (long)(readResp.Event.Link ?? readResp.Event.Event).StreamRevision + 1;
									break;
							}

							yield return readResp;
						}
					}

					if (ct.IsCancellationRequested) {
						yield break;
					}
				} while (deliveredAny);

				if (!caughtUp) {
					if (_logger.IsEnabled(LogLevel.Trace)) {
						_logger.LogTrace("Caught up");
					}

					yield return CaughtUpResponse;
					caughtUp = true;
				}

				await semaphore.WaitAsync(ct);
			}
		} finally {
			// Always deregister so WriteCompletedLoop never calls Release() on a disposed semaphore.
			_subscriptions.TryRemove(subscriptionId, out _);
		}
	}


	private long GetMaxLogPosition() {
		using var connection = _readConnectionFactory();
		using var command = connection.CreateCommand();
		command.CommandText =
			"""
			SELECT MAX([position])
			FROM messages
			""";

		return command.ExecuteScalarLogged(_logger) switch {
			long l => l,
			_ => -1
		};
	}

	private async IAsyncEnumerable<ReadResp> SubscribeToAll(long start, bool resolveLinks,
		IEventFilter? filter, uint checkpointInterval, [EnumeratorCancellation] CancellationToken ct) {
		bool caughtUp = false;

		// A filtered $all subscription emits Checkpoints so the client's checkpointReached callback can
		// fire and persist resume positions even across stretches of filtered-out events. Unfiltered
		// subscriptions (or filtered ones with no requested interval) never checkpoint.
		var emitCheckpoints = filter is not null && checkpointInterval > 0;
		long lastCheckpointPosition = -1;

		var subscriptionId = Guid.NewGuid();
		using var scope = _logger.BeginScope("SubscriptionId: {SubscriptionId}", subscriptionId);

		using var waitHandle = new SemaphoreSlim(0);
		_subscriptions.TryAdd(subscriptionId, waitHandle);

		try {
			// Resolve the "from end" start position BEFORE confirming the subscription. The confirmation
			// yield suspends this iterator until the client requests the next message, which can happen
			// after the caller has already appended events; resolving MAX(position) here (while the wake
			// handle is registered) guarantees every event committed after confirmation is delivered.
			if (start == -1) {
				start = GetMaxLogPosition() + 1;
			}

			if (_logger.IsEnabled(LogLevel.Trace)) {
				_logger.LogTrace("Subscription confirmed");
			}

			yield return new ReadResp { Confirmation = new() { SubscriptionId = subscriptionId.ToString() } };

			// A fresh read connection is opened for each catch-up pass: a long-lived SQLite read
			// connection can stay pinned to the snapshot it observed on its first read, so reusing one
			// connection would never surface events committed after the subscription started.
			// Drain every event already in the log before parking on the wake handle. Writes that land
			// while this iterator is delivering a batch coalesce into a single Release(); re-reading until
			// empty ensures nothing committed during delivery is missed before we sleep.
			while (true) {
				bool deliveredAny;
				do {
					deliveredAny = false;
					using (var connection = _readConnectionFactory())
					using (var command = connection.CreateCommand()) {
						await foreach (var readResp in ReadAllForwards(command, start, long.MaxValue, resolveLinks, filter, ct)) {
							if (ct.IsCancellationRequested) {
								yield break;
							}

							if (readResp.ContentCase == ReadResp.ContentOneofCase.Event) {
								deliveredAny = true;
								start = (long)readResp.Event.CommitPosition + 1;
							}

							yield return readResp;
						}
					}

					if (ct.IsCancellationRequested) {
						yield break;
					}
				} while (deliveredAny);

				// Checkpoint to the end of the scanned log. The SQL filter drops non-matching rows, so the
				// last delivered event is not necessarily the scan boundary; MAX(position) is.
				if (emitCheckpoints) {
					var scannedPosition = GetMaxLogPosition();
					if (scannedPosition > lastCheckpointPosition) {
						lastCheckpointPosition = scannedPosition;
						yield return new ReadResp {
							Checkpoint = new() {
								CommitPosition = (ulong)scannedPosition,
								PreparePosition = (ulong)scannedPosition
							}
						};
					}
				}

				if (!caughtUp) {
					if (_logger.IsEnabled(LogLevel.Trace)) {
						_logger.LogTrace("Caught up");
					}

					yield return CaughtUpResponse;
					caughtUp = true;
				}

				await waitHandle.WaitAsync(ct);
			}
		} finally {
			// Always deregister so WriteCompletedLoop never calls Release() on a disposed semaphore.
			_subscriptions.TryRemove(subscriptionId, out _);
		}
	}
}
