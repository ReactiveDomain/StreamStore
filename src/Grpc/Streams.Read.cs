using System.Collections.Concurrent;
using System.Data.Common;
using System.Globalization;
using System.Runtime.CompilerServices;
using System.Runtime.InteropServices;
using System.Security.Cryptography;
using System.Text;
using Google.Protobuf;
using Grpc.Core;
using KurrentDB.Client;
using ReactiveDomain.StreamStore.Streams;
using static ReactiveDomain.StreamStore.Streams.ReadReq.Types.Options;
using static ReactiveDomain.StreamStore.Streams.ReadReq.Types.Options.Types;
using static ReactiveDomain.StreamStore.Streams.ReadReq.Types.Options.Types.AllOptions;
using static ReactiveDomain.StreamStore.Streams.ReadReq.Types.Options.Types.StreamOptions;
using RecordedEvent = (
	ReactiveDomain.StreamStore.StreamIdentifier streamName,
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
namespace ReactiveDomain.StreamStore.Grpc;

partial class Streams {
	private static readonly ReadResp CaughtUpResponse = new() {
		CaughtUp = new()
	};

	private const int MaxUnflushedResponses = 32;

	// Only a flush waits for a slow client, so this is what bounds the memory a read of large events can hold.
	private const int MaxUnflushedBytes = 64 * 1024;

	private static readonly WriteOptions WithoutFlush = new(WriteFlags.BufferHint);

	public override async Task Read(
		ReadReq request,
		IServerStreamWriter<ReadResp> responseStream,
		ServerCallContext context) {
		var options = request.Options;
		var countOptionsCase = options.CountOptionCase;
		var streamOptionsCase = options.StreamOptionCase;
		var readDirection = options.ReadDirection;
		var filterOptionsCase = options.FilterOptionCase;

		var uuidOption = options.UuidOption;
		if (uuidOption == null) {
			throw RpcExceptions.RequiredArgument(nameof(uuidOption), uuidOption);
		}

		var partition = ResolvePartition(context);
		EnsurePartition(partition);

		// These can go a long time between events, a subscription waiting and a filter scanning past what does not match,
		// so nothing may be held back from them. Any other read soon fills a group or ends, which flushes what is left.
		var flushEveryResponse = countOptionsCase == CountOptionOneofCase.Subscription
								 || filterOptionsCase == FilterOptionOneofCase.Filter;
		var unflushedResponses = 0;
		var unflushedBytes = 0;

		await foreach (var readResponse in Enumerate(streamOptionsCase, countOptionsCase, readDirection,
						   filterOptionsCase, options, partition, context.CancellationToken)) {
			if (!flushEveryResponse) {
				unflushedBytes += readResponse.CalculateSize();
				var flush = ++unflushedResponses == MaxUnflushedResponses || unflushedBytes >= MaxUnflushedBytes;
				responseStream.WriteOptions = flush ? null : WithoutFlush;
				if (flush) {
					unflushedResponses = 0;
					unflushedBytes = 0;
				}
			}

			await responseStream.WriteAsync(readResponse, context.CancellationToken);
		}
	}

	// Stream-name filter terms arrive in client (prefixed) names and are normalized to the stored (prefix-free) form
	// the SQL matches against — see NormalizeRegexFilter. Event-type filters carry no partition prefix.
	private static IEventFilter ConvertToEventFilter(FilterOptions filter, string partition) => filter.FilterCase switch {
		FilterOptions.FilterOneofCase.StreamIdentifier => string.IsNullOrEmpty(filter.StreamIdentifier.Regex)
			? StreamFilter.Prefix(filter.StreamIdentifier.Prefix
				.Select(prefix => NormalizeForStorage(prefix, partition)).ToArray())
			: StreamFilter.RegularExpression(NormalizeRegexFilter(filter.StreamIdentifier.Regex, partition)),
		FilterOptions.FilterOneofCase.EventType => string.IsNullOrEmpty(filter.EventType.Regex)
			? EventTypeFilter.Prefix(filter.EventType.Prefix.ToArray())
			: EventTypeFilter.RegularExpression(filter.EventType.Regex),
		_ => throw RpcExceptions.InvalidArgument(filter)
	};

	private async IAsyncEnumerable<ReadResp> Enumerate(StreamOptionOneofCase streamOptionsCase,
		CountOptionOneofCase countOptionsCase, ReadDirection readDirection,
		FilterOptionOneofCase filterOptionsCase,
		ReadReq.Types.Options options, string partition, [EnumeratorCancellation] CancellationToken ct) {
		// Subscriptions manage their own connection lifecycle (and must not pin an idle pooled
		// connection while parked between catch-up cycles). Only stateless reads use this shared one.
		var isSubscription = countOptionsCase == CountOptionOneofCase.Subscription;
		using var connection = isSubscription ? null : _readConnectionFactory();
		using var command = connection?.CreateCommand();

		var compatibility = (long)(options.ControlOption?.Compatibility ?? 0);
		var resolveLinks = options.ResolveLinks;

		var enumerable = (streamOptionsCase, countOptionsCase, readDirection) switch {
			(StreamOptionOneofCase.Stream, CountOptionOneofCase.Count, ReadDirection.Forwards) => ReadStreamForwards(
				command!,
				options.Stream.StreamIdentifier,
				options.Stream.RevisionOptionCase switch {
					RevisionOptionOneofCase.End => -1,
					RevisionOptionOneofCase.Revision => (long)options.Stream.Revision,
					_ => 0
				}, (long)options.Count, compatibility, resolveLinks,
				filterOptionsCase == FilterOptionOneofCase.Filter ? ConvertToEventFilter(options.Filter, partition) : null,
				partition, ct),
			(StreamOptionOneofCase.Stream, CountOptionOneofCase.Count, ReadDirection.Backwards) => ReadStreamBackwards(
				command!,
				options.Stream.StreamIdentifier,
				options.Stream.RevisionOptionCase switch {
					RevisionOptionOneofCase.End => -1,
					RevisionOptionOneofCase.Revision => (long)options.Stream.Revision,
					_ => 0
				}, (long)options.Count, compatibility, resolveLinks,
				filterOptionsCase == FilterOptionOneofCase.Filter ? ConvertToEventFilter(options.Filter, partition) : null,
				partition, ct),
			(StreamOptionOneofCase.All, CountOptionOneofCase.Count, ReadDirection.Forwards) => ReadAllForwards(
				command!,
				options.All.AllOptionCase switch {
					AllOptionOneofCase.End => -1,
					AllOptionOneofCase.Position => (long)options.All.Position.CommitPosition,
					_ => 0
				}, (long)options.Count, resolveLinks,
				filterOptionsCase == FilterOptionOneofCase.Filter ? ConvertToEventFilter(options.Filter, partition) : null,
				partition, ct),
			(StreamOptionOneofCase.All, CountOptionOneofCase.Count, ReadDirection.Backwards) => ReadAllBackwards(
				command!,
				options.All.AllOptionCase switch {
					AllOptionOneofCase.End => -1,
					AllOptionOneofCase.Position => (long)options.All.Position.CommitPosition,
					_ => 0
				}, (long)options.Count, resolveLinks,
				filterOptionsCase == FilterOptionOneofCase.Filter ? ConvertToEventFilter(options.Filter, partition) : null,
				partition, ct),
			(StreamOptionOneofCase.Stream, CountOptionOneofCase.Subscription, ReadDirection.Forwards) =>
				SubscribeToStream(options.Stream.StreamIdentifier,
					options.Stream.RevisionOptionCase switch {
						RevisionOptionOneofCase.End => -1,
						RevisionOptionOneofCase.Revision => (long)options.Stream.Revision + 1,
						_ => 0
					}, resolveLinks,
					filterOptionsCase == FilterOptionOneofCase.Filter ? ConvertToEventFilter(options.Filter, partition) : null,
					partition, ct),
			(StreamOptionOneofCase.All, CountOptionOneofCase.Subscription, ReadDirection.Forwards) => SubscribeToAll(
				options.All.AllOptionCase switch {
					AllOptionOneofCase.End => -1,
					AllOptionOneofCase.Position => (long)options.All.Position.CommitPosition + 1,
					_ => 0
				}, resolveLinks, filterOptionsCase == FilterOptionOneofCase.Filter ? ConvertToEventFilter(options.Filter, partition) : null,
				filterOptionsCase == FilterOptionOneofCase.Filter ? options.Filter.CheckpointIntervalMultiplier : 0,
				partition, ct),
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
			// Safe only because these arrays are read from the database for this event alone and never changed.
			Data = UnsafeByteOperations.UnsafeWrap(re.data),
			CustomMetadata = UnsafeByteOperations.UnsafeWrap(re.metadata),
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

	private static ReadResp ConvertToResolvedReadResp(RecordedEvent? target, RecordedEvent link) =>
		new() {
			Event = new() {
				CommitPosition = link.position,
				Link = ToRecordedEvent(link),
				Event = target is { } resolved ? ToRecordedEvent(resolved) : null
			}
		};

	private static DateTime ReadCreatedUtc(DbDataReader reader, int ordinal) =>
		reader.GetValue(ordinal) switch {
			// A Local kind must be converted, not relabelled; Unspecified carries UTC digits per the column contract.
			DateTime dt => dt.Kind == DateTimeKind.Local ? dt.ToUniversalTime() : DateTime.SpecifyKind(dt, DateTimeKind.Utc),
			// The column stores "O"-format strings with an explicit offset ("...+00:00"). DateTime.Parse with
			// RoundtripKind converts those to LOCAL time (#26); parse as DateTimeOffset and take the UTC instant.
			string s => DateTimeOffset.Parse(s, CultureInfo.InvariantCulture, DateTimeStyles.AssumeUniversal).UtcDateTime,
			_ => throw new InvalidOperationException($"Unexpected created_utc value at ordinal {ordinal}.")
		};

	private static byte[] ReadEventId(DbDataReader reader, int ordinal) =>
		(byte[])reader.GetValue(ordinal);

	// Reads the 8 event columns (event_id, stream_version, position, type, content_type, created_utc, data,
	// metadata) starting at ordinal `o`, in the fixed order every read query selects them. Centralizing this keeps
	// the ordinal arithmetic in one place for the several queries that project the same shape at different offsets.
	private static RecordedEvent ReadRecordedEvent(DbDataReader reader, StreamIdentifier streamIdentifier, int o) =>
		(streamIdentifier,
			Uuid.FromGuid(new Guid(ReadEventId(reader, o))),
			(ulong)reader.GetInt64(o + 1),
			(ulong)reader.GetInt64(o + 2),
			reader.GetString(o + 3),
			reader.GetString(o + 4),
			ReadCreatedUtc(reader, o + 5),
			(byte[])reader.GetValue(o + 6),
			(byte[])reader.GetValue(o + 7));

	// Parses a link payload "{revision}@{target}" into its revision and the target's in-schema StreamName (the name
	// is normalized for the partition, matching how it is stored). Returns false for a malformed payload — no '@', or
	// a non-numeric / negative revision. Shared by the read-time fallback (ResolveLink) and the append-time validation
	// (ResolveUserLinkTargetPosition) so the two never disagree on the link grammar or normalization.
	private static bool TryParseLinkPayload(string payload, string partition, out long revision, out StreamName target) {
		target = default;
		var at = payload.IndexOf('@');
		if (at <= 0 || !long.TryParse(payload.AsSpan(0, at), out revision) || revision < 0) {
			revision = -1;
			return false;
		}

		target = StreamName.Create(ByteString.CopyFromUtf8(NormalizeForStorage(payload[(at + 1)..], partition)));
		return true;
	}

	private RecordedEvent? ResolveLink(DbCommand command, byte[] linkData, string partition) {
		if (!TryParseLinkPayload(Encoding.UTF8.GetString(linkData), partition, out var eventNumber, out var targetName)) {
			return null;
		}

		// Re-add the prefix for the client-facing StreamIdentifier (no-op in the public partition).
		var clientName = DenormalizeForClient(targetName.OriginalName, partition);

		// One streams-row read for the target's deleted/version/visibility, mirroring the direct-read path
		// (C1) — replaces the former IsStreamDeleted + GetStreamVersion + GetReadVisibility per-link trio.
		var (lastVersion, deleted, minVisible, softDeleted) = GetStreamReadState(command, targetName);
		if (deleted || softDeleted || eventNumber < minVisible || eventNumber > lastVersion) {
			return null;
		}

		command.CommandText =
			"""
			SELECT m.event_id, m.stream_version, m.position, m.type, m.content_type, m.created_utc, m.data, m.metadata
			FROM messages m INNER JOIN streams s ON m.stream_id_internal = s.id_internal
			WHERE s.id = @id AND m.stream_version = @version
			LIMIT 1;
			""";
		command.AddWithValue("@id", targetName.HashedName);
		command.AddWithValue("@version", eventNumber);

		using var reader = command.ExecuteReaderLogged(_logger);
		command.Parameters.Clear();

		if (!reader.Read()) {
			return null;
		}

		return ReadRecordedEvent(reader,
			new StreamIdentifier { StreamName = ByteString.CopyFromUtf8(clientName) }, 0);
	}

	// The visibility floor of a target stream, computed inline from its materialized streams-row columns
	// (version/max_count/truncate_before) so link resolution needs no per-link metadata lookup. SQLite's scalar
	// MAX(...) is Postgres's GREATEST(...).
	//
	// This MUST stay equivalent to the C# floor in GetStreamReadState (Streams.Metadata.cs), which serves direct
	// reads from the same columns: max(truncateBefore, lastVersion - maxCount + 1). The two are kept in sync by
	// construction — the columns read here are materialized from that same metadata by MirrorMetadataToStreamRow,
	// which also applies the matching $-prefixed-stream exemption — and verified by the projection vs direct-read
	// visibility tests. Any change to one must change the other.
	private string VisibilityFloorExpr => VisibilityFloorExprFor("ts");

	// Alias-parameterized so the append-time link lookup (ResolveUserLinkTargetPosition, alias "s") applies the
	// exact same floor as read-time resolution — one source of truth for the SQL floor.
	private string VisibilityFloorExprFor(string alias) => _engine.VisibilityFloorExprFor(alias);

	// Appended to a read query (after m.metadata) when resolveLinks is set: the link's target pointer, the target
	// stream's client name, the target event columns, and a flag for whether the target is currently visible.
	private string ResolutionColumns =>
		$"""
		 , m.link_target_position, ts.id_original,
		   t.event_id, t.stream_version, t.position, t.type, t.content_type, t.created_utc, t.data, t.metadata,
		   CASE WHEN t.position IS NOT NULL AND ts.state = {Constants.Streams.StateActive} AND t.stream_version >= {VisibilityFloorExpr}
		        THEN 1 ELSE 0 END
		 """;

	private const string ResolutionJoins =
		"""
		 LEFT JOIN messages t ON t.position = m.link_target_position
		 LEFT JOIN streams ts ON ts.id_internal = t.stream_id_internal
		 """;

	// Build the response for a link row using the columns produced by ResolutionColumns, starting at ordinal `o`.
	// Falls back to the per-link ResolveLink for rows with no materialized target pointer (un-backfilled history or
	// user-authored links whose target was unknown at write time).
	private ReadResp ResolveLinkRow(DbDataReader reader, int o, RecordedEvent link, string partition,
		DbCommand resolveCommand) {
		if (reader.IsDBNull(o)) {
			return ConvertToResolvedReadResp(ResolveLink(resolveCommand, link.data, partition), link);
		}

		var targetVisible = reader.GetValue(o + 10) switch {
			long l => l != 0,
			int i => i != 0,
			short s => s != 0,
			_ => false
		};
		if (!targetVisible) {
			return ConvertToResolvedReadResp(null, link);
		}

		// ResolutionColumns layout from ordinal o: [o] link_target_position, [o+1] target id_original,
		// [o+2..o+9] the 8 event columns, [o+10] the visibility flag read above.
		var target = ReadRecordedEvent(reader,
			new StreamIdentifier { StreamName = ByteString.CopyFromUtf8(DenormalizeForClient(reader.GetString(o + 1), partition)) },
			o + 2);
		return ConvertToResolvedReadResp(target, link);
	}

	private readonly record struct StreamName(string OriginalName, string HashedName) {
		public static StreamName Create(ByteString value) =>
			new(value.ToStringUtf8(), BitConverter.ToString(SHA1.HashData(value.Span)));

		public string Category { get; } =
			OriginalName.LastIndexOf('-') > 0 ? OriginalName[..OriginalName.LastIndexOf('-')] : OriginalName;
	}

	private (string? whereClause, (string name, object value)[] parameters) Filter(IEventFilter? filter) {
		if (filter is null) {
			return (null, []);
		}

		var parameters = new List<(string name, object value)>();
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
				parameters.Add((paramName, $"{filter.Prefixes[i].ToString()}%"));
			}

			builder.Append(')');
		} else {
			builder.Append(RegexFilterClause(field));
			parameters.Add(("@regex", filter.Regex.ToString() ?? string.Empty));
		}

		return (builder.ToString(), parameters.ToArray());
	}

	private static void AddFilterParameters(DbCommand command, (string name, object value)[] parameters) {
		foreach (var (name, value) in parameters) {
			command.AddWithValue(name, value);
		}
	}

	private async IAsyncEnumerable<ReadResp> ReadStreamForwards(DbCommand command,
		StreamIdentifier streamIdentifier, long start,
		long count, long compatibility, bool resolveLinks, IEventFilter? filter, string partition,
		[EnumeratorCancellation] CancellationToken ct) {
		var streamName = NormalizeRequestStream(streamIdentifier, partition);
		SetSearchPath(command.Connection!, partition);

		using var transaction = BeginReadTransaction(command.Connection!);
		command.Transaction = transaction;

		using var resolveConnection = resolveLinks ? _readConnectionFactory() : null;
		using var resolveCommand = resolveConnection?.CreateCommand();
		if (resolveConnection is not null) {
			SetSearchPath(resolveConnection, partition);
		}

		var (lastVersion, deleted, minVisible, softDeleted) = GetStreamReadState(command, streamName);
		if (deleted) {
			throw RpcExceptions.StreamDeleted(DenormalizeForClient(streamName.OriginalName, partition));
		}

		// Soft-deleted streams read as NotFound regardless of whether their (still physically present) events
		// would otherwise be visible — soft-delete is the soft_deleted flag now, not a $tb=MaxValue floor.
		if (softDeleted) {
			yield return new ReadResp { StreamNotFound = new() { StreamIdentifier = streamIdentifier } };
			yield break;
		}

		var requestedStart = start == -1 ? long.MaxValue : start;
		var effectiveStart = Math.Max(requestedStart, minVisible);

		var (optionalWhereClause, extraParameters) = Filter(filter);
		command.CommandText =
			$"""
			 SELECT m.event_id, m.stream_version, m.position, m.type, m.content_type, m.created_utc, m.data, m.metadata{(resolveLinks ? ResolutionColumns : "")}
			 FROM messages m INNER JOIN streams s ON m.stream_id_internal = s.id_internal
			 {(resolveLinks ? ResolutionJoins : "")}
			 WHERE (s.id = @id AND m.stream_version >= @start){optionalWhereClause}
			 ORDER BY m.stream_version
			 LIMIT @count;
			 """;
		command.AddWithValue("@id", streamName.HashedName);
		command.AddWithValue("@start", effectiveStart);
		command.AddWithValue("@count", count);
		AddFilterParameters(command, extraParameters);

		using var reader = command.ExecuteReaderLogged(_logger);
		command.Parameters.Clear();

		if (!reader.HasRows) {
			if (softDeleted || lastVersion < 0) {
				yield return new ReadResp {
					StreamNotFound = new() { StreamIdentifier = streamIdentifier }
				};
				yield break;
			}

			// Stream exists (Active) but every event is hidden by the visibility floor (e.g. $tb past the end).
			// KurrentDB parity: an empty success — NextEventNumber = lastVersion + 1 and LastStreamPosition =
			// lastVersion — never StreamNotFound (truncation can no longer masquerade as deletion).
			if (compatibility >= 1) {
				if (requestedStart != lastVersion + 1) {
					yield return new ReadResp { FirstStreamPosition = (ulong)(lastVersion + 1) };
				}

				yield return new ReadResp { LastStreamPosition = (ulong)lastVersion };
			}

			yield break;
		}

		if (compatibility >= 1 && requestedStart < minVisible) {
			yield return new ReadResp { FirstStreamPosition = (ulong)minVisible };
		}

		while (reader.Read() && !ct.IsCancellationRequested) {
			var re = ReadRecordedEvent(reader, streamIdentifier, 0);
			if (re.eventType == Constants.EventTypes.LinkTo) {
				re.data = DenormalizeLinkData(re.data, partition);
			}

			yield return resolveLinks && re.eventType == Constants.EventTypes.LinkTo
				? ResolveLinkRow(reader, 8, re, partition, resolveCommand!)
				: ConvertToReadResp(re);

			_activity.Writer.TryWrite(default);
		}

		if (compatibility >= 1) {
			yield return new ReadResp { LastStreamPosition = (ulong)lastVersion };
		}
	}

	private async IAsyncEnumerable<ReadResp> ReadStreamBackwards(DbCommand command,
		StreamIdentifier streamIdentifier, long start,
		long count, long compatibility, bool resolveLinks, IEventFilter? filter, string partition,
		[EnumeratorCancellation] CancellationToken ct) {
		var streamName = NormalizeRequestStream(streamIdentifier, partition);
		SetSearchPath(command.Connection!, partition);

		using var transaction = BeginReadTransaction(command.Connection!);
		command.Transaction = transaction;

		using var resolveConnection = resolveLinks ? _readConnectionFactory() : null;
		using var resolveCommand = resolveConnection?.CreateCommand();
		if (resolveConnection is not null) {
			SetSearchPath(resolveConnection, partition);
		}

		var (lastVersion, deleted, minVisible, softDeleted) = GetStreamReadState(command, streamName);
		if (deleted) {
			throw RpcExceptions.StreamDeleted(DenormalizeForClient(streamName.OriginalName, partition));
		}

		if (softDeleted) {
			yield return new ReadResp { StreamNotFound = new() { StreamIdentifier = streamIdentifier } };
			yield break;
		}

		var (optionalWhereClause, extraParameters) = Filter(filter);
		command.CommandText =
			$"""
			 SELECT m.event_id, m.stream_version, m.position, m.type, m.content_type, m.created_utc, m.data, m.metadata{(resolveLinks ? ResolutionColumns : "")}
			 FROM messages m INNER JOIN streams s ON m.stream_id_internal = s.id_internal
			 {(resolveLinks ? ResolutionJoins : "")}
			 WHERE (s.id = @id AND m.stream_version <= @start AND m.stream_version >= @minVisible){optionalWhereClause}
			 ORDER BY m.stream_version DESC
			 LIMIT @count;
			 """;
		command.AddWithValue("@id", streamName.HashedName);
		command.AddWithValue("@start", start == -1 ? long.MaxValue : start);
		command.AddWithValue("@minVisible", minVisible);
		command.AddWithValue("@count", count);
		AddFilterParameters(command, extraParameters);

		using var reader = command.ExecuteReaderLogged(_logger);
		command.Parameters.Clear();

		if (!reader.HasRows) {
			if (softDeleted || lastVersion < 0) {
				yield return new ReadResp {
					StreamNotFound = new() { StreamIdentifier = streamIdentifier }
				};
				yield break;
			}

			// Active stream, all events hidden by the floor: KurrentDB backward returns an empty success with
			// NextEventNumber = -1, so emit LastStreamPosition only (no FirstStreamPosition).
			if (compatibility >= 1) {
				yield return new ReadResp { LastStreamPosition = (ulong)lastVersion };
			}

			yield break;
		}

		while (reader.Read() && !ct.IsCancellationRequested) {
			var re = ReadRecordedEvent(reader, streamIdentifier, 0);
			if (re.eventType == Constants.EventTypes.LinkTo) {
				re.data = DenormalizeLinkData(re.data, partition);
			}

			yield return resolveLinks && re.eventType == Constants.EventTypes.LinkTo
				? ResolveLinkRow(reader, 8, re, partition, resolveCommand!)
				: ConvertToReadResp(re);

			_activity.Writer.TryWrite(default);
		}

		if (compatibility >= 1) {
			yield return new ReadResp { LastStreamPosition = (ulong)lastVersion };
		}
	}

	private async IAsyncEnumerable<ReadResp> ReadAllForwards(DbCommand command, long start, long count,
		bool resolveLinks, IEventFilter? filter, string partition, [EnumeratorCancellation] CancellationToken ct) {
		// $all is per-shard; it is scoped to the request's partition (public when no header is present).
		SetSearchPath(command.Connection!, partition);

		using var transaction = BeginReadTransaction(command.Connection!);
		command.Transaction = transaction;

		using var resolveConnection = resolveLinks ? _readConnectionFactory() : null;
		using var resolveCommand = resolveConnection?.CreateCommand();
		if (resolveConnection is not null) {
			SetSearchPath(resolveConnection, partition);
		}

		var (optionalWhereClause, extraParameters) = Filter(filter);
		command.CommandText =
			$"""
			 SELECT s.id_original, m.event_id, m.stream_version, m.position, m.type, m.content_type, m.created_utc,
			        m.data, m.metadata{(resolveLinks ? ResolutionColumns : "")}
			 FROM messages m INNER JOIN streams s ON m.stream_id_internal = s.id_internal
			 {(resolveLinks ? ResolutionJoins : "")}
			 WHERE m.position >= @start{optionalWhereClause}
			 ORDER BY m.position
			 LIMIT @count;
			 """;
		command.AddWithValue("@start", start == -1 ? long.MaxValue : start);
		command.AddWithValue("@count", count);
		AddFilterParameters(command, extraParameters);

		using var reader = command.ExecuteReaderLogged(_logger);
		command.Parameters.Clear();

		while (reader.Read() && !ct.IsCancellationRequested) {
			var re = ReadRecordedEvent(reader,
				new StreamIdentifier { StreamName = ByteString.CopyFromUtf8(DenormalizeForClient(reader.GetString(0), partition)) }, 1);
			if (re.eventType == Constants.EventTypes.LinkTo) {
				re.data = DenormalizeLinkData(re.data, partition);
			}

			yield return resolveLinks && re.eventType == Constants.EventTypes.LinkTo
				? ResolveLinkRow(reader, 9, re, partition, resolveCommand!)
				: ConvertToReadResp(re);

			_activity.Writer.TryWrite(default);
		}
	}

	private async IAsyncEnumerable<ReadResp> ReadAllBackwards(DbCommand command, long start, long count,
		bool resolveLinks, IEventFilter? filter, string partition, [EnumeratorCancellation] CancellationToken ct) {
		// $all is per-shard; it is scoped to the request's partition (public when no header is present).
		SetSearchPath(command.Connection!, partition);

		using var transaction = BeginReadTransaction(command.Connection!);
		command.Transaction = transaction;

		using var resolveConnection = resolveLinks ? _readConnectionFactory() : null;
		using var resolveCommand = resolveConnection?.CreateCommand();
		if (resolveConnection is not null) {
			SetSearchPath(resolveConnection, partition);
		}

		var (optionalWhereClause, extraParameters) = Filter(filter);
		command.CommandText =
			$"""
			 SELECT s.id_original, m.event_id, m.stream_version, m.position, m.type, m.content_type, m.created_utc,
			        m.data, m.metadata{(resolveLinks ? ResolutionColumns : "")}
			 FROM messages m INNER JOIN streams s ON m.stream_id_internal = s.id_internal
			 {(resolveLinks ? ResolutionJoins : "")}
			 WHERE m.position <= @start{optionalWhereClause}
			 ORDER BY m.position DESC
			 LIMIT @count;
			 """;
		command.AddWithValue("@start", start == -1 ? long.MaxValue : start);
		command.AddWithValue("@count", count);
		AddFilterParameters(command, extraParameters);

		using var reader = command.ExecuteReaderLogged(_logger);
		command.Parameters.Clear();

		while (reader.Read() && !ct.IsCancellationRequested) {
			var re = ReadRecordedEvent(reader,
				new StreamIdentifier { StreamName = ByteString.CopyFromUtf8(DenormalizeForClient(reader.GetString(0), partition)) }, 1);
			if (re.eventType == Constants.EventTypes.LinkTo) {
				re.data = DenormalizeLinkData(re.data, partition);
			}

			yield return resolveLinks && re.eventType == Constants.EventTypes.LinkTo
				? ResolveLinkRow(reader, 9, re, partition, resolveCommand!)
				: ConvertToReadResp(re);

			_activity.Writer.TryWrite(default);
		}
	}

	private async IAsyncEnumerable<ReadResp> SubscribeToStream(StreamIdentifier streamIdentifier,
		long start, bool resolveLinks,
		IEventFilter? filter, string partition, [EnumeratorCancellation] CancellationToken ct) {
		var caughtUp = false;

		var subscriptionId = Guid.NewGuid();
		using var scope = _logger.BeginScope("SubscriptionId: {SubscriptionId}", subscriptionId);

		var subscriptions = EnsurePartition(partition).Subscriptions;
		using var semaphore = new SemaphoreSlim(0);
		subscriptions.TryAdd(subscriptionId, semaphore);

		try {
			var lookupName = NormalizeRequestStream(streamIdentifier, partition);
			if (start == -1) {
				using var connection = _readConnectionFactory();
				SetSearchPath(connection, partition);
				using var command = connection.CreateCommand();
				command.CommandText = "SELECT version FROM streams WHERE id = @id;";
				command.AddWithValue("@id", lookupName.HashedName);

				start = command.ExecuteScalarLogged(_logger) switch {
					long l => l + 1,
					int i => i + 1,
					_ => 0
				};
			}

			if (_logger.IsEnabled(LogLevel.Trace)) {
				_logger.LogTrace("Subscription confirmed");
			}

			yield return new ReadResp { Confirmation = new() { SubscriptionId = subscriptionId.ToString() } };

			while (true) {
				// Per-cycle read connection. SQLite opens a fresh connection per pass (WAL snapshot
				// avoidance); Postgres reuses one connection per catch-up cycle and releases it before
				// parking, so an idle subscription pins no pooled connection.
				var cycleConnection = _engine.ReusesSubscriptionCycleConnection ? _readConnectionFactory() : null;
				if (cycleConnection is not null) {
					SetSearchPath(cycleConnection, partition);
				}

				try {
					var deliveredAny = false;
					do {
						deliveredAny = false;
						if (!_engine.ReusesSubscriptionCycleConnection) {
							using var connection = _readConnectionFactory();
							using var command = connection.CreateCommand();
							SetSearchPath(connection, partition);
							// Skip the visibility preamble + main scan when the woken stream has no events
							// at/after `start` and is not deleted (the common empty-wake case).
							if (ShouldPollStream(command, lookupName, start)) {
								await foreach (var readResp in ReadStreamForwards(command, streamIdentifier, start,
												   long.MaxValue, 0, resolveLinks, filter, partition, ct)) {
									if (ct.IsCancellationRequested) {
										yield break;
									}

									if (TryAdvanceSubscriptionStream(ref deliveredAny, ref start, readResp)) {
										yield return readResp;
									}
								}
							}
						} else {
							using var command = cycleConnection!.CreateCommand();
							if (ShouldPollStream(command, lookupName, start)) {
								await foreach (var readResp in ReadStreamForwards(command, streamIdentifier, start,
												   long.MaxValue, 0, resolveLinks, filter, partition, ct)) {
									if (ct.IsCancellationRequested) {
										yield break;
									}

									if (TryAdvanceSubscriptionStream(ref deliveredAny, ref start, readResp)) {
										yield return readResp;
									}
								}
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
				} finally {
					cycleConnection?.Dispose();
				}

				await semaphore.WaitAsync(ct);
			}
		} finally {
			subscriptions.TryRemove(subscriptionId, out _);
		}
	}

	private static bool TryAdvanceSubscriptionStream(ref bool deliveredAny, ref long start, ReadResp readResp) {
		switch (readResp.ContentCase) {
			case ReadResp.ContentOneofCase.StreamNotFound:
				return false;
			case ReadResp.ContentOneofCase.Event:
				deliveredAny = true;
				start = (long)(readResp.Event.Link ?? readResp.Event.Event).StreamRevision + 1;
				return true;
			default:
				return true;
		}
	}

	// Used by the $all subscription, scoped to the subscription's partition.
	private long GetMaxLogPosition(string partition, DbCommand? command = null) {
		if (command is not null) {
			return ReadGlobalMaxPosition(command);
		}

		using var connection = _readConnectionFactory();
		SetSearchPath(connection, partition);
		using var localCommand = connection.CreateCommand();
		return ReadGlobalMaxPosition(localCommand);
	}

	private async IAsyncEnumerable<ReadResp> SubscribeToAll(long start, bool resolveLinks,
		IEventFilter? filter, uint checkpointInterval, string partition,
		[EnumeratorCancellation] CancellationToken ct) {
		var caughtUp = false;
		var emitCheckpoints = filter is not null && checkpointInterval > 0;
		long lastCheckpointPosition = -1;

		var subscriptionId = Guid.NewGuid();
		using var scope = _logger.BeginScope("SubscriptionId: {SubscriptionId}", subscriptionId);

		var subscriptions = EnsurePartition(partition).Subscriptions;
		using var waitHandle = new SemaphoreSlim(0);
		subscriptions.TryAdd(subscriptionId, waitHandle);

		try {
			if (start == -1) {
				start = GetMaxLogPosition(partition) + 1;
			}

			if (_logger.IsEnabled(LogLevel.Trace)) {
				_logger.LogTrace("Subscription confirmed");
			}

			yield return new ReadResp { Confirmation = new() { SubscriptionId = subscriptionId.ToString() } };

			while (true) {
				// Per-cycle read connection. SQLite opens a fresh connection per pass (WAL snapshot
				// avoidance); Postgres reuses one connection per catch-up cycle and releases it before
				// parking, so an idle subscription pins no pooled connection.
				var cycleConnection = _engine.ReusesSubscriptionCycleConnection ? _readConnectionFactory() : null;
				try {
					var deliveredAny = false;
					do {
						deliveredAny = false;
						if (!_engine.ReusesSubscriptionCycleConnection) {
							using var connection = _readConnectionFactory();
							using var command = connection.CreateCommand();
							await foreach (var readResp in ReadAllForwards(command, start, long.MaxValue, resolveLinks,
											   filter, partition, ct)) {
								if (ct.IsCancellationRequested) {
									yield break;
								}

								if (readResp.ContentCase == ReadResp.ContentOneofCase.Event) {
									deliveredAny = true;
									start = (long)readResp.Event.CommitPosition + 1;
								}

								yield return readResp;
							}
						} else {
							using var command = cycleConnection!.CreateCommand();
							await foreach (var readResp in ReadAllForwards(command, start, long.MaxValue, resolveLinks,
											   filter, partition, ct)) {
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

					if (emitCheckpoints) {
						var scannedPosition = GetMaxLogPosition(partition);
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
				} finally {
					cycleConnection?.Dispose();
				}

				await waitHandle.WaitAsync(ct);
			}
		} finally {
			subscriptions.TryRemove(subscriptionId, out _);
		}
	}
}
