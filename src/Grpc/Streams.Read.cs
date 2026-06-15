// Copyright (c) Event Store Ltd and/or licensed to Event Store Ltd under one or more agreements.
// Event Store Ltd licenses this file to you under the Event Store License v2 (see LICENSE.md).

using System.Collections.Concurrent;
using Microsoft.Data.Sqlite;
using System.Runtime.CompilerServices;
using System.Runtime.InteropServices;
using System.Security.Cryptography;
using System.Text;
using Google.Protobuf;
using Grpc.Core;
using KurrentDB.Client;
using PowerModels.Persistence.Streams;
using static PowerModels.Persistence.Streams.ReadReq.Types.Options.Types;
using static PowerModels.Persistence.Streams.ReadReq.Types.Options;
using static PowerModels.Persistence.Streams.ReadReq.Types.Options.Types.AllOptions;
using static PowerModels.Persistence.Streams.ReadReq.Types.Options.Types.StreamOptions;
using Uuid = KurrentDB.Client.Uuid;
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

		var enumerable = (streamOptionsCase, countOptionsCase, readDirection) switch {
			(StreamOptionOneofCase.Stream, CountOptionOneofCase.Count, ReadDirection.Forwards) => ReadStreamForwards(
				command,
				options.Stream.StreamIdentifier,
				options.Stream.RevisionOptionCase switch {
					RevisionOptionOneofCase.End => -1,
					RevisionOptionOneofCase.Revision => (long)options.Stream.Revision,
					_ => 0
				}, (long)options.Count,
				filterOptionsCase == FilterOptionOneofCase.Filter ? ConvertToEventFilter(options.Filter) : null, ct),
			(StreamOptionOneofCase.Stream, CountOptionOneofCase.Count, ReadDirection.Backwards) => ReadStreamBackwards(
				command,
				options.Stream.StreamIdentifier,
				options.Stream.RevisionOptionCase switch {
					RevisionOptionOneofCase.End => -1,
					RevisionOptionOneofCase.Revision => (long)options.Stream.Revision,
					_ => 0
				}, (long)options.Count,
				filterOptionsCase == FilterOptionOneofCase.Filter ? ConvertToEventFilter(options.Filter) : null, ct),
			(StreamOptionOneofCase.All, CountOptionOneofCase.Count, ReadDirection.Forwards) => ReadAllForwards(
				command,
				options.All.AllOptionCase switch {
					AllOptionOneofCase.End => -1,
					AllOptionOneofCase.Position => (long)options.All.Position.CommitPosition,
					_ => 0
				}, (long)options.Count,
				filterOptionsCase == FilterOptionOneofCase.Filter ? ConvertToEventFilter(options.Filter) : null, ct),
			(StreamOptionOneofCase.All, CountOptionOneofCase.Count, ReadDirection.Backwards) => ReadAllBackwards(
				command,
				options.All.AllOptionCase switch {
					AllOptionOneofCase.End => -1,
					AllOptionOneofCase.Position => (long)options.All.Position.CommitPosition,
					_ => 0
				}, (long)options.Count,
				filterOptionsCase == FilterOptionOneofCase.Filter ? ConvertToEventFilter(options.Filter) : null, ct),
			(StreamOptionOneofCase.Stream, CountOptionOneofCase.Subscription, ReadDirection.Forwards) =>
				SubscribeToStream(options.Stream.StreamIdentifier,
					options.Stream.RevisionOptionCase switch {
						RevisionOptionOneofCase.End => -1,
						RevisionOptionOneofCase.Revision => (long)options.Stream.Revision,
						_ => 0
					}, filterOptionsCase == FilterOptionOneofCase.Filter ? ConvertToEventFilter(options.Filter) : null,
					ct),
			(StreamOptionOneofCase.All, CountOptionOneofCase.Subscription, ReadDirection.Forwards) => SubscribeToAll(
				options.All.AllOptionCase switch {
					AllOptionOneofCase.End => -1,
					AllOptionOneofCase.Position => (long)options.All.Position.CommitPosition,
					_ => 0
				}, filterOptionsCase == FilterOptionOneofCase.Filter ? ConvertToEventFilter(options.Filter) : null,
				filterOptionsCase == FilterOptionOneofCase.Filter ? options.Filter.CheckpointIntervalMultiplier : 0, ct),
			_ => throw RpcExceptions.InvalidCombination((streamOptionsCase, countOptionsCase, readDirection,
				filterOptionsCase))
		};

		await foreach (var readResp in enumerable.WithCancellation(ct)) {
			yield return readResp;
		}
	}

	private static ReadResp ConvertToReadResp(RecordedEvent re) {
		Span<long> msbLsb = MemoryMarshal.Cast<Uuid, long>(MemoryMarshal.CreateSpan(ref re.eventId, 1));
		return new ReadResp {
			Event = new() {
				CommitPosition = re.position,
				Event = new() {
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
				}
			}
		};
	}

	private readonly record struct StreamName(string OriginalName, string HashedName) {
		public static StreamName Create(ByteString value) =>
			new(value.ToStringUtf8(), BitConverter.ToString(SHA1.HashData(value.Span)));

		public string Category { get; } = OriginalName.Split('-')[^1];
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

	private async IAsyncEnumerable<ReadResp> ReadStreamForwards(SqliteCommand command,
		StreamIdentifier streamIdentifier, long start,
		long count, IEventFilter? filter, [EnumeratorCancellation] CancellationToken ct) {
		var streamName = StreamName.Create(streamIdentifier.StreamName);

		using var transaction = command.Connection!.BeginTransaction(deferred: true);
		command.Transaction = transaction;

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
		command.Parameters.Add(new SqliteParameter("@start", start == -1 ? long.MaxValue : start));
		command.Parameters.Add(new SqliteParameter("@count", count));
		command.Parameters.AddRange(extraParameters);

		using var reader = command.ExecuteReaderLogged(_logger);
		command.Parameters.Clear();

		if (!reader.HasRows) {
			yield return new ReadResp {
				StreamNotFound = new() { StreamIdentifier = streamIdentifier }
			};
			yield break;
		}

		while (reader.Read() && !ct.IsCancellationRequested) {
			yield return ConvertToReadResp((
				streamIdentifier,
				Uuid.FromGuid(new Guid(reader.GetFieldValue<byte[]>(0))),
				(ulong)reader.GetInt64(1),
				(ulong)reader.GetInt64(2),
				reader.GetString(3),
				reader.GetString(4),
				reader.GetDateTime(5),
				(byte[])reader.GetValue(6),
				(byte[])reader.GetValue(7)));

			_activity.Writer.TryWrite(default);
		}
	}

	private async IAsyncEnumerable<ReadResp> ReadStreamBackwards(SqliteCommand command,
		StreamIdentifier streamIdentifier, long start,
		long count, IEventFilter? filter, [EnumeratorCancellation] CancellationToken ct) {
		var streamName = StreamName.Create(streamIdentifier.StreamName);

		using var transaction = command.Connection!.BeginTransaction(deferred: true);
		command.Transaction = transaction;

		var (optionalWhereClause, extraParameters) = Filter(filter);

		// language=SQLite
		command.CommandText =
			$"""
			 SELECT m.event_id, m.stream_version, m.position, m.type, m.content_type, m.created_utc, m.data, m.metadata
			 FROM messages m INNER JOIN streams s ON m.stream_id_internal = s.id_internal
			 WHERE (s.id = @id AND m.stream_version <= @start){optionalWhereClause}
			 ORDER BY stream_version DESC
			 LIMIT @count;
			 """;
		command.Parameters.Add(new SqliteParameter("@id", streamName.HashedName));
		command.Parameters.Add(new SqliteParameter("@start", start == -1 ? long.MaxValue : start));
		command.Parameters.Add(new SqliteParameter("@count", count));
		command.Parameters.AddRange(extraParameters);

		using var reader = command.ExecuteReaderLogged(_logger);
		command.Parameters.Clear();

		if (!reader.HasRows) {
			yield return new ReadResp {
				StreamNotFound = new() { StreamIdentifier = streamIdentifier }
			};
			yield break;
		}

		while (reader.Read() && !ct.IsCancellationRequested) {
			yield return ConvertToReadResp((
				streamIdentifier,
				Uuid.FromGuid(new Guid(reader.GetFieldValue<byte[]>(0))),
				(ulong)reader.GetInt64(1),
				(ulong)reader.GetInt64(2),
				reader.GetString(3),
				reader.GetString(4),
				reader.GetDateTime(5),
				(byte[])reader.GetValue(6),
				(byte[])reader.GetValue(7)));

			_activity.Writer.TryWrite(default);
		}
	}

	private async IAsyncEnumerable<ReadResp> ReadAllForwards(SqliteCommand command, long start, long count,
		IEventFilter? filter, [EnumeratorCancellation] CancellationToken ct) {
		using var transaction = command.Connection!.BeginTransaction(deferred: true);
		command.Transaction = transaction;

		var (optionalWhereClause, extraParameters) = Filter(filter);
		// language=SQLite
		command.CommandText =
			$"""
			 SELECT s.id_original, m.event_id, m.stream_version, m.position, m.type, m.content_type, m.created_utc,
			        m.data, m.metadata
			 FROM messages m INNER JOIN streams s ON m.stream_id_internal = s.id_internal
			 WHERE m.position >= @start AND s.id_original NOT LIKE '$et-%' AND s.id_original NOT LIKE '$ce-%'{optionalWhereClause}
			 ORDER BY m.position
			 LIMIT @count;
			 """;
		command.Parameters.Add(new SqliteParameter("@start", start == -1 ? long.MaxValue : start));
		command.Parameters.Add(new SqliteParameter("@count", count));
		command.Parameters.AddRange(extraParameters);

		using var reader = command.ExecuteReaderLogged(_logger);
		command.Parameters.Clear();

		while (reader.Read() && !ct.IsCancellationRequested) {
			yield return ConvertToReadResp((
				new StreamIdentifier { StreamName = ByteString.CopyFromUtf8(reader.GetString(0)) },
				Uuid.FromGuid(new Guid(reader.GetFieldValue<byte[]>(1))),
				(ulong)reader.GetInt64(2),
				(ulong)reader.GetInt64(3),
				reader.GetString(4),
				reader.GetString(5),
				reader.GetDateTime(6),
				(byte[])reader.GetValue(7),
				(byte[])reader.GetValue(8)));

			_activity.Writer.TryWrite(default);
		}
	}

	private async IAsyncEnumerable<ReadResp> ReadAllBackwards(SqliteCommand command, long start, long count,
		IEventFilter? filter, [EnumeratorCancellation] CancellationToken ct) {
		using var transaction = command.Connection!.BeginTransaction(deferred: true);
		command.Transaction = transaction;

		var (optionalWhereClause, extraParameters) = Filter(filter);
		// language=SQLite
		command.CommandText = $"""
		                       SELECT s.id_internal, m.event_id, m.stream_version, m.position, m.type, m.content_type, m.created_utc,
		                              m.data, m.metadata
		                       FROM messages m INNER JOIN streams s ON m.stream_id_internal = s.id_internal
		                       WHERE m.position <= @start AND s.id_original NOT LIKE '$et-%' AND s.id_original NOT LIKE '$ce-%'{optionalWhereClause}
		                       ORDER BY m.position DESC
		                       LIMIT @count;
		                       """;
		command.Parameters.Add(new SqliteParameter("@start", start == -1 ? long.MaxValue : start));
		command.Parameters.Add(new SqliteParameter("@count", count));
		command.Parameters.AddRange(extraParameters);

		using var reader = command.ExecuteReaderLogged(_logger);
		command.Parameters.Clear();

		while (reader.Read() && !ct.IsCancellationRequested) {
			yield return ConvertToReadResp((
				new StreamIdentifier { StreamName = ByteString.CopyFromUtf8(reader.GetString(0)) },
				Uuid.FromGuid(new Guid(reader.GetFieldValue<byte[]>(1))),
				(ulong)reader.GetInt64(2),
				(ulong)reader.GetInt64(3),
				reader.GetString(4),
				reader.GetString(5),
				reader.GetDateTime(6),
				(byte[])reader.GetValue(7),
				(byte[])reader.GetValue(8)));

			_activity.Writer.TryWrite(default);
		}
	}

	private readonly ConcurrentDictionary<Guid, SemaphoreSlim> _subscriptions = [];

	private async IAsyncEnumerable<ReadResp> SubscribeToStream(StreamIdentifier streamIdentifier,
		long start,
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
			while (true) {
				using (var connection = _readConnectionFactory())
				using (var command = connection.CreateCommand()) {
					await foreach (var readResp in
					               ReadStreamForwards(command, streamIdentifier, start, long.MaxValue, filter, ct)) {
						if (ct.IsCancellationRequested) {
							yield break;
						}

						switch (readResp.ContentCase) {
							case ReadResp.ContentOneofCase.StreamNotFound:
								continue;
							case ReadResp.ContentOneofCase.Event:
								start = (long)readResp.Event.Event.StreamRevision + 1;
								break;
						}

						yield return readResp;
					}
				}

				if (ct.IsCancellationRequested) {
					yield break;
				}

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

	private async IAsyncEnumerable<ReadResp> SubscribeToAll(long start,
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
			while (true) {
				using (var connection = _readConnectionFactory())
				using (var command = connection.CreateCommand()) {
					await foreach (var readResp in ReadAllForwards(command, start, long.MaxValue, filter, ct)) {
						if (ct.IsCancellationRequested) {
							yield break;
						}

						if (readResp.ContentCase == ReadResp.ContentOneofCase.Event) {
							start = (long)readResp.Event.CommitPosition + 1;
						}

						yield return readResp;
					}
				}

				if (ct.IsCancellationRequested) {
					yield break;
				}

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
