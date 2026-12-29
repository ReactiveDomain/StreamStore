using System.Data.Common;
using System.Threading.Channels;
using Google.Protobuf;
using Grpc.Core;
using KurrentDB.Client;
using Microsoft.Data.Sqlite;
using Microsoft.Extensions.Internal;
using Microsoft.Extensions.Logging.Abstractions;
using Npgsql;
using ReactiveDomain.StreamStore.Storage;
using ReactiveDomain.StreamStore.Streams;
using ReactiveDomain.StreamStore.Testing;

namespace ReactiveDomain.StreamStore;

// Drives the Streams gRPC service IN-PROCESS (no Kestrel / HTTP2 / ESDB client), so tests can
// build appends with exact event ids and expected versions and read the results back deterministically
// (no timing). Backs the idempotency cold-path tests; shares the in-process plumbing helpers below
// with in_process_live_subscription_probe.
internal sealed class InProcessStreamsHarness : IDisposable {
	// Event type stamped on every appended message. Reads filter on it to exclude the $et-/$ce- link rows.
	public const string UserEventType = "user-event";

	// Honors the shell's StorageTarget so an in-process test exercises the same backend the suite is
	// configured for. SQLite: a temp database file. Postgres: a unique throwaway database (the harness
	// runs its own Grpc.Streams with its own writer/advisory lock, so it cannot share the shared host's DB).
	private readonly Grpc.StorageBackend _backend = StorageTarget.Backend;
	private readonly FileInfo? _file;
	private readonly string? _adminConnectionString;
	private readonly string? _connectionString;
	private readonly string? _databaseName;

	public Grpc.Streams Streams { get; }

	public string ConnectionString => _connectionString ?? throw new InvalidOperationException("Postgres only.");

	public InProcessStreamsHarness(int headerCacheCapacity = Grpc.StorageOptions.DefaultHeaderCacheCapacity,
		Func<IStorageEngine, IStorageEngine>? decorateEngine = null) {
		decorateEngine ??= engine => engine;
		if (_backend == Grpc.StorageBackend.Postgres) {
			_adminConnectionString = PostgresAdminConnection.Require();
			(_connectionString, _databaseName) =
				PostgresTestDatabase.CreateUniqueAsync(_adminConnectionString).GetAwaiter().GetResult();
			var options = Grpc.StorageOptions.ForPostgres(_connectionString, headerCacheCapacity: headerCacheCapacity);
			Streams = new Grpc.Streams(decorateEngine(options.CreateEngine()), new SystemClock(), NullLogger<Grpc.Streams>.Instance,
				schemaPrefixes: options.SchemaPrefixes, headerCacheCapacity: options.HeaderCacheCapacity);
		} else {
			_file = new FileInfo(Path.GetTempFileName());
			var options = Grpc.StorageOptions.ForSqlite(_file, headerCacheCapacity: headerCacheCapacity);
			Streams = new Grpc.Streams(decorateEngine(options.CreateEngine()), new SystemClock(), NullLogger<Grpc.Streams>.Instance,
				headerCacheCapacity: options.HeaderCacheCapacity);
		}
	}

	public static InProcessStreamsHarness WithProbe(out WriteConnectionProbe probe) {
		WriteConnectionProbe created = null!;
		var harness = new InProcessStreamsHarness(decorateEngine: inner => {
			(var engine, created) = WriteConnectionProbe.Around(inner);
			return engine;
		});
		probe = created;
		return harness;
	}

	// Appends the given event labels to a stream. A label is both the event's deterministic id
	// (MostSignificantBits == LeastSignificantBits == label) and its payload, so re-appending the same
	// label re-sends the same event id — exactly what the idempotency dedupe keys on. expectedVersion
	// follows the gRPC convention: -1 NoStream, -2 Any, -3 StreamExists, >= 0 explicit revision.
	// Returns the AppendResp (Success / WrongExpectedVersion); RpcExceptions are allowed to propagate.
	public Task<AppendResp> AppendAsync(string stream, long expectedVersion, params int[] labels) =>
		AppendAsync(Streams, stream, expectedVersion, labels);

	public async Task<AppendResp> AppendAsync(Grpc.Streams target, string stream, long expectedVersion,
		params int[] labels) {
		var requests = new List<AppendReq> { new() { Options = BuildOptions(stream, expectedVersion) } };

		foreach (var label in labels) {
			requests.Add(new AppendReq {
				ProposedMessage = new AppendReq.Types.ProposedMessage {
					Id = new UUID {
						Structured = new UUID.Types.Structured {
							MostSignificantBits = label,
							LeastSignificantBits = label
						}
					},
					Data = ByteString.CopyFromUtf8($"{{\"v\":{label}}}"),
					CustomMetadata = ByteString.Empty,
					Metadata = {
						{ Constants.Metadata.Type, UserEventType },
						{ Constants.Metadata.ContentType, Constants.Metadata.ContentTypes.ApplicationJson }
					}
				}
			});
		}

		return await target.Append(new ListAsyncStreamReader<AppendReq>(requests),
			new FakeServerCallContext(CancellationToken.None));
	}

	public async Task<DeleteResp> DeleteAsync(string stream, long expectedRevision) {
		var options = new DeleteReq.Types.Options {
			StreamIdentifier = new StreamIdentifier { StreamName = ByteString.CopyFromUtf8(stream) }
		};
		switch (expectedRevision) {
			case -2:
				options.Any = new Empty();
				break;
			case -1:
				options.NoStream = new Empty();
				break;
			default:
				options.Revision = (ulong)expectedRevision;
				break;
		}

		return await Streams.Delete(new DeleteReq { Options = options }, new FakeServerCallContext(CancellationToken.None));
	}

	public async Task TombstoneAsync(string stream, long expectedRevision) {
		var options = new TombstoneReq.Types.Options {
			StreamIdentifier = new StreamIdentifier { StreamName = ByteString.CopyFromUtf8(stream) }
		};
		switch (expectedRevision) {
			case -2:
				options.Any = new Empty();
				break;
			case -1:
				options.NoStream = new Empty();
				break;
			default:
				options.Revision = (ulong)expectedRevision;
				break;
		}

		await Streams.Tombstone(new TombstoneReq { Options = options },
			new FakeServerCallContext(CancellationToken.None));
	}

	public long QueryStreamVersion(string stream) {
		using var connection = OpenData();
		using var command = connection.CreateCommand();
		command.CommandText = "SELECT version FROM streams WHERE id = @id;";
		AddParameter(command, "@id", ComputeStreamNameHash(stream));
		return command.ExecuteScalar() switch {
			long l => l,
			int i => i,
			_ => -1
		};
	}

	public ulong QueryPosition(string stream, long revision) {
		using var connection = OpenData();
		using var command = connection.CreateCommand();
		command.CommandText =
			"""
			SELECT m.position
			FROM messages m INNER JOIN streams s ON m.stream_id_internal = s.id_internal
			WHERE s.id = @id AND m.stream_version = @revision;
			""";
		AddParameter(command, "@id", ComputeStreamNameHash(stream));
		AddParameter(command, "@revision", revision);
		return Convert.ToUInt64(command.ExecuteScalar() ?? throw new InvalidOperationException($"No {revision}@{stream}."));
	}

	public long? QueryStreamVersionByOriginalName(string idOriginal) {
		using var connection = OpenData();
		using var command = connection.CreateCommand();
		command.CommandText = "SELECT version FROM streams WHERE id_original = @id_original LIMIT 1;";
		AddParameter(command, "@id_original", idOriginal);
		return command.ExecuteScalar() switch {
			long l => l,
			int i => i,
			_ => null
		};
	}

	private static void AddParameter(DbCommand command, string name, object value) {
		var parameter = command.CreateParameter();
		parameter.ParameterName = name;
		parameter.Value = value;
		command.Parameters.Add(parameter);
	}

	public static string ComputeStreamNameHash(string stream) =>
		Grpc.Streams.StreamNameHashForTests(stream);

	public bool TryGetHeaderCacheVersion(string originalName, out long version) =>
		Streams.TryGetStreamHeaderCacheForTests(originalName, out version);

	private static AppendReq.Types.Options BuildOptions(string stream, long expectedVersion) {
		var options = new AppendReq.Types.Options {
			StreamIdentifier = new StreamIdentifier { StreamName = ByteString.CopyFromUtf8(stream) }
		};

		switch (expectedVersion) {
			case -1:
				options.NoStream = new Empty();
				break;
			case -2:
				options.Any = new Empty();
				break;
			case -3:
				options.StreamExists = new Empty();
				break;
			default:
				options.Revision = (ulong)expectedVersion;
				break;
		}

		return options;
	}

	// Reads a single stream forwards from the start, returning every delivered event in order. The named
	// stream only ever holds the user events that were appended to it (the $et-/$ce- link rows live in
	// their own index streams), so the result is the user-event sequence.
	public async Task<IReadOnlyList<ReadEventView>> ReadStreamAsync(string stream) {
		var writer = new RecordingServerStreamWriter<ReadResp>();
		var request = new ReadReq {
			Options = new ReadReq.Types.Options {
				Stream = new ReadReq.Types.Options.Types.StreamOptions {
					StreamIdentifier = new StreamIdentifier { StreamName = ByteString.CopyFromUtf8(stream) },
					Start = new Empty()
				},
				Count = long.MaxValue,
				ReadDirection = ReadReq.Types.Options.Types.ReadDirection.Forwards,
				NoFilter = new Empty(),
				UuidOption = new ReadReq.Types.Options.Types.UUIDOption { Structured = new Empty() }
			}
		};

		await Streams.Read(request, writer, new FakeServerCallContext(CancellationToken.None));

		var events = new List<ReadEventView>();
		while (writer.Items.Reader.TryRead(out var resp)) {
			if (resp.ContentCase != ReadResp.ContentOneofCase.Event) {
				continue;
			}

			var recorded = resp.Event.Event;
			events.Add(new ReadEventView(
				recorded.Id.Structured.MostSignificantBits,
				recorded.Id.Structured.LeastSignificantBits,
				recorded.StreamRevision,
				recorded.Metadata[Constants.Metadata.Type],
				recorded.Metadata[Constants.Metadata.ContentType],
				recorded.Data.ToByteArray()));
		}

		return events;
	}

	// Appends a single user-authored $> link event (payload "{revision}@{targetStream}") so tests can drive the
	// custom-link resolution/validation path in-process and then inspect the materialized link_target_position.
	public async Task<AppendResp> AppendLinkAsync(string stream, long expectedVersion, string linkPayload) {
		var requests = new List<AppendReq> {
			new() { Options = BuildOptions(stream, expectedVersion) },
			new AppendReq {
				ProposedMessage = new AppendReq.Types.ProposedMessage {
					Id = NextSyntheticId(),
					Data = ByteString.CopyFromUtf8(linkPayload),
					CustomMetadata = ByteString.Empty,
					Metadata = {
						{ Constants.Metadata.Type, Constants.EventTypes.LinkTo },
						{ Constants.Metadata.ContentType, Constants.Metadata.ContentTypes.ApplicationOctetStream }
					}
				}
			}
		};

		return await Streams.Append(new ListAsyncStreamReader<AppendReq>(requests),
			new FakeServerCallContext(CancellationToken.None));
	}

	// Appends a single raw event with an exact type/content-type/payload, so tests can drive validation paths
	// (e.g. the metastream JSON-object requirement) with arbitrary bodies the label-based AppendAsync can't send.
	public async Task<AppendResp> AppendRawAsync(string stream, long expectedVersion, string eventType,
		string contentType, byte[] data) {
		var requests = new List<AppendReq> {
			new() { Options = BuildOptions(stream, expectedVersion) },
			new AppendReq {
				ProposedMessage = new AppendReq.Types.ProposedMessage {
					Id = NextSyntheticId(),
					Data = ByteString.CopyFrom(data),
					CustomMetadata = ByteString.Empty,
					Metadata = {
						{ Constants.Metadata.Type, eventType },
						{ Constants.Metadata.ContentType, contentType }
					}
				}
			}
		};

		return await Streams.Append(new ListAsyncStreamReader<AppendReq>(requests),
			new FakeServerCallContext(CancellationToken.None));
	}

	// Writes a $metadata event to the stream's metastream ($$<stream>) setting only $tb, so tests can create an
	// Active-but-fully-trimmed stream (every event hidden by the visibility floor) and exercise the empty-success
	// read markers. Goes through the real Append path, so the floor is mirrored onto the streams row as in production.
	public async Task SetTruncateBeforeAsync(string stream, long truncateBefore) {
		var json = $"{{\"{Constants.MetadataKeys.TruncateBefore}\":{truncateBefore}}}";
		var requests = new List<AppendReq> {
			new() { Options = BuildOptions("$$" + stream, -2 /* Any */) },
			new AppendReq {
				ProposedMessage = new AppendReq.Types.ProposedMessage {
					Id = NextSyntheticId(),
					Data = ByteString.CopyFromUtf8(json),
					CustomMetadata = ByteString.Empty,
					Metadata = {
						{ Constants.Metadata.Type, Constants.EventTypes.StreamMetadata },
						{ Constants.Metadata.ContentType, Constants.Metadata.ContentTypes.ApplicationJson }
					}
				}
			}
		};

		await Streams.Append(new ListAsyncStreamReader<AppendReq>(requests),
			new FakeServerCallContext(CancellationToken.None));
	}

	// Drives a raw single-stream read and returns EVERY ReadResp (events AND the FirstStreamPosition /
	// LastStreamPosition / StreamNotFound markers), with Compatibility = 1 so the empty-success markers are emitted.
	// forwards reads from Start; backwards reads from End.
	public async Task<IReadOnlyList<ReadResp>> ReadRawAsync(string stream, bool forwards) {
		var writer = new RecordingServerStreamWriter<ReadResp>();
		var streamOptions = new ReadReq.Types.Options.Types.StreamOptions {
			StreamIdentifier = new StreamIdentifier { StreamName = ByteString.CopyFromUtf8(stream) }
		};
		if (forwards) {
			streamOptions.Start = new Empty();
		} else {
			streamOptions.End = new Empty();
		}

		var request = new ReadReq {
			Options = new ReadReq.Types.Options {
				Stream = streamOptions,
				Count = long.MaxValue,
				ReadDirection = forwards
					? ReadReq.Types.Options.Types.ReadDirection.Forwards
					: ReadReq.Types.Options.Types.ReadDirection.Backwards,
				NoFilter = new Empty(),
				UuidOption = new ReadReq.Types.Options.Types.UUIDOption { Structured = new Empty() },
				ControlOption = new ReadReq.Types.Options.Types.ControlOption { Compatibility = 1 }
			}
		};

		await Streams.Read(request, writer, new FakeServerCallContext(CancellationToken.None));

		var responses = new List<ReadResp>();
		while (writer.Items.Reader.TryRead(out var resp)) {
			responses.Add(resp);
		}

		return responses;
	}

	// The materialized link_target_position of the (single) user $> link event in the given stream, or null if the
	// column was never populated — i.e. the read-time fallback would be needed. Proves the fast-path is taken.
	public long? QueryUserLinkTargetPosition(string stream) {
		using var connection = OpenData();
		using var command = connection.CreateCommand();
		command.CommandText =
			"""
			SELECT m.link_target_position
			FROM messages m INNER JOIN streams s ON m.stream_id_internal = s.id_internal
			WHERE s.id = @id AND m.type = @type
			LIMIT 1;
			""";
		AddParameter(command, "@id", ComputeStreamNameHash(stream));
		AddParameter(command, "@type", Constants.EventTypes.LinkTo);
		return command.ExecuteScalar() switch {
			long l => l,
			int i => i,
			_ => null
		};
	}

	private long _syntheticId = 1_000_000;

	// A unique structured event id for synthetic (non-label) appends, kept well clear of the small integer labels
	// the idempotency tests use so the two never collide.
	private UUID NextSyntheticId() {
		var id = ++_syntheticId;
		return new UUID { Structured = new UUID.Types.Structured { MostSignificantBits = id, LeastSignificantBits = id } };
	}

	// Starts a live stream subscription (From End) in-process. responseBuffer=1 applies backpressure so
	// the server iterator blocks while the test consumer is slow, letting writes pile up mid-delivery.
	public StreamSubscriptionHandle SubscribeToStreamLive(string stream, CancellationToken ct, int responseBuffer = 1) {
		var writer = new BackpressuredRecordingServerStreamWriter<ReadResp>(responseBuffer);

		var request = new ReadReq {
			Options = new ReadReq.Types.Options {
				Stream = new ReadReq.Types.Options.Types.StreamOptions {
					StreamIdentifier = new StreamIdentifier { StreamName = ByteString.CopyFromUtf8(stream) },
					End = new Empty()
				},
				Subscription = new ReadReq.Types.Options.Types.SubscriptionOptions(),
				ReadDirection = ReadReq.Types.Options.Types.ReadDirection.Forwards,
				NoFilter = new Empty(),
				UuidOption = new ReadReq.Types.Options.Types.UUIDOption { Structured = new Empty() }
			}
		};

		var readTask = Streams.Read(request, writer, new FakeServerCallContext(ct));
		return new StreamSubscriptionHandle(writer.Items, readTask, ct);
	}

	// Total row count in the messages table (user events plus the $et-/$ce- link rows).
	public long CountMessages() => ScalarLong("SELECT COUNT(*) FROM messages");

	// Count of messages of a given event type across the whole log. Use Constants.EventTypes.LinkTo
	// ("$>") to count the index link rows written by appends.
	public long CountByType(string type) {
		using var connection = OpenData();
		using var command = connection.CreateCommand();
		command.CommandText = "SELECT COUNT(*) FROM messages WHERE type = @type";
		var parameter = command.CreateParameter();
		parameter.ParameterName = "@type";
		parameter.Value = type;
		command.Parameters.Add(parameter);
		return Convert.ToInt64(command.ExecuteScalar());
	}

	private long ScalarLong(string sql) {
		using var connection = OpenData();
		using var command = connection.CreateCommand();
		command.CommandText = sql;
		return Convert.ToInt64(command.ExecuteScalar());
	}

	// A throwaway connection to the live store for raw assertions. For SQLite, pooling is off so disposing
	// releases the file handle and WAL lets it observe committed writes; for Postgres it is a plain
	// connection to the harness's unique database.
	internal DbConnection OpenData() {
		DbConnection connection = _backend == Grpc.StorageBackend.Postgres
			? new NpgsqlConnection(_connectionString)
			: new SqliteConnection(new SqliteConnectionStringBuilder {
				DataSource = _file!.FullName,
				Pooling = false
			}.ToString());
		connection.Open();
		return connection;
	}

	public void Dispose() {
		// Dispose Streams first: it releases the write connection / advisory lock and the read pool so the
		// underlying store can be torn down.
		Streams.Dispose();

		if (_backend == Grpc.StorageBackend.Postgres) {
			if (_databaseName is not null) {
				NpgsqlConnection.ClearAllPools();
				PostgresTestDatabase.DropAsync(_adminConnectionString!, _databaseName).GetAwaiter().GetResult();
			}

			return;
		}

		// Pooled connections keep file handles alive; clear them so the temp files can be deleted.
		SqliteConnection.ClearAllPools();
		try { _file!.Delete(); } catch { /* best effort */ }
		try { File.Delete(_file!.FullName + "-wal"); } catch { /* best effort */ }
		try { File.Delete(_file!.FullName + "-shm"); } catch { /* best effort */ }
	}
}

// One delivered event from a stream read: the structured id halves (a test appends events whose two
// halves equal the label), the stream revision, the event type and the raw payload bytes.
internal readonly record struct ReadEventView(
	long IdMsb, long IdLsb, ulong Revision, string Type, string ContentType, byte[] Data);

// A live stream subscription driven in-process. A background pump drains the response channel and
// records delivered event ids (the label halves stamped on each append).
internal sealed class StreamSubscriptionHandle {
	private readonly List<long> _labels = [];
	private readonly TaskCompletionSource _caughtUp = new(TaskCreationOptions.RunContinuationsAsynchronously);
	private readonly Task _pump;

	public Task ReadTask { get; }

	public IReadOnlyList<long> DeliveredLabels {
		get {
			lock (_labels) {
				return _labels.ToList();
			}
		}
	}

	public StreamSubscriptionHandle(Channel<ReadResp> responses, Task readTask, CancellationToken ct) {
		ReadTask = readTask;
		_pump = PumpAsync(responses, ct);
	}

	public Task WaitCaughtUpAsync(CancellationToken ct) =>
		_caughtUp.Task.WaitAsync(ct);

	public async Task WaitForEventCountAsync(int count, CancellationToken ct) {
		while (!ct.IsCancellationRequested) {
			lock (_labels) {
				if (_labels.Count >= count) {
					return;
				}
			}

			await Task.Delay(10, ct);
		}

		ct.ThrowIfCancellationRequested();
	}

	private async Task PumpAsync(Channel<ReadResp> responses, CancellationToken ct) {
		try {
			while (await responses.Reader.WaitToReadAsync(ct)) {
				while (responses.Reader.TryRead(out var resp)) {
					switch (resp.ContentCase) {
						case ReadResp.ContentOneofCase.CaughtUp:
							_caughtUp.TrySetResult();
							break;
						case ReadResp.ContentOneofCase.Event:
							lock (_labels) {
								_labels.Add(resp.Event.Event.Id.Structured.MostSignificantBits);
							}

							break;
					}
				}
			}
		} catch (OperationCanceledException) when (ct.IsCancellationRequested) {
			// subscription torn down after assertions
		}
	}

	public async Task DisposeAsync() {
		await _pump;
	}
}

// Captures server-stream writes into a bounded channel so WriteAsync blocks when the test consumer
// falls behind — exercising subscriptions that must drain before sleeping.
internal sealed class BackpressuredRecordingServerStreamWriter<T>(int capacity) : IServerStreamWriter<T> {
	public Channel<T> Items { get; } = Channel.CreateBounded<T>(new BoundedChannelOptions(capacity) {
		FullMode = BoundedChannelFullMode.Wait,
		SingleReader = true,
		SingleWriter = true
	});

	public WriteOptions? WriteOptions { get; set; }

	public Task WriteAsync(T message) => Items.Writer.WriteAsync(message).AsTask();

	public Task WriteAsync(T message, CancellationToken cancellationToken) =>
		Items.Writer.WriteAsync(message, cancellationToken).AsTask();
}

// Minimal IAsyncStreamReader over an in-memory list, so an in-process Append can consume a request
// stream without the gRPC transport.
internal sealed class ListAsyncStreamReader<T>(IEnumerable<T> items) : IAsyncStreamReader<T> {
	private readonly IEnumerator<T> _enumerator = items.GetEnumerator();
	public T Current => _enumerator.Current;
	public Task<bool> MoveNext(CancellationToken cancellationToken) => Task.FromResult(_enumerator.MoveNext());
}

// Captures everything an in-process server-stream call writes into an unbounded channel the test drains.
internal sealed class RecordingServerStreamWriter<T> : IServerStreamWriter<T> {
	public Channel<T> Items { get; } = Channel.CreateUnbounded<T>();
	public WriteOptions? WriteOptions { get; set; }

	public Task WriteAsync(T message) {
		Items.Writer.TryWrite(message);
		return Task.CompletedTask;
	}

	public Task WriteAsync(T message, CancellationToken cancellationToken) {
		cancellationToken.ThrowIfCancellationRequested();
		Items.Writer.TryWrite(message);
		return Task.CompletedTask;
	}
}

// Bare ServerCallContext carrying only a cancellation token; enough for the in-process Append/Read paths.
internal sealed class FakeServerCallContext(CancellationToken cancellationToken) : ServerCallContext {
	protected override string MethodCore => string.Empty;
	protected override string HostCore => string.Empty;
	protected override string PeerCore => string.Empty;
	protected override DateTime DeadlineCore => DateTime.MaxValue;
	protected override Metadata RequestHeadersCore { get; } = new();
	protected override CancellationToken CancellationTokenCore => cancellationToken;
	protected override Metadata ResponseTrailersCore { get; } = new();
	protected override Status StatusCore { get; set; }
	protected override WriteOptions? WriteOptionsCore { get; set; }
	protected override AuthContext AuthContextCore { get; } = new(string.Empty, new());

	protected override ContextPropagationToken CreatePropagationTokenCore(ContextPropagationOptions? options) =>
		throw new NotSupportedException();

	protected override Task WriteResponseHeadersAsyncCore(Metadata responseHeaders) => Task.CompletedTask;
}
