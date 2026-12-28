using System.Collections.Concurrent;
using System.Data.Common;
using System.Diagnostics;
using System.Threading.Channels;
using Grpc.Core;
using KurrentDB.Client;
using Microsoft.Extensions.Internal;
using ReactiveDomain.StreamStore.Storage;
using ReactiveDomain.StreamStore.Streams;

// ReSharper disable once CheckNamespace
namespace ReactiveDomain.StreamStore.Grpc;

public partial class Streams : ReactiveDomain.StreamStore.Streams.Streams.StreamsBase, IDisposable {
	private const string EventTypeNamespace = "3A7AA7B9-8DD8-4E30-B7FF-D48119160A74";
	private const string CategoryNamespace = "B1F3E8C7-9F2B-4C1A-9C0B-5D2E6F8A9C3D";
	private const string StreamsIndexNamespace = "C2E4F1A8-3B6D-4E2F-A1C9-7D8E0F2A4B6C";

	private readonly IStorageEngine _engine;
	private readonly int _headerCacheCapacity;
	private readonly ILogger<Streams> _logger;
	private readonly ISystemClock _systemClock;
	private readonly int _maxAppendSize;
	private readonly int _maxEventSize;
	private readonly CancellationTokenSource _cts = new();
	private int _disposed;
	private static readonly TimeSpan WriterStopTimeout = TimeSpan.FromSeconds(5);
	private readonly Func<DbConnection> _readConnectionFactory;

	// Each partition (schema) has its own writer; reads/writes route to one by the `streamstore-partition` header.
	// `public` (+ any STREAMSTORE_PG_SCHEMAS pre-seeds) is provisioned at startup, the rest lazily by EnsurePartition.
	private readonly ConcurrentDictionary<string, PartitionWriter> _writers = new();
	private readonly object _provisionLock = new();

	private readonly DeterministicGuidGenerator _eventTypeDeterministicGuidGenerator =
		new(Guid.Parse(EventTypeNamespace));

	private readonly DeterministicGuidGenerator _categoryDeterministicGuidGenerator = new
		(Guid.Parse(CategoryNamespace));

	private readonly DeterministicGuidGenerator _streamsIndexDeterministicGuidGenerator =
		new(Guid.Parse(StreamsIndexNamespace));

	public event EventHandler? OnActivity;

	private readonly Channel<Unit> _activity = Channel.CreateBounded<Unit>(new BoundedChannelOptions(1) {
		SingleReader = true,
		SingleWriter = false,
		FullMode = BoundedChannelFullMode.DropNewest
	});

	public Streams(IStorageEngine engine, ISystemClock systemClock, ILogger<Streams> logger,
		IReadOnlyList<string>? schemaPrefixes = null,
		int headerCacheCapacity = 100_000,
		int maxAppendSize = 16 * 1024 * 1024,
		int maxEventSize = 1024 * 1024,
		string? fixedPartition = null) {
		_logger = logger;
		_systemClock = systemClock;
		_maxAppendSize = maxAppendSize;
		_maxEventSize = maxEventSize;
		_engine = engine;
		_headerCacheCapacity = headerCacheCapacity;

		if (fixedPartition is not null) {
			if (engine.SupportsPartitions) {
				throw new ArgumentException(
					"A fixed partition applies only to engines without native partition support; partitioned engines select the schema per request.",
					nameof(fixedPartition));
			}

			_fixedPartition = ValidatePartitionIdentifier(fixedPartition);
		}

		_readConnectionFactory = () => engine.OpenReadConnection();

		if (engine.SupportsPartitions) {
			foreach (var prefix in schemaPrefixes ?? []) {
				_schemaPrefixes.Add(ValidateSchemaPrefix(prefix));
			}
		}

		// Provision the default writer plus any configured pre-seeds up front; everything else is created on demand.
		EnsurePartition(DefaultSchema);
		foreach (var prefix in _schemaPrefixes) {
			EnsurePartition(prefix);
		}

		_ = ActivityLoop();
	}

	private PartitionWriter DefaultWriter => _writers[DefaultSchema];

	// Idempotent provisioning entry point used by both reads and writes. Builds the schema's objects and its writer
	// once; concurrent first-touches of the same new partition race into a single creation.
	private PartitionWriter EnsurePartition(string schema) {
		if (_writers.TryGetValue(schema, out var existing)) {
			return existing;
		}

		lock (_provisionLock) {
			if (_writers.TryGetValue(schema, out existing)) {
				return existing;
			}

			var writer = CreateWriter(schema);
			_writers[schema] = writer;
			return writer;
		}
	}

	private PartitionWriter CreateWriter(string schema) {
		var writer = new PartitionWriter(this, schema, _headerCacheCapacity, _cts.Token);
		writer.Provision();
		writer.Start();
		return writer;
	}

	private void ProcessWriteMessage(PartitionWriter writer, WriteMessage message) {
		try {
			switch (message) {
				case WriteMessage.Append(var streamName, var expectedVersion, var events, var responseTcs):
					try {
						responseTcs.TrySetResult(AppendToStreamInternal(writer, streamName, expectedVersion, events));
					} catch (Exception ex) {
						_logger.LogError(ex, "Could not append to stream {streamName}", streamName);
						if (ConnectionLost(writer, ex) is { } lost) {
							responseTcs.TrySetException(lost);
							break;
						}

						// A version conflict, or an event-id conflict that survived the idempotency retry (e.g. the
						// same id twice in one batch), both surface as WrongExpectedVersion — on both engines these
						// are now discriminated to the specific constraint that fired.
						if (IsStreamVersionConstraintViolation(ex) || IsStreamEventIdConstraintViolation(ex)) {
							responseTcs.TrySetException(RpcExceptions.WrongExpectedVersion("append",
								streamName.ToString(), expectedVersion));
						} else if (ex is DbException) {
							// Every OTHER store-level rejection (CHECK, NOT NULL, foreign key, the position primary
							// key, or any provider fault) is emphatically NOT a version conflict: reporting it as one
							// tells the client to reload and retry a write that will never succeed. Surface it as
							// itself — but wrapped, because a raw provider exception must not cross the gRPC edge.
							responseTcs.TrySetException(
								RpcExceptions.WriteRejected("append", streamName.ToString(), ex.Message));
						} else {
							responseTcs.TrySetException(ex);
						}
					}

					break;
				case WriteMessage.Delete(var streamName, var expectedVersion, var responseTcs):
					try {
						responseTcs.TrySetResult(DeleteStreamInternal(writer, streamName, expectedVersion));
					} catch (Exception ex) {
						_logger.LogError(ex, "Could not delete stream {streamName}", streamName);
						responseTcs.TrySetException(ConnectionLost(writer, ex) ?? ex);
					}

					break;
				case WriteMessage.Tombstone(var streamName, var expectedVersion, var responseTcs):
					try {
						responseTcs.TrySetResult(TombstoneStreamInternal(writer, streamName, expectedVersion));
					} catch (Exception ex) {
						_logger.LogError(ex, "Could not tombstone stream {streamName}", streamName);
						responseTcs.TrySetException(ConnectionLost(writer, ex) ?? ex);
					}

					break;
				case WriteMessage.TakeBackup(var backupFile, var responseTcs):
					try {
						_engine.Backup(writer.Connection, backupFile, _logger);
						responseTcs.SetResult();
					} catch (Exception ex) {
						_logger.LogError(ex, "Could not take backup to file {backupFile}", backupFile.FullName);
						responseTcs.SetException(ex);
					}

					break;
				case WriteMessage.StopAcceptingWrites(var responseTcs):
					StopAcceptingWritesInternal();
					responseTcs.SetResult();
					break;
				case WriteMessage.Scavenge(var responseTcs):
					try {
						responseTcs.SetResult(ScavengeInternal(writer));
					} catch (Exception ex) {
						_logger.LogError(ex, "Could not scavenge partition {schema}", writer.Schema);
						responseTcs.SetException(ConnectionLost(writer, ex) ?? ex);
					}

					break;
				default:
					throw new InvalidOperationException($"Unknown message type: {message.GetType()}");
			}
		} catch (Exception ex) {
			_logger.LogError(ex, "Error processing write message");
			throw;
		}
	}

	// A failure that took the connection down says nothing about the write itself, so it is reported as retryable
	// rather than as a rejection. A connection that is still open means the store did answer.
	private static RpcException? ConnectionLost(PartitionWriter writer, Exception ex) =>
		ex is not RpcException && writer.LostConnection
			? RpcExceptions.WriterConnectionLost(writer.Schema, ex.Message)
			: null;

	private void SignalActivity() => _activity.Writer.TryWrite(default);

	private async Task ActivityLoop() {
		await foreach (var _ in _activity.Reader.ReadAllAsync(_cts.Token)) {
			OnActivity?.Invoke(this, EventArgs.Empty);
		}
	}

	public bool HealthCheck() {
		try {
			using var connection = _readConnectionFactory();
			using var command = connection.CreateCommand();
			command.CommandText = "SELECT 1";
			command.ExecuteScalarLogged(_logger);
		} catch (Exception) {
			return false;
		}

		return true;
	}

	// ResponseTcs must run continuations asynchronously: a caller resumed on the write loop could dispose the store,
	// and Dispose waits for that loop.
	private abstract record WriteMessage {
		public long EnqueuedAt { get; set; }

		// No effect once the request has been answered.
		public abstract void Fail(Exception exception);

		public record Append(
			StreamName StreamName,
			long ExpectedVersion,
			List<(Uuid eventId, string eventType, string contentType, byte[] data, byte[] metadata)> Events,
			TaskCompletionSource<AppendResp> ResponseTcs) : WriteMessage {
			public override void Fail(Exception exception) => ResponseTcs.TrySetException(exception);
		}

		public record Delete(
			StreamName StreamName,
			long ExpectedVersion,
			TaskCompletionSource<DeleteResp> ResponseTcs) : WriteMessage {
			public override void Fail(Exception exception) => ResponseTcs.TrySetException(exception);
		}

		public record Tombstone(
			StreamName StreamName,
			long ExpectedVersion,
			TaskCompletionSource<TombstoneResp> ResponseTcs) : WriteMessage {
			public override void Fail(Exception exception) => ResponseTcs.TrySetException(exception);
		}

		public record TakeBackup(FileInfo BackupFile, TaskCompletionSource ResponseTcs) : WriteMessage {
			public override void Fail(Exception exception) => ResponseTcs.TrySetException(exception);
		}

		public record StopAcceptingWrites(TaskCompletionSource ResponseTcs) : WriteMessage {
			public override void Fail(Exception exception) => ResponseTcs.TrySetException(exception);
		}

		public record Scavenge(TaskCompletionSource<ScavengeReport> ResponseTcs) : WriteMessage {
			public override void Fail(Exception exception) => ResponseTcs.TrySetException(exception);
		}
	}

	public void Dispose() {
		if (Interlocked.Exchange(ref _disposed, 1) == 1) {
			return;
		}

		// Stopped together and then awaited against one deadline, so shutdown time does not grow with the partitions.
		var writers = _writers.Values.ToArray();
		foreach (var writer in writers) {
			writer.Stop();
		}

		var stopping = Stopwatch.StartNew();
		foreach (var writer in writers) {
			var remaining = WriterStopTimeout - stopping.Elapsed;
			writer.WaitForStop(remaining > TimeSpan.Zero ? remaining : TimeSpan.Zero);
		}

		_engine.Dispose();
		_cts.Cancel();
		_cts.Dispose();
	}
}
