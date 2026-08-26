using System.Collections.Concurrent;
using System.Data;
using System.Data.Common;
using System.Threading.Channels;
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
	private readonly Func<DbConnection> _readConnectionFactory;

	// Each partition (schema) has its own writer; reads/writes route to one by the `streamstore-partition` header.
	// `public` (+ any STREAMSTORE_PG_SCHEMAS pre-seeds) is provisioned at startup, the rest lazily by EnsurePartition.
	private readonly Func<string, DbConnection> _writeConnectionFactory;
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

		_writeConnectionFactory = schema => engine.CreateWriteConnection(schema);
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
		var lockKey = _engine.ComputeWriterLockKey(schema);
		DbConnection? lifetimeLockConnection = null;
		long initialPosition;
		if (lockKey is { } key) {
			lifetimeLockConnection = OpenWriteConnection(schema, acquireLock: key, provisionSchema: true);
			using var command = lifetimeLockConnection.CreateCommand();
			initialPosition = ReadGlobalMaxPosition(command);
		} else {
			using var connection = OpenWriteConnection(schema, acquireLock: null, provisionSchema: true);
			using var command = connection.CreateCommand();
			initialPosition = ReadGlobalMaxPosition(command);
		}

		var writer = new PartitionWriter(this, schema, initialPosition,
			_headerCacheCapacity, _cts.Token, lifetimeLockConnection);
		writer.Start();
		return writer;
	}

	private DbConnection OpenWriteConnection(string schema, long? acquireLock, bool provisionSchema = false) {
		var connection = _writeConnectionFactory(schema);
		connection.Open();
		_engine.PreparePartitionConnection(connection, schema);
		if (provisionSchema) {
			_engine.ProvisionPartition(connection, schema, _logger);
		}

		if (acquireLock is { } key) {
			_engine.AcquireWriterLock(connection, key, schema, _logger);
		}

		return new WriteConnectionLease(connection, _engine, _logger, acquireLock);
	}

	private void ProcessWriteMessage(PartitionWriter writer, WriteMessage message) {
		try {
			switch (message) {
				case WriteMessage.Append(var streamName, var expectedVersion, var events, var responseTcs):
					try {
						responseTcs.TrySetResult(AppendToStreamInternal(writer, streamName, expectedVersion, events));
					} catch (Exception ex) {
						_logger.LogError(ex, "Could not append to stream {streamName}", streamName);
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
						responseTcs.TrySetException(ex);
					}

					break;
				case WriteMessage.Tombstone(var streamName, var expectedVersion, var responseTcs):
					try {
						responseTcs.TrySetResult(TombstoneStreamInternal(writer, streamName, expectedVersion));
					} catch (Exception ex) {
						_logger.LogError(ex, "Could not tombstone stream {streamName}", streamName);
						responseTcs.TrySetException(ex);
					}

					break;
				case WriteMessage.TakeBackup(var backupFile, var responseTcs):
					try {
						TakeBackupInternal(backupFile);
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
						responseTcs.SetException(ex);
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

	private void SignalActivity() => _activity.Writer.TryWrite(default);

	private async Task ActivityLoop() {
		await foreach (var _ in _activity.Reader.ReadAllAsync(_cts.Token)) {
			OnActivity?.Invoke(this, EventArgs.Empty);
		}
	}

	public bool HealthCheck() {
		using var connection = _readConnectionFactory();
		using var command = connection.CreateCommand();
		command.CommandText = "SELECT 1";

		try {
			command.ExecuteScalarLogged(_logger);
		} catch (Exception) {
			return false;
		}

		return true;
	}

	private abstract record WriteMessage {
		public record Append(
			StreamName StreamName,
			long ExpectedVersion,
			List<(Uuid eventId, string eventType, string contentType, byte[] data, byte[] metadata)> Events,
			TaskCompletionSource<AppendResp> ResponseTcs) : WriteMessage;

		public record Delete(
			StreamName StreamName,
			long ExpectedVersion,
			TaskCompletionSource<DeleteResp> ResponseTcs) : WriteMessage;

		public record Tombstone(
			StreamName StreamName,
			long ExpectedVersion,
			TaskCompletionSource<TombstoneResp> ResponseTcs) : WriteMessage;

		public record TakeBackup(FileInfo BackupFile, TaskCompletionSource ResponseTcs) : WriteMessage;

		public record StopAcceptingWrites(TaskCompletionSource ResponseTcs) : WriteMessage;

		public record Scavenge(TaskCompletionSource<ScavengeReport> ResponseTcs) : WriteMessage;
	}

	public void Dispose() {
		foreach (var writer in _writers.Values) {
			writer.Dispose();
		}

		_engine.Dispose();
		_cts.Cancel();
		_cts.Dispose();
	}

	private sealed class WriteConnectionLease(DbConnection inner, IStorageEngine engine, ILogger logger, long? lockKey) : DbConnection {
		internal DbConnection InnerConnection => inner;

		protected override void Dispose(bool disposing) {
			if (lockKey is { } key && inner.State == ConnectionState.Open) {
				try {
					engine.ReleaseWriterLock(inner, key, logger);
				} catch (Exception ex) {
					logger.LogWarning(ex, "Failed to release writer advisory lock.");
				}
			}

			inner.Dispose();
			base.Dispose(disposing);
		}

		protected override DbTransaction BeginDbTransaction(IsolationLevel isolationLevel) => inner.BeginTransaction(isolationLevel);
		public override void ChangeDatabase(string databaseName) => inner.ChangeDatabase(databaseName);
		public override void Close() => inner.Close();
		public override void Open() => inner.Open();
		public override string ConnectionString { get => inner.ConnectionString; set => inner.ConnectionString = value; }
		public override string Database => inner.Database;
		public override ConnectionState State => inner.State;
		public override string DataSource => inner.DataSource;
		public override string ServerVersion => inner.ServerVersion;
		protected override DbCommand CreateDbCommand() => inner.CreateCommand();
	}
}
