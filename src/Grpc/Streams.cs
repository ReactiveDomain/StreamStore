using System.Collections.Concurrent;
using System.Data.Common;
using System.Text.RegularExpressions;
using System.Threading.Channels;
using KurrentDB.Client;
using Microsoft.Data.Sqlite;
using Microsoft.Extensions.Internal;
using Npgsql;
using ReactiveDomain.StreamStore.Streams;

// ReSharper disable once CheckNamespace
namespace ReactiveDomain.StreamStore.Grpc;

public partial class Streams : ReactiveDomain.StreamStore.Streams.Streams.StreamsBase, IDisposable {
	private const string EventTypeNamespace = "3A7AA7B9-8DD8-4E30-B7FF-D48119160A74";
	private const string CategoryNamespace = "B1F3E8C7-9F2B-4C1A-9C0B-5D2E6F8A9C3D";
	private const string StreamsIndexNamespace = "C2E4F1A8-3B6D-4E2F-A1C9-7D8E0F2A4B6C";

	private readonly StorageBackend _backend;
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

	public Streams(FileInfo databaseFile, ISystemClock systemClock, ILogger<Streams> logger,
		int maxAppendSize = 16 * 1024 * 1024,
		int maxEventSize = 1024 * 1024)
		: this(StorageOptions.ForSqlite(databaseFile), systemClock, logger, maxAppendSize, maxEventSize) {
	}

	public Streams(StorageOptions storage, ISystemClock systemClock, ILogger<Streams> logger,
		int maxAppendSize = 16 * 1024 * 1024,
		int maxEventSize = 1024 * 1024) {
		_logger = logger;
		_systemClock = systemClock;
		_maxAppendSize = maxAppendSize;
		_maxEventSize = maxEventSize;
		_backend = storage.Backend;
		_headerCacheCapacity = storage.HeaderCacheCapacity;

		switch (storage.Backend) {
			case StorageBackend.Sqlite: {
				var databaseFile = storage.DatabaseFile
				                   ?? throw new ArgumentException("SQLite storage requires a database file.",
					                   nameof(storage));
				var writeConnectionString = new SqliteConnectionStringBuilder {
					DataSource = databaseFile.FullName,
					Mode = SqliteOpenMode.ReadWriteCreate,
					Pooling = false
				}.ToString();

				var readConnectionString = new SqliteConnectionStringBuilder {
					DataSource = databaseFile.FullName,
					Mode = SqliteOpenMode.ReadWrite,
					Pooling = true
				}.ToString();

				_writeConnectionFactory = _ => new SqliteConnection(writeConnectionString);
				_readConnectionFactory = CreateSqliteReadConnectionFactory(readConnectionString);
				break;
			}
			case StorageBackend.Postgres: {
				var connectionString = storage.ConnectionString
				                       ?? throw new ArgumentException("Postgres storage requires a connection string.",
					                       nameof(storage));
				var builder = new NpgsqlConnectionStringBuilder(connectionString) {
					Pooling = false
				};
				_postgresDataSource = NpgsqlDataSource.Create(connectionString);
				_writeConnectionFactory = _ => new NpgsqlConnection(builder.ConnectionString);
				_readConnectionFactory = () => _postgresDataSource.OpenConnection();
				foreach (var prefix in storage.SchemaPrefixes ?? []) {
					_schemaPrefixes.Add(ValidateSchemaPrefix(prefix));
				}

				break;
			}
			default:
				throw new ArgumentOutOfRangeException(nameof(storage), storage.Backend, "Unsupported storage backend.");
		}

		// Provision the default writer plus any configured pre-seeds up front; everything else is created on demand.
		EnsurePartition(PublicSchema);
		foreach (var prefix in _schemaPrefixes) {
			EnsurePartition(prefix);
		}

		_ = ActivityLoop();
	}

	private PartitionWriter PublicWriter => _writers[PublicSchema];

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
		var connection = _writeConnectionFactory(schema);
		connection.Open();

		long initialPosition = 0;
		long? lockKey = null;

		if (_backend == StorageBackend.Postgres) {
			SetSearchPath(connection, schema);
			ProvisionPostgresSchema(connection, schema);
			lockKey = PartitionWriterLockKey(schema);
			AcquirePartitionLock(connection, lockKey.Value, schema);
			using var command = connection.CreateCommand();
			initialPosition = ReadGlobalMaxPosition(command);
		} else {
			InitializeSqliteSchema(connection);
		}

		var writer = new PartitionWriter(this, schema, connection, lockKey, initialPosition,
			_headerCacheCapacity, _cts.Token);
		writer.Start();
		return writer;
	}

	private static Func<DbConnection> CreateSqliteReadConnectionFactory(string readConnectionString) => () => {
		var connection = new SqliteConnection(readConnectionString);
		connection.Open();
		connection.CreateFunction<string, string, bool>("regexp",
			(pattern, input) => input is not null && pattern is not null && SqliteRegexCache.Get(pattern).IsMatch(input));
		return connection;
	};

	// The SQLite REGEXP scalar function fires once per scanned row, so compiling the pattern inside it (the prior
	// behavior) recompiled the regex for every row of a regex-filtered read. Cache compiled regexes in a bounded
	// LRU shared across all read connections: hot patterns stay compiled, the cap bounds memory, and a pattern
	// past the cap evicts the coldest entry rather than running uncompiled-per-row.
	private const int SqliteRegexCacheCap = 256;

	private static readonly RegexLruCache SqliteRegexCache = new(SqliteRegexCacheCap);

	// Bounded, thread-safe LRU of compiled regexes. Shared statically across read connections (the REGEXP
	// function fires concurrently from different reads), so unlike the per-writer LruHeaderCache it locks. The
	// expensive Regex compile runs outside the lock; the lock only guards the O(1) dictionary/list bookkeeping.
	private sealed class RegexLruCache(int capacity) {
		private readonly int _capacity = Math.Max(1, capacity);

		private readonly Dictionary<string, LinkedListNode<KeyValuePair<string, Regex>>> _map = new();
		private readonly LinkedList<KeyValuePair<string, Regex>> _order = new();
		private readonly object _gate = new();

		public Regex Get(string pattern) {
			lock (_gate) {
				if (_map.TryGetValue(pattern, out var hit)) {
					_order.Remove(hit);
					_order.AddFirst(hit);
					return hit.Value.Value;
				}
			}

			// Compile outside the lock — compilation is the costly part and must not serialize concurrent reads.
			var regex = new Regex(pattern, RegexOptions.Compiled);

			lock (_gate) {
				// Another read may have compiled the same pattern while we were unlocked; prefer the cached one.
				if (_map.TryGetValue(pattern, out var raced)) {
					_order.Remove(raced);
					_order.AddFirst(raced);
					return raced.Value.Value;
				}

				var node = _order.AddFirst(new KeyValuePair<string, Regex>(pattern, regex));
				_map[pattern] = node;

				if (_map.Count > _capacity) {
					var lru = _order.Last!;
					_order.RemoveLast();
					_map.Remove(lru.Value.Key);
				}

				return regex;
			}
		}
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
						// same id twice in one batch), both surface as WrongExpectedVersion. On Postgres these are
						// distinct named constraints; on SQLite both are the generic unique violation. Either way a
						// raw provider exception must not cross the gRPC edge.
						if (IsStreamVersionConstraintViolation(ex) || IsStreamEventIdConstraintViolation(ex)) {
							responseTcs.TrySetException(RpcExceptions.WrongExpectedVersion("append",
								streamName.ToString(), expectedVersion));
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
		using var command = PublicWriter.Connection.CreateCommand();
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
	}

	public void Dispose() {
		foreach (var writer in _writers.Values) {
			writer.Dispose();
		}

		_postgresDataSource?.Dispose();
		_cts.Cancel();
		_cts.Dispose();
	}
}
