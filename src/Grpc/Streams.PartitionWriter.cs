using System.Collections.Concurrent;
using System.Data;
using System.Data.Common;
using System.Threading.Channels;

// ReSharper disable once CheckNamespace
namespace PowerModels.Persistence.Grpc;

partial class Streams {
	// One independent writer per schema (partition). Owns a write connection pinned to its schema for life, a serial
	// write loop, its own stream-header cache and position counter, and the subscriptions to wake. Writers for
	// different schemas run concurrently; within a schema the single loop preserves ordering (position primary key /
	// expected-version). On Postgres each writer holds a schema-keyed advisory lock; SQLite has a single writer.
	private sealed class PartitionWriter : IDisposable {
		private readonly Streams _owner;
		private readonly long? _lockKey;
		private readonly CancellationToken _ct;

		private readonly Channel<WriteMessage> _writes = Channel.CreateBounded<WriteMessage>(
			new BoundedChannelOptions(1) {
				SingleReader = true,
				SingleWriter = false,
				AllowSynchronousContinuations = true,
				FullMode = BoundedChannelFullMode.Wait
			});

		public string Schema { get; }
		public DbConnection Connection { get; }
		public long NextPosition { get; set; }
		public Dictionary<string, StreamHeaderCacheEntry> HeaderCache { get; } = new();
		public ConcurrentDictionary<Guid, SemaphoreSlim> Subscriptions { get; } = new();

		public PartitionWriter(Streams owner, string schema, DbConnection connection, long? lockKey,
			long initialPosition, CancellationToken ct) {
			_owner = owner;
			Schema = schema;
			Connection = connection;
			_lockKey = lockKey;
			NextPosition = initialPosition;
			_ct = ct;
		}

		public void Start() => _ = RunLoop();

		public ValueTask Enqueue(WriteMessage message) => _writes.Writer.WriteAsync(message, _ct);

		private async Task RunLoop() {
			await foreach (var message in _writes.Reader.ReadAllAsync(_ct)) {
				_owner.ProcessWriteMessage(this, message);
				_owner.SignalActivity();
				WakeSubscriptions();
			}
		}

		// After each committed write, wake every subscription on this schema so it polls the new tail. Subscriptions
		// to other schemas are owned by other writers and are not disturbed.
		private void WakeSubscriptions() {
			foreach (var subscription in Subscriptions) {
				try {
					subscription.Value.Release();
				} catch (ObjectDisposedException) {
					Subscriptions.TryRemove(subscription.Key, out _);
				} catch (SemaphoreFullException) {
					// Wake already pending for this subscription.
				}
			}
		}

		public DbTransaction BeginWriteTransaction() =>
			_owner._backend == StorageBackend.Postgres
				? Connection.BeginTransaction(IsolationLevel.ReadCommitted)
				: Connection.BeginTransaction(IsolationLevel.Serializable);

		public bool TryGetHeader(string hash, out StreamHeaderCacheEntry entry) =>
			HeaderCache.TryGetValue(hash, out entry);

		public void PutHeader(string hash, StreamHeaderCacheEntry entry) => HeaderCache[hash] = entry;

		public void RemoveHeader(string hash) => HeaderCache.Remove(hash);

		public Dictionary<string, StreamHeaderCacheEntry> SnapshotHeaders() => new(HeaderCache);

		public void RestoreHeaders(Dictionary<string, StreamHeaderCacheEntry> snapshot) {
			HeaderCache.Clear();
			foreach (var (key, entry) in snapshot) {
				HeaderCache[key] = entry;
			}
		}

		public void Dispose() {
			_writes.Writer.TryComplete();

			if (_lockKey is { } key && _owner._backend == StorageBackend.Postgres
			                        && Connection.State == ConnectionState.Open) {
				try {
					using var command = Connection.CreateCommand();
					command.CommandText = "SELECT pg_advisory_unlock(@key);";
					command.AddWithValue("@key", key);
					command.ExecuteNonQueryLogged(_owner._logger);
				} catch (Exception ex) {
					_owner._logger.LogWarning(ex,
						"Failed to release Postgres writer advisory lock for schema {schema}.", Schema);
				}
			}

			Connection.Close();
			Connection.Dispose();
		}
	}
}
