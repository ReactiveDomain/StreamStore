using System.Collections.Concurrent;
using System.Data;
using System.Data.Common;
using System.Threading.Channels;

// ReSharper disable once CheckNamespace
namespace ReactiveDomain.StreamStore.Grpc;

partial class Streams {
	// One independent writer per schema (partition). Owns a write connection pinned to its schema for life, a serial
	// write loop, its own stream-header cache and position counter, and the subscriptions to wake. Writers for
	// different schemas run concurrently; within a schema the single loop preserves ordering (position primary key /
	// expected-version). On Postgres each writer holds a schema-keyed advisory lock; SQLite has a single writer.
	private sealed class PartitionWriter : IDisposable {
		private readonly Streams _owner;
		private readonly DbConnection? _lifetimeLockConnection;
		private readonly CancellationToken _ct;
		private DbConnection? _connection;
		private int _acceptWrites = 1;

		private readonly Channel<WriteMessage> _writes = Channel.CreateBounded<WriteMessage>(
			new BoundedChannelOptions(1) {
				SingleReader = true,
				SingleWriter = false,
				AllowSynchronousContinuations = true,
				FullMode = BoundedChannelFullMode.Wait
			});

		public string Schema { get; }
		public DbConnection Connection => _connection ?? throw new InvalidOperationException("No active write connection is available.");
		public long NextPosition { get; set; }
		private readonly LruHeaderCache _headerCache;
		public ConcurrentDictionary<Guid, SemaphoreSlim> Subscriptions { get; } = new();

		public PartitionWriter(Streams owner, string schema, long initialPosition, int headerCacheCapacity,
			CancellationToken ct, DbConnection? lifetimeLockConnection) {
			_owner = owner;
			Schema = schema;
			NextPosition = initialPosition;
			_headerCache = new LruHeaderCache(headerCacheCapacity);
			_ct = ct;
			_lifetimeLockConnection = lifetimeLockConnection;
		}

		public void Start() => _ = RunLoop();

		public ValueTask Enqueue(WriteMessage message) {
			if (message is WriteMessage.Append or WriteMessage.Delete or WriteMessage.Tombstone
			    && Volatile.Read(ref _acceptWrites) == 0) {
				throw new InvalidOperationException("This writer is no longer accepting writes.");
			}

			return _writes.Writer.WriteAsync(message, _ct);
		}

		private async Task RunLoop() {
			await foreach (var message in _writes.Reader.ReadAllAsync(_ct)) {
				using var connection = _owner.OpenWriteConnection(Schema, acquireLock: null);
				_connection = connection;
				try {
					_owner.ProcessWriteMessage(this, message);
					_owner.SignalActivity();
					WakeSubscriptions();
				} finally {
					_connection = null;
				}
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
			_owner._engine.BeginWriteTransaction(Connection);

		public void NotifyWriteSucceeded() =>
			_owner._engine.OnWriteSucceeded(Connection is WriteConnectionLease lease ? lease.InnerConnection : Connection);

		public void StopAcceptingWrites() => Interlocked.Exchange(ref _acceptWrites, 0);

		public bool TryGetHeader(string hash, out StreamHeaderCacheEntry entry) =>
			_headerCache.TryGetValue(hash, out entry);

		public void PutHeader(string hash, StreamHeaderCacheEntry entry) {
			RecordUndo(hash);
			_headerCache[hash] = entry;
		}

		public void RemoveHeader(string hash) {
			RecordUndo(hash);
			_headerCache.Remove(hash);
		}

		// Header-cache rollback scope. The single write loop wraps each append in a scope so a failed or
		// conflicting append reverts only the entries it speculatively touched (cache misses, conflict
		// reconcile) instead of cloning the entire — unbounded — cache twice per append. Only one scope is
		// ever active (the write loop is serial), so a single undo map suffices. A null value records "the key
		// was absent before the scope" so rollback removes it.
		private Dictionary<string, StreamHeaderCacheEntry?>? _undo;

		public void BeginCacheScope() => _undo = new();

		private void RecordUndo(string hash) {
			// Capture the pre-scope value on first touch only, so repeated mutations of the same key in one
			// scope still roll back to the value it had when the scope opened.
			if (_undo is null || _undo.ContainsKey(hash)) {
				return;
			}

			_undo[hash] = _headerCache.TryGetValue(hash, out var prior) ? prior : null;
		}

		// Revert every entry touched since BeginCacheScope to its pre-scope value (removing entries that were
		// absent), then close the scope. Used on the failure/conflict path (full rollback) and on the success
		// path before the committed headers are re-applied.
		public void RollbackCacheScope() {
			if (_undo is null) {
				return;
			}

			foreach (var (hash, prior) in _undo) {
				if (prior is { } entry) {
					_headerCache[hash] = entry;
				} else {
					_headerCache.Remove(hash);
				}
			}

			_undo = null;
		}

		public void Dispose() {
			_writes.Writer.TryComplete();
			_lifetimeLockConnection?.Dispose();
		}

		// Bounded LRU of stream headers, capping what was previously unbounded growth (one entry per distinct
		// stream / $ce / $et ever touched by this writer). The write loop is the only accessor (serial), so no
		// locking. Eviction is always correctness-safe and never introduces a stale value: an entry is a
		// read-through cache value rebuilt from the DB on the next miss (LoadStreamHeaderFromDb), and eviction
		// only ever removes entries. That is why it composes with the undo scope — rollback restores touched
		// keys to correct pre-scope values, and any untouched entry an in-flight append evicts simply reloads.
		private sealed class LruHeaderCache {
			private readonly int _capacity;
			private readonly Dictionary<string, LinkedListNode<KeyValuePair<string, StreamHeaderCacheEntry>>> _map;
			private readonly LinkedList<KeyValuePair<string, StreamHeaderCacheEntry>> _order = new();

			public LruHeaderCache(int capacity) {
				_capacity = Math.Max(1, capacity);
				_map = new Dictionary<string, LinkedListNode<KeyValuePair<string, StreamHeaderCacheEntry>>>(
					Math.Min(_capacity, 1024));
			}

			public bool TryGetValue(string key, out StreamHeaderCacheEntry entry) {
				if (_map.TryGetValue(key, out var node)) {
					_order.Remove(node);
					_order.AddFirst(node);
					entry = node.Value.Value;
					return true;
				}

				entry = default;
				return false;
			}

			public StreamHeaderCacheEntry this[string key] {
				set {
					if (_map.TryGetValue(key, out var existing)) {
						existing.Value = new KeyValuePair<string, StreamHeaderCacheEntry>(key, value);
						_order.Remove(existing);
						_order.AddFirst(existing);
						return;
					}

					var node = _order.AddFirst(new KeyValuePair<string, StreamHeaderCacheEntry>(key, value));
					_map[key] = node;

					if (_map.Count > _capacity) {
						var lru = _order.Last!;
						_order.RemoveLast();
						_map.Remove(lru.Value.Key);
					}
				}
			}

			public void Remove(string key) {
				if (_map.Remove(key, out var node)) {
					_order.Remove(node);
				}
			}
		}
	}
}
