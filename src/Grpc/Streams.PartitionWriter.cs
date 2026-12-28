using System.Collections.Concurrent;
using System.Data;
using System.Data.Common;
using System.Diagnostics;
using System.Threading.Channels;

// ReSharper disable once CheckNamespace
namespace ReactiveDomain.StreamStore.Grpc;

partial class Streams {
	// One independent writer per schema (partition). Owns the schema's write connection, a serial write loop, its own
	// stream-header cache and position counter, and the subscriptions to wake. Writers for different schemas run
	// concurrently; within a schema the single loop preserves ordering (position primary key / expected-version). On
	// Postgres each writer holds a schema-keyed advisory lock; SQLite has a single writer.
	private sealed class PartitionWriter {
		private readonly Streams _owner;
		private readonly long? _lockKey;
		private readonly CancellationToken _ct;
		private readonly CancellationTokenSource _stopping = new();
		private Task _loop = Task.CompletedTask;
		// Opened and closed only by the write loop once it has started; WaitForStop closes it only to break off a stuck write.
		private volatile DbConnection? _connection;
		private (long At, string Reason)? _lastOpenFailure;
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

		public PartitionWriter(Streams owner, string schema, int headerCacheCapacity, CancellationToken ct) {
			_owner = owner;
			Schema = schema;
			_lockKey = owner._engine.ComputeWriterLockKey(schema);
			_headerCache = new LruHeaderCache(headerCacheCapacity);
			_ct = ct;
		}

		public void Provision() {
			var connection = _owner._engine.CreateWriteConnection(Schema);
			try {
				connection.Open();
				PrepareConnection(connection, provisionSchema: true);
			} catch {
				connection.Dispose();
				throw;
			}

			_connection = connection;
			ReleaseUnlockedConnection();
		}

		public void Start() => _loop = RunLoop();

		public ValueTask Enqueue(WriteMessage message) {
			if (message is WriteMessage.Append or WriteMessage.Delete or WriteMessage.Tombstone or WriteMessage.Scavenge
			    && Volatile.Read(ref _acceptWrites) == 0) {
				throw new InvalidOperationException("This writer is no longer accepting writes.");
			}

			message.EnqueuedAt = Stopwatch.GetTimestamp();
			return _writes.Writer.WriteAsync(message, _ct);
		}

		private async Task RunLoop() {
			try {
				// Without ConfigureAwait(false) the loop could need the very thread that is blocked in WaitForStop.
				await foreach (var message in _writes.Reader.ReadAllAsync().ConfigureAwait(false)) {
					// Nothing observes this task: an exception that escaped would end the loop and leave every later
					// write waiting forever, so each failure is reported to the request that hit it.
					try {
						// Needs no connection, and must work when the store is unreachable: that is when a node is fenced.
						if (message is not WriteMessage.StopAcceptingWrites) {
							await OpenConnection(message.EnqueuedAt).ConfigureAwait(false);
						}

						_stopping.Token.ThrowIfCancellationRequested();
					} catch (Exception ex) {
						message.Fail(RpcExceptions.WriterUnavailable(Schema,
							_stopping.IsCancellationRequested ? "The store is shutting down." : ex.Message));
						continue;
					}

					try {
						_owner.ProcessWriteMessage(this, message);
						_owner.SignalActivity();
						WakeSubscriptions();
					} catch (Exception ex) {
						message.Fail(ex);
					} finally {
						ReleaseUnlockedConnection();
					}
				}
			} finally {
				ReleaseWriterLock();
				CloseConnection();
			}
		}

		// With a writer lock, the connection that holds it is the one that writes and is kept for the writer's life:
		// the lock belongs to the session, so writing on any other connection would carry on after the lock was lost.
		private async Task OpenConnection(long neededSince) {
			if (_connection is { State: ConnectionState.Open }) {
				return;
			}

			// An attempt can take the full connect timeout, so its failure answers every write that was already waiting.
			// A later write tries again.
			if (_lastOpenFailure is { } failure && neededSince <= failure.At) {
				throw new InvalidOperationException(failure.Reason);
			}

			CloseConnection();
			DbConnection? connection = null;
			var opening = Task.CompletedTask;
			try {
				connection = _owner._engine.CreateWriteConnection(Schema);
				opening = connection.OpenAsync(_stopping.Token);
				// Npgsql does not observe the token while it waits for the server's first reply.
				await opening.WaitAsync(_stopping.Token).ConfigureAwait(false);
				PrepareConnection(connection, provisionSchema: false);
			} catch (Exception ex) {
				// An abandoned attempt may still be running, and holds no lock.
				_ = opening.ContinueWith(attempt => {
					_ = attempt.Exception;
					connection?.Dispose();
				}, CancellationToken.None, TaskContinuationOptions.ExecuteSynchronously, TaskScheduler.Default);
				if (!_stopping.IsCancellationRequested) {
					_owner._logger.LogError(ex, "Could not open the write connection for schema {schema}", Schema);
				}

				_lastOpenFailure = (Stopwatch.GetTimestamp(), ex.Message);
				throw;
			}

			_lastOpenFailure = null;
			_connection = connection;
		}

		private void PrepareConnection(DbConnection connection, bool provisionSchema) {
			_owner._engine.PrepareWriteConnection(connection, Schema);
			if (provisionSchema) {
				_owner._engine.ProvisionPartition(connection, Schema, _owner._logger);
			}

			if (_lockKey is { } key) {
				_owner._engine.AcquireWriterLock(connection, key, Schema, _owner._logger);
			}

			// While the lock was not held another instance may have written, and a commit whose
			// acknowledgement was lost may have landed: nothing remembered about the store can be trusted.
			if (provisionSchema || _lockKey is not null) {
				using var command = connection.CreateCommand();
				// Scavenge can have deleted the newest rows, and subscribers already hold those positions.
				NextPosition = Math.Max(NextPosition, _owner.ReadGlobalMaxPosition(command));
				_headerCache.Clear();
			}
		}

		private void ReleaseUnlockedConnection() {
			if (_lockKey is null) {
				CloseConnection();
			}
		}

		private void CloseConnection() {
			try {
				_connection?.Dispose();
			} catch (Exception ex) {
				_owner._logger.LogWarning(ex, "Failed to release the write connection for schema {schema}.", Schema);
			}

			_connection = null;
		}

		private void ReleaseWriterLock() {
			if (_lockKey is not { } key || _connection is not { State: ConnectionState.Open } connection) {
				return;
			}

			try {
				_owner._engine.ReleaseWriterLock(connection, key, _owner._logger);
			} catch (Exception ex) {
				_owner._logger.LogWarning(ex, "Failed to release writer advisory lock for schema {schema}.", Schema);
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

		// The write is committed by now, so whatever the engine does with the news, the client must be told it succeeded
		// and the position must advance.
		public void NotifyWriteSucceeded() {
			try {
				_owner._engine.OnWriteSucceeded(Connection);
			} catch (Exception ex) {
				_owner._logger.LogError(ex, "The storage engine failed after a committed write to schema {schema}.", Schema);
			}
		}

		public bool LostConnection => _connection is not { State: ConnectionState.Open };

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

		// The write in progress finishes; those queued behind it are refused.
		public void Stop() {
			_stopping.Cancel();
			_writes.Writer.TryComplete();
		}

		public void WaitForStop(TimeSpan timeout) {
			if (_loop.Wait(timeout)) {
				return;
			}

			_owner._logger.LogWarning("The write in progress on schema {schema} did not finish in time.", Schema);

			// Ends the session rather than releasing the lock: the server frees it only once the session's transaction is
			// over, so no successor can start while this write might still commit. An unlocked connection is left for the
			// loop to close, because SQLite's cannot be closed safely while another thread is using it.
			if (_lockKey is not null) {
				try {
					_connection?.Dispose();
				} catch (Exception ex) {
					_owner._logger.LogWarning(ex, "Failed to break off the write on schema {schema}.", Schema);
				}
			}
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

			public void Clear() {
				_map.Clear();
				_order.Clear();
			}

			public void Remove(string key) {
				if (_map.Remove(key, out var node)) {
					_order.Remove(node);
				}
			}
		}
	}
}
