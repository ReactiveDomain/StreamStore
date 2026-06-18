using System.Text.RegularExpressions;
using System.Threading.Channels;
using KurrentDB.Client;
using Microsoft.Data.Sqlite;
using Microsoft.Extensions.Internal;
using PowerModels.Persistence.Streams;

// ReSharper disable once CheckNamespace
namespace PowerModels.Persistence.Grpc;

public partial class Streams : PowerModels.Persistence.Streams.Streams.StreamsBase, IDisposable {
	private const string EventTypeNamespace = "3A7AA7B9-8DD8-4E30-B7FF-D48119160A74";
	private const string CategoryNamespace = "B1F3E8C7-9F2B-4C1A-9C0B-5D2E6F8A9C3D";

	private readonly ILogger<Streams> _logger;
	private readonly ISystemClock _systemClock;
	private readonly int _maxAppendSize;
	private readonly int _maxEventSize;
	private readonly SqliteConnection _writeConnection;
	private readonly CancellationTokenSource _cts = new();
	private readonly Func<SqliteConnection> _readConnectionFactory;

	private readonly DeterministicGuidGenerator _eventTypeDeterministicGuidGenerator =
		new(Guid.Parse(EventTypeNamespace));

	private readonly DeterministicGuidGenerator _categoryDeterministicGuidGenerator = new
		(Guid.Parse(CategoryNamespace));

	public event EventHandler? OnActivity;

	private readonly Channel<Unit> _writeCompleted = Channel.CreateBounded<Unit>(new BoundedChannelOptions(1) {
		SingleReader = true,
		SingleWriter = true,
		FullMode = BoundedChannelFullMode.DropNewest
	});

	private readonly Channel<WriteMessage> _writes = Channel.CreateBounded<WriteMessage>(new BoundedChannelOptions(1) {
		SingleReader = true,
		SingleWriter = true,
		AllowSynchronousContinuations = true,
		FullMode = BoundedChannelFullMode.Wait
	});

	private readonly Channel<Unit> _activity = Channel.CreateBounded<Unit>(new BoundedChannelOptions(1) {
		SingleReader = true,
		SingleWriter = true,
		FullMode = BoundedChannelFullMode.DropNewest
	});

	public Streams(FileInfo databaseFile, ISystemClock systemClock, ILogger<Streams> logger,
		int maxAppendSize = 16 * 1024 * 1024,
		int maxEventSize = 1024 * 1024) {
		_logger = logger;
		_systemClock = systemClock;
		_maxAppendSize = maxAppendSize;
		_maxEventSize = maxEventSize;

		_writeConnection = new(new SqliteConnectionStringBuilder {
			DataSource = databaseFile.FullName,
			Mode = SqliteOpenMode.ReadWriteCreate,
			Pooling = false
		}.ToString());

		// Open read connections ReadWrite (not ReadOnly) so they attach the shared-memory WAL index
		// (-shm) and observe writes committed after the connection was opened. A ReadOnly connection
		// builds an in-heap WAL index once and is frozen to that snapshot, which breaks long-lived
		// subscription readers (live events appended after subscribe are never seen). Reads stay
		// read-only by issuing only SELECTs inside deferred (read-lock) transactions.
		var readConnectionString = new SqliteConnectionStringBuilder {
			DataSource = databaseFile.FullName,
			Mode = SqliteOpenMode.ReadWrite,
			Pooling = true
		}.ToString();

		_readConnectionFactory = () => {
			var connection = new SqliteConnection(readConnectionString);
			connection.Open();
			// SQLite invokes "X REGEXP Y" as regexp(Y, X), i.e. (pattern, subject). Regex.IsMatch expects
			// (input, pattern), so pass the subject as the input and the operand as the pattern.
			connection.CreateFunction<string, string, bool>("regexp",
				(pattern, input) => input is not null && pattern is not null && Regex.IsMatch(input, pattern));
			return connection;
		};

		_writeConnection.Open();
		Initialize();
		_ = WriteLoop();
		_ = ActivityLoop();
		_ = WriteCompletedLoop();
	}

	private async Task WriteLoop() {
		await foreach (var message in _writes.Reader.ReadAllAsync(_cts.Token)) {
			try {
				switch (message) {
					case WriteMessage.Append(var streamName, var expectedVersion, var events, var responseTcs):
						try {
							responseTcs.TrySetResult(AppendToStreamInternal(streamName, expectedVersion, events));
						} catch (Exception ex) {
							_logger.LogError(ex, "Could not append to stream {streamName}", streamName);
							if (ex is SqliteException {
								SqliteErrorCode: 19 // UNIQUE constraint failed
							}) {
								responseTcs.TrySetException(RpcExceptions.WrongExpectedVersion("append",
									streamName.ToString(), expectedVersion));
							} else {
								responseTcs.TrySetException(ex);
							}
						}

						break;
					case WriteMessage.Delete(var streamName, var expectedVersion, var responseTcs):
						try {
							responseTcs.TrySetResult(DeleteStreamInternal(streamName, expectedVersion));
						} catch (Exception ex) {
							_logger.LogError(ex, "Could not delete stream {streamName}", streamName);
							responseTcs.TrySetException(ex);
						}

						break;
					case WriteMessage.Tombstone(var streamName, var expectedVersion, var responseTcs):
						try {
							responseTcs.TrySetResult(TombstoneStreamInternal(streamName, expectedVersion));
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

			_activity.Writer.TryWrite(default);

			_writeCompleted.Writer.TryWrite(default);
		}
	}

	private async Task ActivityLoop() {
		await foreach (var _ in _activity.Reader.ReadAllAsync(_cts.Token)) {
			OnActivity?.Invoke(this, EventArgs.Empty);
		}
	}

	private async Task WriteCompletedLoop() {
		await foreach (var signal in _writeCompleted.Reader.ReadAllAsync(_cts.Token)) {
			foreach (var subscription in _subscriptions) {
				try {
					subscription.Value.Release();
				} catch (ObjectDisposedException) {
					// The subscription was disposed concurrently; deregistration removes it. Skipping
					// here keeps a single torn-down subscription from killing wake-ups for the rest.
					_subscriptions.TryRemove(subscription.Key, out _);
				} catch (SemaphoreFullException) {
					// Wake already pending for this subscription; nothing more to do.
				}
			}
		}
	}

	public bool HealthCheck() {
		using var command = new SqliteCommand {
			Connection = _writeConnection,
			CommandText =
				// language=SQLite
				"SELECT 1"
		};

		try {
			command.ExecuteScalarLogged(_logger);
		} catch (Exception) {
			return false;
		}

		return true;
	}

	private void Initialize() {
		using var command = new SqliteCommand {
			Connection = _writeConnection,
			CommandText =
				// language=SQLite
				"""
				PRAGMA journal_mode = WAL;
				PRAGMA synchronous = NORMAL;
				PRAGMA cache_size = -131072;
				PRAGMA busy_timeout = 5000;
				CREATE TABLE IF NOT EXISTS streams(
				    id                      text        NOT NULL UNIQUE,
				    id_original             text        NOT NULL,
				    id_internal             integer     NOT NULL PRIMARY KEY AUTOINCREMENT,
				    version                 integer     NOT NULL DEFAULT -1 CHECK (version >= -1),
				    position                integer     NOT NULL DEFAULT -1,
				    deleted                 integer     NOT NULL DEFAULT 0,
				    max_age                 integer     NULL,
				    max_count               integer     NULL
				);

				CREATE INDEX IF NOT EXISTS ix_id_original
				  ON streams (id_original);

				CREATE TABLE IF NOT EXISTS messages (
				    event_id                blob	    NOT NULL CHECK (LENGTH(event_id) = 16),
				    stream_id_internal      integer     NOT NULL,
				    stream_version          integer     NOT NULL CHECK (stream_version >= 0),
				    [position]              integer     NOT NULL PRIMARY KEY AUTOINCREMENT,
				    created_utc             text	    NOT NULL,
				    type                    text		NOT NULL CHECK (LENGTH(type) <= 128),
				    content_type            text		NOT NULL CHECK (LENGTH(content_type) <= 128),
				    data                    blob        NOT NULL,
				    metadata                blob        NOT NULL,
				    FOREIGN KEY (stream_id_internal) REFERENCES streams (id_internal),
				    UNIQUE (stream_id_internal, stream_version),
				    UNIQUE (stream_id_internal, event_id)
				);
				"""
		};

		command.ExecuteNonQueryLogged(_logger);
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
		_writes.Writer.TryComplete();
		_writeCompleted.Writer.TryComplete();
		_writeConnection.Close();
		_writeConnection.Dispose();
		_cts.Cancel();
		_cts.Dispose();
	}
}
