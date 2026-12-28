using System.Data;
using System.Data.Common;
using System.Text;
using System.Text.RegularExpressions;
using Microsoft.Data.Sqlite;

namespace ReactiveDomain.StreamStore.Storage;

public sealed class SqliteStorageEngine : IStorageEngine {
	private readonly string _writeConnectionString;
	private readonly string _readConnectionString;

	// SQLite caps bound parameters per statement (SQLITE_MAX_VARIABLE_NUMBER). At 10 params/row a single
	// INSERT would overflow for large appends, so the rows are chunked across multiple INSERTs inside the
	// one append transaction. 500 rows (5000 params) stays well under the limit on any supported SQLite.
	private const int InsertRowsPerStatement = 500;
	private const int RegexCacheCap = 256;

	private static readonly RegexLruCache SqliteRegexCache = new(RegexCacheCap);

	public SqliteStorageEngine(FileInfo databaseFile) {
		// Pooled because the writer releases its connection after every write: really closing the store's last
		// connection makes SQLite checkpoint and delete the WAL, only to rebuild it for the next write.
		_writeConnectionString = new SqliteConnectionStringBuilder {
			DataSource = databaseFile.FullName,
			Mode = SqliteOpenMode.ReadWriteCreate,
			Pooling = true
		}.ToString();

		_readConnectionString = new SqliteConnectionStringBuilder {
			DataSource = databaseFile.FullName,
			Mode = SqliteOpenMode.ReadWrite,
			Pooling = true
		}.ToString();
	}

	// ── Capability flags ──────────────────────────────────────────────────────────────────────────────────────────
	public bool SupportsPartitions => false;
	public bool SupportsBackup => true;
	public bool MaintainsWriterPositionCounter => true;
	public bool ReusesSubscriptionCycleConnection => false;

	// ── Connections ───────────────────────────────────────────────────────────────────────────────────────────────
	public DbConnection CreateWriteConnection(string schema) => new SqliteConnection(_writeConnectionString);

	public DbConnection OpenReadConnection() {
		var connection = new SqliteConnection(_readConnectionString);
		connection.Open();
		connection.CreateFunction<string, string, bool>("regexp",
			static (pattern, input) =>
				input is not null && pattern is not null && SqliteRegexCache.Get(pattern).IsMatch(input));
		return connection;
	}

	// ── Partition provisioning ────────────────────────────────────────────────────────────────────────────────────
	public void PreparePartitionConnection(DbConnection connection, string schema) { }

	public void PrepareWriteConnection(DbConnection connection, string schema) {
		// These settings last only as long as the connection, so every write connection needs them. journal_mode is
		// stored in the database file and is set once, by ProvisionPartition.
		using var command = connection.CreateCommand();
		command.CommandText =
			"""
			PRAGMA synchronous = NORMAL;
			PRAGMA cache_size = -131072;
			PRAGMA busy_timeout = 5000;
			""";
		command.ExecuteNonQuery();
	}

	public void ProvisionPartition(DbConnection connection, string schema, ILogger logger) {
		using var command = connection.CreateCommand();
		command.CommandText =
			$"""
			PRAGMA journal_mode = WAL;
			CREATE TABLE IF NOT EXISTS streams(
			    id                      text        NOT NULL UNIQUE,
			    id_original             text        NOT NULL,
			    id_internal             integer     NOT NULL PRIMARY KEY AUTOINCREMENT,
			    version                 integer     NOT NULL DEFAULT -1 CHECK (version >= -1),
			    position                integer     NOT NULL DEFAULT -1,
			    state                   integer     NOT NULL DEFAULT 0,
			    max_age                 integer     NULL,
			    max_count               integer     NULL,
			    truncate_before         integer     NULL
			);

			CREATE INDEX IF NOT EXISTS ix_id_original
			  ON streams (id_original);

			CREATE TABLE IF NOT EXISTS messages (
			    event_id                blob	    NOT NULL CHECK (LENGTH(event_id) = 16),
			    stream_id_internal      integer     NOT NULL,
			    stream_version          integer     NOT NULL CHECK (stream_version >= 0),
			    position                integer     NOT NULL PRIMARY KEY AUTOINCREMENT,
			    created_utc             text	    NOT NULL,
			    type                    text		NOT NULL CHECK (LENGTH(type) <= {Constants.Limits.MaxTypeLength}),
			    content_type            text		NOT NULL CHECK (LENGTH(content_type) <= {Constants.Limits.MaxContentTypeLength}),
			    data                    blob        NOT NULL,
			    metadata                blob        NOT NULL,
			    link_target_position    integer     NULL,
			    FOREIGN KEY (stream_id_internal) REFERENCES streams (id_internal),
			    UNIQUE (stream_id_internal, stream_version),
			    UNIQUE (stream_id_internal, event_id)
			);
			""";
		command.ExecuteNonQueryLogged(logger);
	}

	// ── Writer lock ──────────────────────────────────────────────────────────────────────────────────────────────
	public long? ComputeWriterLockKey(string schema) => null;
	public void AcquireWriterLock(DbConnection connection, long lockKey, string schema, ILogger logger) { }
	public void ReleaseWriterLock(DbConnection connection, long lockKey, ILogger logger) { }

	// ── Transactions ─────────────────────────────────────────────────────────────────────────────────────────────
	public DbTransaction BeginWriteTransaction(DbConnection connection) =>
		connection.BeginTransaction(IsolationLevel.Serializable);

	public DbTransaction BeginReadTransaction(DbConnection connection) =>
		((SqliteConnection)connection).BeginTransaction(deferred: true);

	// ── Dialect fragments ────────────────────────────────────────────────────────────────────────────────────────
	public string PositionColumn => "[position]";
	public string RegexFilterClause(string field) => $"{field} REGEXP @regex";

	public string VisibilityFloorExprFor(string alias) =>
		$"MAX(COALESCE({alias}.truncate_before, 0), CASE WHEN {alias}.max_count > 0 THEN {alias}.version - {alias}.max_count + 1 ELSE 0 END)";

	public string SelectGlobalMaxPositionSql => "SELECT MAX([position]) FROM messages;";

	public string InsertStreamReturningIdSql =>
		"""
		INSERT INTO streams (id, id_original)
		VALUES (@id, @streamId);
		SELECT LAST_INSERT_ROWID();
		""";

	// ── Error classification ─────────────────────────────────────────────────────────────────────────────────────
	// SQLITE_CONSTRAINT (19) is the code for EVERY constraint failure — UNIQUE, PRIMARY KEY, CHECK, NOT NULL,
	// FOREIGN KEY alike — so the bare code cannot tell the two constraints the append path branches on apart.
	// Postgres discriminates by ConstraintName; SQLite carries the equivalent detail in the extended result code
	// plus the column list it names in the message ("UNIQUE constraint failed: messages.stream_id_internal,
	// messages.event_id"). Match on both so only the intended constraint routes to the intended handler:
	// a stream_version clash is an expected-version conflict, an event_id clash is an idempotent re-send, and
	// anything else (CHECK, FK, the position primary key) is neither and must not be mistaken for either.
	private const int SqliteConstraint = 19;
	private const int SqliteConstraintUnique = 2067;

	public bool IsUniqueConstraintViolation(Exception ex) => ex is SqliteException { SqliteErrorCode: SqliteConstraint };

	public bool IsStreamVersionConstraintViolation(Exception ex) =>
		IsUniqueViolationOnColumn(ex, "messages.stream_version");

	public bool IsStreamEventIdConstraintViolation(Exception ex) =>
		IsUniqueViolationOnColumn(ex, "messages.event_id");

	// The message text is SQLite's only channel for which UNIQUE index fired; the extended code narrows the match
	// to UNIQUE first so a CHECK constraint that happens to mention a column name can never be misread as one.
	private static bool IsUniqueViolationOnColumn(Exception ex, string qualifiedColumn) =>
		ex is SqliteException { SqliteErrorCode: SqliteConstraint, SqliteExtendedErrorCode: SqliteConstraintUnique } sqlite
		&& sqlite.Message.Contains(qualifiedColumn, StringComparison.Ordinal);

	// ── Append batch execution ───────────────────────────────────────────────────────────────────────────────────
	public void ExecuteAppendBatch(DbCommand command, AppendBatchPlan plan, ILogger logger) {
		var rowCount = plan.EventIds.Count;
		if (rowCount == 0) {
			return;
		}

		for (var offset = 0; offset < rowCount; offset += InsertRowsPerStatement) {
			var chunkRows = Math.Min(InsertRowsPerStatement, rowCount - offset);

			var values = new StringBuilder();
			for (var i = 0; i < chunkRows; i++) {
				if (i > 0) {
					values.Append(',');
				}

				values.Append(
					$"(@eventId{i}, @streamId{i}, @position{i}, @streamVersion{i}, @createdUtc{i}, @contentType{i}, @type{i}, @data{i}, @metadata{i}, @linkTarget{i})");
			}

			command.Parameters.Clear();
			command.CommandText =
				$"""
				INSERT INTO messages(
				    event_id, stream_id_internal, [position], stream_version, created_utc, content_type, type, data, metadata, link_target_position
				)
				VALUES {values};
				""";

			for (var i = 0; i < chunkRows; i++) {
				var row = offset + i;
				command.AddWithValue($"@eventId{i}", plan.EventIds[row]);
				command.AddWithValue($"@streamId{i}", plan.StreamIds[row]);
				command.AddWithValue($"@position{i}", plan.Positions[row]);
				command.AddWithValue($"@streamVersion{i}", plan.StreamVersions[row]);
				command.AddWithValue($"@createdUtc{i}", plan.CreatedUtc[row]);
				command.AddWithValue($"@contentType{i}", plan.ContentTypes[row]);
				command.AddWithValue($"@type{i}", plan.Types[row]);
				command.AddWithValue($"@data{i}", plan.Data[row]);
				command.AddWithValue($"@metadata{i}", plan.Metadata[row]);
				command.AddWithValue($"@linkTarget{i}", plan.LinkTargetPositions[row]);
			}

			command.ExecuteNonQueryLogged(logger);
		}

		for (var i = 0; i < plan.UpdateStreamIds.Count; i++) {
			command.Parameters.Clear();
			command.CommandText =
				"""
				UPDATE streams
				SET version = @version, [position] = @position
				WHERE id_internal = @id;
				""";
			command.AddWithValue("@id", plan.UpdateStreamIds[i]);
			command.AddWithValue("@version", plan.UpdateVersions[i]);
			command.AddWithValue("@position", plan.UpdatePositions[i]);
			command.ExecuteNonQueryLogged(logger);
		}

		command.Parameters.Clear();
	}

	// ── Backup ───────────────────────────────────────────────────────────────────────────────────────────────────
	public void Backup(DbConnection writeConnection, FileInfo backupFile, ILogger logger) {
		var sqliteWriteConnection = (SqliteConnection)writeConnection;
		var reopened = sqliteWriteConnection.State == ConnectionState.Closed;
		var source = reopened
			? new SqliteConnection(sqliteWriteConnection.ConnectionString)
			: sqliteWriteConnection;
		try {
			if (reopened) {
				source.Open();
			}

			using var destination = new SqliteConnection(new SqliteConnectionStringBuilder {
				DataSource = backupFile.FullName,
				Pooling = false
			}.ToString());
			destination.Open();

			source.BackupDatabase(destination);
		} finally {
			if (reopened) {
				source.Dispose();
			}
		}
	}

	public void OnWriteSucceeded(DbConnection connection) { }

	public void Dispose() {
		// Closes the idle connections, so the database file can be moved or deleted. Any still in use close on release.
		foreach (var connectionString in new[] { _writeConnectionString, _readConnectionString }) {
			using var connection = new SqliteConnection(connectionString);
			SqliteConnection.ClearPool(connection);
		}
	}

	// Bounded, thread-safe LRU of compiled regexes. Shared statically across read connections. The cache
	// behind the static Regex methods holds 15 patterns, past which concurrent filters recompile theirs on every row.
	internal sealed class RegexLruCache(int capacity) {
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

			var regex = new Regex(pattern, RegexOptions.Compiled);

			lock (_gate) {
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
}
