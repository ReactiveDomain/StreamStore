using System.Data;
using System.Data.Common;
using System.Security.Cryptography;
using System.Text;
using Npgsql;
using NpgsqlTypes;

namespace ReactiveDomain.StreamStore.Storage;

public sealed class PostgresStorageEngine : IStorageEngine {
	private readonly NpgsqlDataSource _dataSource;
	private readonly string _unpooledConnectionString;

	public PostgresStorageEngine(string connectionString) {
		_dataSource = NpgsqlDataSource.Create(connectionString);
		_unpooledConnectionString = new NpgsqlConnectionStringBuilder(connectionString) {
			Pooling = false
		}.ConnectionString;
	}

	// ── Capability flags ──────────────────────────────────────────────────────────────────────────────────────────
	public bool SupportsPartitions => true;
	public bool SupportsBackup => false;
	public bool MaintainsWriterPositionCounter => true;
	public bool ReusesSubscriptionCycleConnection => true;

	// ── Connections ───────────────────────────────────────────────────────────────────────────────────────────────
	public DbConnection CreateWriteConnection(string schema) => new NpgsqlConnection(_unpooledConnectionString);
	public DbConnection OpenReadConnection() => _dataSource.OpenConnection();

	// ── Partition provisioning ────────────────────────────────────────────────────────────────────────────────────
	public void PreparePartitionConnection(DbConnection connection, string schema) {
		if (schema == "public") {
			return;
		}

		using var command = connection.CreateCommand();
		command.CommandText = $"SET search_path = \"{schema}\";";
		command.ExecuteNonQuery();
	}

	public void ProvisionPartition(DbConnection connection, string schema, ILogger logger) {
		using var command = connection.CreateCommand();
		if (schema != "public") {
			command.CommandText = $"CREATE SCHEMA IF NOT EXISTS \"{schema}\";";
			command.ExecuteNonQueryLogged(logger);
		}

		PreparePartitionConnection(connection, schema);

		command.CommandText =
			$"""
			CREATE TABLE IF NOT EXISTS streams (
			    id              text        NOT NULL,
			    id_original     text        NOT NULL,
			    id_internal     bigint      GENERATED ALWAYS AS IDENTITY PRIMARY KEY,
			    version         bigint      NOT NULL DEFAULT -1 CHECK (version >= -1),
			    position        bigint      NOT NULL DEFAULT -1,
			    state           smallint    NOT NULL DEFAULT 0,
			    max_age         bigint      NULL,
			    max_count       bigint      NULL,
			    truncate_before bigint      NULL,
			    CONSTRAINT uq_streams_id UNIQUE (id)
			);

			CREATE INDEX IF NOT EXISTS ix_id_original ON streams (id_original);

			CREATE TABLE IF NOT EXISTS messages (
			    event_id            bytea       NOT NULL CHECK (octet_length(event_id) = 16),
			    stream_id_internal  bigint      NOT NULL REFERENCES streams (id_internal),
			    stream_version      bigint      NOT NULL CHECK (stream_version >= 0),
			    position            bigint      NOT NULL,
			    created_utc         text        NOT NULL,
			    type                varchar({Constants.Limits.MaxTypeLength}) NOT NULL,
			    content_type        varchar({Constants.Limits.MaxContentTypeLength}) NOT NULL,
			    data                bytea       NOT NULL,
			    metadata            bytea       NOT NULL,
			    link_target_position bigint     NULL,
			    CONSTRAINT messages_pkey PRIMARY KEY (position),
			    CONSTRAINT uq_messages_stream_version UNIQUE (stream_id_internal, stream_version),
			    CONSTRAINT uq_messages_stream_event_id UNIQUE (stream_id_internal, event_id)
			);
			""";
		command.ExecuteNonQueryLogged(logger);

		// Drop the pre-link_target_position signature so the call below resolves unambiguously.
		command.CommandText =
			"""
			DROP FUNCTION IF EXISTS streamstore_append_batch(
			    bytea[], bigint[], bigint[], bigint[], text[], text[], text[], bytea[], bytea[],
			    bigint[], bigint[], bigint[]);
			""";
		command.ExecuteNonQueryLogged(logger);

		command.CommandText =
			"""
			CREATE OR REPLACE FUNCTION streamstore_append_batch(
			    event_id bytea[],
			    stream_id_internal bigint[],
			    stream_version bigint[],
			    msg_position bigint[],
			    created_utc text[],
			    content_type text[],
			    type text[],
			    data bytea[],
			    metadata bytea[],
			    link_target_position bigint[],
			    update_stream_id bigint[],
			    update_version bigint[],
			    update_msg_position bigint[]
			) RETURNS bigint
			LANGUAGE plpgsql
			AS $$
			DECLARE
			    final_position bigint;
			BEGIN
			    INSERT INTO messages (
			        event_id, stream_id_internal, stream_version, position,
			        created_utc, content_type, type, data, metadata, link_target_position
			    )
			    -- type is inserted UNCAST, exactly like content_type. An explicit cast to varchar(n) truncates
			    -- silently in PostgreSQL; only an assignment cast raises 22001. This column previously carried a
			    -- `t.type::varchar(128)` cast, so an over-long event type was quietly shortened and stored — a
			    -- permanently wrong fact in an append-only store, and one that desynchronised the event from the
			    -- $et- stream its link rows were written under. Length is validated at the append edge; leaving
			    -- the assignment cast in place keeps the column an honest backstop.
			    SELECT
			        t.event_id, t.stream_id_internal, t.stream_version, t.msg_position,
			        t.created_utc, t.content_type, t.type, t.data, t.metadata, t.link_target_position
			    FROM unnest(
			        event_id, stream_id_internal, stream_version, msg_position,
			        created_utc, content_type, type, data, metadata, link_target_position
			    ) AS t(
			        event_id, stream_id_internal, stream_version, msg_position,
			        created_utc, content_type, type, data, metadata, link_target_position
			    );

			    UPDATE streams s
			    SET version = u.version, position = u.msg_position
			    FROM unnest(update_stream_id, update_version, update_msg_position)
			        AS u(id_internal, version, msg_position)
			    WHERE s.id_internal = u.id_internal;

			    SELECT MAX(p) INTO final_position FROM unnest(msg_position) AS p;
			    RETURN final_position;
			END;
			$$;
			""";
		command.ExecuteNonQueryLogged(logger);
	}

	// ── Writer lock ──────────────────────────────────────────────────────────────────────────────────────────────
	public long? ComputeWriterLockKey(string schema) =>
		BitConverter.ToInt64(SHA256.HashData(Encoding.UTF8.GetBytes("StreamStore.Writer:" + schema)).AsSpan(0, 8));

	public void AcquireWriterLock(DbConnection connection, long lockKey, string schema, ILogger logger) {
		using var command = connection.CreateCommand();
		command.CommandText = "SELECT pg_try_advisory_lock(@key);";
		command.AddWithValue("@key", lockKey);
		var acquired = command.ExecuteScalarLogged(logger) is true;
		if (!acquired) {
			throw new InvalidOperationException(
				$"Could not acquire StreamStore writer advisory lock for schema '{schema}'. " +
				"Another instance may already be writing to it.");
		}
	}

	public void ReleaseWriterLock(DbConnection connection, long lockKey, ILogger logger) {
		using var command = connection.CreateCommand();
		command.CommandText = "SELECT pg_advisory_unlock(@key);";
		command.AddWithValue("@key", lockKey);
		command.ExecuteNonQueryLogged(logger);
	}

	// ── Transactions ─────────────────────────────────────────────────────────────────────────────────────────────
	public DbTransaction BeginWriteTransaction(DbConnection connection) =>
		connection.BeginTransaction(IsolationLevel.ReadCommitted);

	public DbTransaction BeginReadTransaction(DbConnection connection) =>
		connection.BeginTransaction(IsolationLevel.ReadCommitted);

	// ── Dialect fragments ────────────────────────────────────────────────────────────────────────────────────────
	public string PositionColumn => "position";
	public string RegexFilterClause(string field) => $"{field} ~ @regex";

	public string VisibilityFloorExprFor(string alias) =>
		$"GREATEST(COALESCE({alias}.truncate_before, 0), CASE WHEN {alias}.max_count > 0 THEN {alias}.version - {alias}.max_count + 1 ELSE 0 END)";

	public string SelectGlobalMaxPositionSql => "SELECT COALESCE(MAX(position), 0) FROM messages;";

	public string InsertStreamReturningIdSql =>
		"""
		INSERT INTO streams (id, id_original)
		VALUES (@id, @streamId)
		RETURNING id_internal;
		""";

	// ── Error classification ─────────────────────────────────────────────────────────────────────────────────────
	public bool IsUniqueConstraintViolation(Exception ex) =>
		ex is PostgresException { SqlState: PostgresErrorCodes.UniqueViolation };

	public bool IsStreamVersionConstraintViolation(Exception ex) =>
		ex is PostgresException { ConstraintName: "uq_messages_stream_version" };

	public bool IsStreamEventIdConstraintViolation(Exception ex) =>
		ex is PostgresException { ConstraintName: "uq_messages_stream_event_id" };

	// ── Append batch execution ───────────────────────────────────────────────────────────────────────────────────
	public void ExecuteAppendBatch(DbCommand command, AppendBatchPlan plan, ILogger logger) {
		command.Parameters.Clear();
		command.CommandText =
			"""
			SELECT streamstore_append_batch(
			    @event_id, @stream_id_internal, @stream_version, @msg_position,
			    @created_utc, @content_type, @type, @data, @metadata, @link_target_position,
			    @update_stream_id, @update_version, @update_msg_position);
			""";

		command.Parameters.Add(new NpgsqlParameter("event_id", NpgsqlDbType.Bytea | NpgsqlDbType.Array) {
			Value = plan.EventIds.ToArray()
		});
		command.Parameters.Add(new NpgsqlParameter("stream_id_internal", NpgsqlDbType.Bigint | NpgsqlDbType.Array) {
			Value = plan.StreamIds.ToArray()
		});
		command.Parameters.Add(new NpgsqlParameter("stream_version", NpgsqlDbType.Bigint | NpgsqlDbType.Array) {
			Value = plan.StreamVersions.ToArray()
		});
		command.Parameters.Add(new NpgsqlParameter("msg_position", NpgsqlDbType.Bigint | NpgsqlDbType.Array) {
			Value = plan.Positions.ToArray()
		});
		command.Parameters.Add(new NpgsqlParameter("created_utc", NpgsqlDbType.Text | NpgsqlDbType.Array) {
			Value = plan.CreatedUtc.ToArray()
		});
		command.Parameters.Add(new NpgsqlParameter("content_type", NpgsqlDbType.Text | NpgsqlDbType.Array) {
			Value = plan.ContentTypes.ToArray()
		});
		command.Parameters.Add(new NpgsqlParameter("type", NpgsqlDbType.Text | NpgsqlDbType.Array) {
			Value = plan.Types.ToArray()
		});
		command.Parameters.Add(new NpgsqlParameter("data", NpgsqlDbType.Bytea | NpgsqlDbType.Array) {
			Value = plan.Data.ToArray()
		});
		command.Parameters.Add(new NpgsqlParameter("metadata", NpgsqlDbType.Bytea | NpgsqlDbType.Array) {
			Value = plan.Metadata.ToArray()
		});
		command.Parameters.Add(new NpgsqlParameter("link_target_position", NpgsqlDbType.Bigint | NpgsqlDbType.Array) {
			Value = plan.LinkTargetPositions.ToArray()
		});
		command.Parameters.Add(new NpgsqlParameter("update_stream_id", NpgsqlDbType.Bigint | NpgsqlDbType.Array) {
			Value = plan.UpdateStreamIds.ToArray()
		});
		command.Parameters.Add(new NpgsqlParameter("update_version", NpgsqlDbType.Bigint | NpgsqlDbType.Array) {
			Value = plan.UpdateVersions.ToArray()
		});
		command.Parameters.Add(new NpgsqlParameter("update_msg_position", NpgsqlDbType.Bigint | NpgsqlDbType.Array) {
			Value = plan.UpdatePositions.ToArray()
		});

		var result = command.ExecuteScalarLogged(logger);
		var finalPosition = result switch {
			long l => l,
			int i => i,
			decimal d => (long)d,
			_ => throw new InvalidOperationException(
				$"streamstore_append_batch returned unexpected type: {result?.GetType().Name ?? "null"}")
		};
		if (finalPosition != plan.FinalPosition) {
			throw new InvalidOperationException(
				$"streamstore_append_batch returned unexpected position: {finalPosition}, expected {plan.FinalPosition}.");
		}
	}

	// ── Backup ───────────────────────────────────────────────────────────────────────────────────────────────────
	public void Backup(DbConnection writeConnection, FileInfo backupFile, ILogger logger) {
		throw new NotSupportedException(
			"TakeBackup is not supported on PostgreSQL. Use pg_dump or your platform backup tooling.");
	}

	public void OnWriteSucceeded(DbConnection connection) { }

	public void Dispose() {
		_dataSource.Dispose();
	}
}
