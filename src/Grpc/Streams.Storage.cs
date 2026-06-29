using System.Data;
using System.Data.Common;
using System.Security.Cryptography;
using System.Text;
using Microsoft.Data.Sqlite;
using Npgsql;

// ReSharper disable once CheckNamespace
namespace PowerModels.Persistence.Grpc;

partial class Streams {
	private NpgsqlDataSource? _postgresDataSource;

	// Per-schema advisory lock key, so each writer locks only its own partition (and two processes can own disjoint
	// schema sets). A conflict on a schema this instance owns still throws, preserving single-writer-per-schema.
	private static long PartitionWriterLockKey(string schema) =>
		BitConverter.ToInt64(SHA256.HashData(Encoding.UTF8.GetBytes("StreamStore.Writer:" + schema)).AsSpan(0, 8));

	private void AcquirePartitionLock(DbConnection connection, long lockKey, string schema) {
		using var command = connection.CreateCommand();
		command.CommandText = "SELECT pg_try_advisory_lock(@key);";
		command.AddWithValue("@key", lockKey);
		var acquired = command.ExecuteScalarLogged(_logger) is true;
		if (!acquired) {
			throw new InvalidOperationException(
				$"Could not acquire StreamStore writer advisory lock for schema '{schema}'. " +
				"Another instance may already be writing to it.");
		}
	}

	// Postgres-only: pin a connection's search_path to a schema so the unqualified table/function references in every
	// query resolve there. `public` is the server default, so it is left unset (no per-call round trip).
	private void SetSearchPath(DbConnection connection, string schema) {
		if (_backend != StorageBackend.Postgres || schema == PublicSchema) {
			return;
		}

		using var command = connection.CreateCommand();
		command.CommandText = $"SET search_path = \"{schema}\";";
		command.ExecuteNonQueryLogged(_logger);
	}

	private void InitializeSqliteSchema(DbConnection connection) {
		using var command = connection.CreateCommand();
		command.CommandText =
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
			    type                    text		NOT NULL CHECK (LENGTH(type) <= 128),
			    content_type            text		NOT NULL CHECK (LENGTH(content_type) <= 128),
			    data                    blob        NOT NULL,
			    metadata                blob        NOT NULL,
			    link_target_position    integer     NULL,
			    FOREIGN KEY (stream_id_internal) REFERENCES streams (id_internal),
			    UNIQUE (stream_id_internal, stream_version),
			    UNIQUE (stream_id_internal, event_id)
			);
			""";
		command.ExecuteNonQueryLogged(_logger);

		MigrateSqliteStateColumn(command);
	}

	// Dev-DB migration: fold the older `deleted` flag (and the legacy ESDB $tb=MaxValue soft-delete sentinel)
	// into the single `state` column. SQLite has no ADD COLUMN IF NOT EXISTS, so probe PRAGMA table_info first.
	private void MigrateSqliteStateColumn(DbCommand command) {
		command.Parameters.Clear();
		command.CommandText = "SELECT COUNT(*) FROM pragma_table_info('streams') WHERE name = 'state';";
		var hasColumn = command.ExecuteScalarLogged(_logger) switch {
			long l => l > 0,
			int i => i > 0,
			_ => false
		};
		if (hasColumn) {
			return;
		}

		command.CommandText =
			$"""
			ALTER TABLE streams ADD COLUMN state integer NOT NULL DEFAULT 0;
			UPDATE streams SET state = {Constants.Streams.StateHardDeleted} WHERE deleted <> 0;
			UPDATE streams SET state = {Constants.Streams.StateSoftDeleted}, truncate_before = NULL
			    WHERE state = {Constants.Streams.StateActive}
			      AND truncate_before = {Constants.Streams.DeletedStreamTruncateBefore};
			""";
		command.ExecuteNonQueryLogged(_logger);
	}

	// Provision one partition schema (idempotent): create the schema, pin search_path to it, and create its tables,
	// index, and the streamstore_append_batch function. The function's unqualified table references resolve to this
	// same schema under search_path at call time.
	private void ProvisionPostgresSchema(DbConnection connection, string schema) {
		using var command = connection.CreateCommand();
		if (schema != PublicSchema) {
			command.CommandText = $"CREATE SCHEMA IF NOT EXISTS \"{schema}\";";
			command.ExecuteNonQueryLogged(_logger);
		}

		SetSearchPath(connection, schema);

		command.CommandText =
			"""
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

			-- Dev-DB migration: fold the older `deleted` flag and the legacy $tb=MaxValue soft-delete sentinel
			-- into the single `state` column (Active=0, SoftDeleted=1, HardDeleted=2).
			ALTER TABLE streams ADD COLUMN IF NOT EXISTS state smallint NOT NULL DEFAULT 0;
			DO $$
			BEGIN
			    IF EXISTS (SELECT 1 FROM information_schema.columns
			               WHERE table_schema = current_schema()
			                 AND table_name = 'streams' AND column_name = 'deleted') THEN
			        UPDATE streams SET state = 2 WHERE deleted <> 0;
			    END IF;
			END $$;
			UPDATE streams SET state = 1, truncate_before = NULL
			    WHERE state = 0 AND truncate_before = 9223372036854775807;

			CREATE INDEX IF NOT EXISTS ix_id_original ON streams (id_original);

			CREATE TABLE IF NOT EXISTS messages (
			    event_id            bytea       NOT NULL CHECK (octet_length(event_id) = 16),
			    stream_id_internal  bigint      NOT NULL REFERENCES streams (id_internal),
			    stream_version      bigint      NOT NULL CHECK (stream_version >= 0),
			    position            bigint      NOT NULL,
			    created_utc         text        NOT NULL,
			    type                varchar(128) NOT NULL,
			    content_type        varchar(128) NOT NULL,
			    data                bytea       NOT NULL,
			    metadata            bytea       NOT NULL,
			    link_target_position bigint     NULL,
			    CONSTRAINT messages_pkey PRIMARY KEY (position),
			    CONSTRAINT uq_messages_stream_version UNIQUE (stream_id_internal, stream_version),
			    CONSTRAINT uq_messages_stream_event_id UNIQUE (stream_id_internal, event_id)
			);
			""";
		command.ExecuteNonQueryLogged(_logger);

		// Drop the pre-link_target_position signature so the call below resolves unambiguously to the
		// current definition rather than creating a second overload.
		command.CommandText =
			"""
			DROP FUNCTION IF EXISTS streamstore_append_batch(
			    bytea[], bigint[], bigint[], bigint[], text[], text[], text[], bytea[], bytea[],
			    bigint[], bigint[], bigint[]);
			""";
		command.ExecuteNonQueryLogged(_logger);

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
			    SELECT
			        t.event_id, t.stream_id_internal, t.stream_version, t.msg_position,
			        t.created_utc, t.content_type, t.type::varchar(128), t.data, t.metadata, t.link_target_position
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
		command.ExecuteNonQueryLogged(_logger);
	}

	private DbTransaction BeginReadTransaction(DbConnection connection) {
		if (_backend == StorageBackend.Postgres) {
			return connection.BeginTransaction(IsolationLevel.ReadCommitted);
		}

		return ((SqliteConnection)connection).BeginTransaction(deferred: true);
	}

	private string PositionColumn =>
		_backend == StorageBackend.Postgres ? "position" : "[position]";

	private string RegexFilterClause(string field) =>
		_backend == StorageBackend.Postgres ? $"{field} ~ @regex" : $"{field} REGEXP @regex";

	private long ReadGlobalMaxPosition(DbCommand command) {
		command.CommandText = _backend == StorageBackend.Postgres
			? "SELECT COALESCE(MAX(position), 0) FROM messages;"
			: "SELECT MAX([position]) FROM messages;";
		command.Parameters.Clear();
		return command.ExecuteScalarLogged(_logger) switch {
			long l => l,
			int i => i,
			DBNull => 0,
			null => 0,
			_ => 0
		};
	}

	private long InsertStreamAndGetInternalId(DbCommand command, StreamName streamName) {
		if (_backend == StorageBackend.Postgres) {
			command.CommandText =
				"""
				INSERT INTO streams (id, id_original)
				VALUES (@id, @streamId)
				RETURNING id_internal;
				""";
		} else {
			command.CommandText =
				"""
				INSERT INTO streams (id, id_original)
				VALUES (@id, @streamId);
				SELECT LAST_INSERT_ROWID();
				""";
		}

		command.AddWithValue("@id", streamName.HashedName);
		command.AddWithValue("@streamId", streamName.OriginalName);
		return command.ExecuteScalarLogged(_logger) switch {
			long l => l,
			int i => i,
			_ => throw new InvalidOperationException("Could not insert stream header.")
		};
	}

	private bool IsUniqueConstraintViolation(Exception ex) =>
		_backend == StorageBackend.Postgres
			? ex is PostgresException { SqlState: PostgresErrorCodes.UniqueViolation }
			: ex is SqliteException { SqliteErrorCode: 19 };

	private bool IsStreamVersionConstraintViolation(Exception ex) =>
		_backend == StorageBackend.Postgres
			? ex is PostgresException { ConstraintName: "uq_messages_stream_version" }
			: IsUniqueConstraintViolation(ex);

	private bool IsStreamEventIdConstraintViolation(Exception ex) =>
		_backend == StorageBackend.Postgres
			? ex is PostgresException { ConstraintName: "uq_messages_stream_event_id" }
			: IsUniqueConstraintViolation(ex);

	private void CommitWritePosition(PartitionWriter writer, long position) {
		if (_backend == StorageBackend.Postgres) {
			writer.NextPosition = position;
		}
	}

	private long GetLastUsedGlobalPosition(PartitionWriter writer, DbCommand command) =>
		_backend == StorageBackend.Postgres ? writer.NextPosition : ReadGlobalMaxPosition(command);
}
