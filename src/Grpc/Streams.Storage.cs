using System.Data.Common;
using ReactiveDomain.StreamStore.Storage;

// ReSharper disable once CheckNamespace
namespace ReactiveDomain.StreamStore.Grpc;

partial class Streams {

	// Postgres-only: pin a connection's search_path to a schema so the unqualified table/function references in every
	// query resolve there. `public` is the server default, so it is left unset (no per-call round trip).
	private void SetSearchPath(DbConnection connection, string schema) =>
		_engine.PreparePartitionConnection(connection, schema);

	private DbTransaction BeginReadTransaction(DbConnection connection) =>
		_engine.BeginReadTransaction(connection);

	private string PositionColumn => _engine.PositionColumn;

	private string RegexFilterClause(string field) => _engine.RegexFilterClause(field);

	private long ReadGlobalMaxPosition(DbCommand command) {
		command.CommandText = _engine.SelectGlobalMaxPositionSql;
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
		command.CommandText = _engine.InsertStreamReturningIdSql;
		command.AddWithValue("@id", streamName.HashedName);
		command.AddWithValue("@streamId", streamName.OriginalName);
		return command.ExecuteScalarLogged(_logger) switch {
			long l => l,
			int i => i,
			_ => throw new InvalidOperationException("Could not insert stream header.")
		};
	}

	private bool IsUniqueConstraintViolation(Exception ex) => _engine.IsUniqueConstraintViolation(ex);

	private bool IsStreamVersionConstraintViolation(Exception ex) => _engine.IsStreamVersionConstraintViolation(ex);

	private bool IsStreamEventIdConstraintViolation(Exception ex) => _engine.IsStreamEventIdConstraintViolation(ex);

	private void CommitWritePosition(PartitionWriter writer, long position) => writer.NextPosition = position;

	private long GetLastUsedGlobalPosition(PartitionWriter writer) => writer.NextPosition;
}
