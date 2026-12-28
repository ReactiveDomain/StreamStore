using System.Data;
using System.Data.Common;

namespace ReactiveDomain.StreamStore.Storage;

/// <summary>
/// Strategy interface abstracting the storage-engine-specific behaviors that differ between SQLite and Postgres.
/// Implemented by backend packages (StreamStore.Sqlite, StreamStore.Postgres); consumed by the shared Streams service.
/// </summary>
public interface IStorageEngine : IDisposable {
	// ── Capability flags ──────────────────────────────────────────────────────────────────────────────────────────
	bool SupportsPartitions { get; }
	bool SupportsBackup { get; }
	bool MaintainsWriterPositionCounter { get; }
	bool ReusesSubscriptionCycleConnection { get; }

	// ── Connections ───────────────────────────────────────────────────────────────────────────────────────────────
	DbConnection CreateWriteConnection(string schema);
	DbConnection OpenReadConnection();

	// ── Partition provisioning ────────────────────────────────────────────────────────────────────────────────────
	/// <summary>Points an open connection at a partition. Runs on every read, so it must stay cheap.</summary>
	void PreparePartitionConnection(DbConnection connection, string schema);
	/// <summary>Prepares a newly opened write connection: selects its partition and applies any write-only settings.</summary>
	void PrepareWriteConnection(DbConnection connection, string schema) => PreparePartitionConnection(connection, schema);
	void ProvisionPartition(DbConnection connection, string schema, ILogger logger);

	// ── Writer lock ──────────────────────────────────────────────────────────────────────────────────────────────
	long? ComputeWriterLockKey(string schema);
	void AcquireWriterLock(DbConnection connection, long lockKey, string schema, ILogger logger);
	void ReleaseWriterLock(DbConnection connection, long lockKey, ILogger logger);

	// ── Transactions ─────────────────────────────────────────────────────────────────────────────────────────────
	DbTransaction BeginWriteTransaction(DbConnection connection);
	DbTransaction BeginReadTransaction(DbConnection connection);

	// ── Dialect fragments ────────────────────────────────────────────────────────────────────────────────────────
	string PositionColumn { get; }
	string RegexFilterClause(string field);
	string VisibilityFloorExprFor(string alias);
	string SelectGlobalMaxPositionSql { get; }
	string InsertStreamReturningIdSql { get; }

	// ── Error classification ─────────────────────────────────────────────────────────────────────────────────────
	bool IsUniqueConstraintViolation(Exception ex);
	bool IsStreamVersionConstraintViolation(Exception ex);
	bool IsStreamEventIdConstraintViolation(Exception ex);

	// ── Append batch execution ───────────────────────────────────────────────────────────────────────────────────
	void ExecuteAppendBatch(DbCommand command, AppendBatchPlan plan, ILogger logger);

	// ── Backup ───────────────────────────────────────────────────────────────────────────────────────────────────
	void Backup(DbConnection writeConnection, FileInfo backupFile, ILogger logger);

	// ── Write lifecycle ───────────────────────────────────────────────────────────────────────────────────────────
	/// <summary>Called after each append, delete or tombstone commits, on the connection that wrote it.</summary>
	/// <remarks>The write is already durable, so an exception is logged and does not fail the request.</remarks>
	void OnWriteSucceeded(DbConnection connection);
}
