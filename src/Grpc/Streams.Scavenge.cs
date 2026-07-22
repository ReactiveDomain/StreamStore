using System.Threading;
using System.Threading.Tasks;

// ReSharper disable once CheckNamespace
namespace ReactiveDomain.StreamStore.Grpc;

/// <summary>Rows reclaimed by a <see cref="Streams.ScavengeAsync"/> pass.</summary>
public sealed record ScavengeReport(int EventsReclaimed, int LinkRowsReclaimed);

partial class Streams {
	// #11 phase 1 — reclaim rows that are ALREADY invisible to every read: events below a stream's visibility
	// floor (truncate_before / max_count) and every event of a soft/hard-deleted stream, plus the $ce-/$et-
	// link rows those deletions orphan. Because the rows were unreadable, deleting them cannot change any read
	// result — it only frees pages and adds $all position gaps (already legal; positions are monotonic, not
	// contiguous). Routed through the serial writer (like TakeBackup) so it runs BETWEEN appends, never
	// concurrent with one. No header-cache / position-counter fixup is needed: each stream's version and tail
	// are preserved (only below-tail rows go), and SQLite/Postgres keep the position high-water mark across
	// deletes, so new appends keep climbing.
	public async Task<ScavengeReport> ScavengeAsync(CancellationToken cancellationToken) {
		var tcs = new TaskCompletionSource<ScavengeReport>(TaskCreationOptions.RunContinuationsAsynchronously);
		await DefaultWriter.Enqueue(new WriteMessage.Scavenge(tcs));
		return await tcs.Task;
	}

	private ScavengeReport ScavengeInternal(PartitionWriter writer) {
		using var transaction = writer.BeginWriteTransaction();
		using var command = writer.Connection.CreateCommand();
		command.Transaction = transaction;

		// Reuse the engine's visibility-floor expression VERBATIM — the same source of truth the read path uses
		// (Streams.Read.cs) — so reclamation can never diverge from what reads hide. SQLite emits MAX(...),
		// Postgres GREATEST(...); both correlate on the outer `messages` row.
		var floor = _engine.VisibilityFloorExprFor("s");

		command.CommandText =
			"DELETE FROM messages " +
			$"WHERE stream_id_internal IN (SELECT id_internal FROM streams WHERE state = {Constants.Streams.StateActive}) " +
			$"AND stream_version < (SELECT {floor} FROM streams s WHERE s.id_internal = messages.stream_id_internal);";
		var belowFloor = command.ExecuteNonQueryLogged(_logger);

		command.CommandText =
			"DELETE FROM messages WHERE stream_id_internal IN " +
			$"(SELECT id_internal FROM streams WHERE state IN ({Constants.Streams.StateSoftDeleted}, {Constants.Streams.StateHardDeleted}));";
		var deletedStreams = command.ExecuteNonQueryLogged(_logger);

		// Any $ce-/$et-/$> link row whose target user event is now gone. They already resolve to a skipped
		// delivery on read, so removing them shrinks the projection streams without changing reads.
		command.CommandText =
			"DELETE FROM messages WHERE link_target_position IS NOT NULL " +
			"AND NOT EXISTS (SELECT 1 FROM messages t WHERE t.position = messages.link_target_position);";
		var orphanedLinks = command.ExecuteNonQueryLogged(_logger);

		transaction.Commit();
		return new ScavengeReport(belowFloor + deletedStreams, orphanedLinks);
	}
}
