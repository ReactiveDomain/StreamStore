using System.Data.Common;
using Microsoft.Extensions.Logging.Abstractions;
using ReactiveDomain.StreamStore.Storage;

namespace ReactiveDomain.StreamStore;

// SQLite reports EVERY constraint failure — UNIQUE, PRIMARY KEY, CHECK, NOT NULL, FOREIGN KEY — as
// SQLITE_CONSTRAINT (19), so the bare code cannot tell apart the two constraints the append path branches on.
// Postgres discriminates by ConstraintName; SQLite's equivalent detail is the extended result code plus the
// columns it names in the message. This asserts that discrimination against the REAL schema, because the
// classifier is only ever as good as what the provider actually offers.
//
// Sqlite-only by construction, so it lives in the Sqlite test project rather than the shared ../Grpc sources
// (those compile into the Postgres lane too).
public sealed class sqlite_constraint_classification : IDisposable {
	private readonly DirectoryInfo _directory = Directory.CreateTempSubdirectory("streamstore-classify");

	[Fact]
	public void discriminates_stream_version_event_id_and_every_other_constraint() {
		var engine = new SqliteStorageEngine(new FileInfo(Path.Combine(_directory.FullName, "classify.db")));
		using var connection = engine.CreateWriteConnection("main");
		connection.Open();
		engine.ProvisionPartition(connection, "main", NullLogger.Instance);

		Exec(connection, "INSERT INTO streams (id, id_original) VALUES ('s1', 's1');");
		Exec(connection, Insert(EventIdA, version: 0, position: 1, type: "T"));

		var duplicateEventId = Capture(connection, Insert(EventIdA, version: 1, position: 2, type: "T"));
		var duplicateVersion = Capture(connection, Insert(EventIdB, version: 0, position: 3, type: "T"));
		var duplicatePosition = Capture(connection, Insert(EventIdB, version: 9, position: 1, type: "T"));
		var overLongType = Capture(connection,
			Insert(EventIdB, version: 9, position: 4, type: new string('t', 200)));

		// All four are SQLITE_CONSTRAINT — the bare code cannot separate them, which is precisely why the
		// classifier must not key on it alone.
		Assert.All([duplicateEventId, duplicateVersion, duplicatePosition, overLongType],
			ex => Assert.True(engine.IsUniqueConstraintViolation(ex)));

		// An event-id clash is an idempotent re-send: it routes to the strip-and-retry path and nothing else.
		Assert.True(engine.IsStreamEventIdConstraintViolation(duplicateEventId));
		Assert.False(engine.IsStreamVersionConstraintViolation(duplicateEventId));

		// A stream-version clash is an expected-version conflict.
		Assert.True(engine.IsStreamVersionConstraintViolation(duplicateVersion));
		Assert.False(engine.IsStreamEventIdConstraintViolation(duplicateVersion));

		// Neither of the two the append path branches on — these must not trigger the transaction-destroying
		// idempotency retry, and must not be reported to the client as a version conflict.
		foreach (var neither in new[] { duplicatePosition, overLongType }) {
			Assert.False(engine.IsStreamVersionConstraintViolation(neither));
			Assert.False(engine.IsStreamEventIdConstraintViolation(neither));
		}
	}

	private const string EventIdA = "x'000102030405060708090a0b0c0d0e0f'";
	private const string EventIdB = "x'0f0e0d0c0b0a09080706050403020100'";

	private static string Insert(string eventId, long version, long position, string type) =>
		"INSERT INTO messages (event_id, stream_id_internal, stream_version, [position], created_utc, " +
		$"type, content_type, data, metadata) VALUES ({eventId}, 1, {version}, {position}, '2026-01-01', " +
		$"'{type}', 'application/json', x'00', x'00');";

	private static void Exec(DbConnection connection, string sql) {
		using var command = connection.CreateCommand();
		command.CommandText = sql;
		command.ExecuteNonQuery();
	}

	private static Exception Capture(DbConnection connection, string sql) {
		var ex = Record.Exception(() => Exec(connection, sql));
		Assert.NotNull(ex);
		return ex;
	}

	public void Dispose() => _directory.Delete(recursive: true);
}
