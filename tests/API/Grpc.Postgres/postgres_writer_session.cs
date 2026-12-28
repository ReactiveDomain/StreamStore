using Grpc.Core;
using Microsoft.Extensions.Internal;
using Microsoft.Extensions.Logging.Abstractions;
using Npgsql;
using ReactiveDomain.StreamStore.Storage;

namespace ReactiveDomain.StreamStore;

// The advisory lock belongs to a database session. Writing on that same session is what stops an instance that has
// lost the lock from writing alongside the instance that now holds it.
public class postgres_writer_session {
	private static readonly TimeSpan Hang = TimeSpan.FromSeconds(20);

	[Fact]
	public async Task every_write_uses_the_session_that_holds_the_lock() {
		using var harness = InProcessStreamsHarness.WithProbe(out var probe);

		for (var version = -1; version < 4; version++) {
			await harness.AppendAsync("orders-1", version, version + 2);
		}

		Assert.Equal(1, probe.Requested);
	}

	[Fact]
	public async Task losing_the_session_fails_one_write_and_the_next_one_recovers() {
		using var harness = new InProcessStreamsHarness();
		await harness.AppendAsync("orders-1", -1, 1);

		EndWriterSession(harness.ConnectionString);

		var lost = await Assert.ThrowsAsync<RpcException>(() =>
			harness.AppendAsync("orders-1", 0, 2).WaitAsync(Hang));
		Assert.Equal(StatusCode.Unavailable, lost.StatusCode); // retryable, unlike FailedPrecondition
		await harness.AppendAsync("orders-1", 0, 2).WaitAsync(Hang);
		Assert.Equal([1L, 2L], (await harness.ReadStreamAsync("orders-1")).Select(e => e.IdMsb));
	}

	[Fact]
	public async Task a_delete_that_finds_the_session_gone_is_also_retryable() {
		using var harness = new InProcessStreamsHarness();
		await harness.AppendAsync("orders-1", -1, 1);

		EndWriterSession(harness.ConnectionString);
		var delete = await Assert.ThrowsAsync<RpcException>(() => harness.DeleteAsync("orders-1", 0).WaitAsync(Hang));
		Assert.Equal(StatusCode.Unavailable, delete.StatusCode);
		await harness.DeleteAsync("orders-1", 0).WaitAsync(Hang);

		EndWriterSession(harness.ConnectionString);
		var tombstone = await Assert.ThrowsAsync<RpcException>(() =>
			harness.TombstoneAsync("orders-1", -2).WaitAsync(Hang));
		Assert.Equal(StatusCode.Unavailable, tombstone.StatusCode);
		await harness.TombstoneAsync("orders-1", -2).WaitAsync(Hang);
	}

	[Fact]
	public async Task an_instance_that_lost_the_lock_cannot_write_until_it_holds_it_again() {
		using var harness = new InProcessStreamsHarness();
		await harness.AppendAsync("orders-1", -1, 1);

		EndWriterSession(harness.ConnectionString);

		using (var successorEngine = new PostgresStorageEngine(harness.ConnectionString))
		using (var successor = new Grpc.Streams(successorEngine, new SystemClock(), NullLogger<Grpc.Streams>.Instance)) {
			// The first attempt finds the session gone; the later ones find the lock taken.
			await Assert.ThrowsAsync<RpcException>(() => harness.AppendAsync("orders-1", 0, 2).WaitAsync(Hang));
			for (var attempt = 0; attempt < 2; attempt++) {
				var refused = await Assert.ThrowsAsync<RpcException>(() =>
					harness.AppendAsync("orders-1", 0, 2).WaitAsync(Hang));
				Assert.Equal(StatusCode.Unavailable, refused.StatusCode);
			}

			await harness.AppendAsync(successor, "orders-1", 0, 3).WaitAsync(Hang);
		}

		// Back in charge, it must build on what the successor wrote: revision 1 and the positions after it.
		await harness.AppendAsync("orders-1", 1, 4).WaitAsync(Hang);
		Assert.Equal([1L, 3L, 4L], (await harness.ReadStreamAsync("orders-1")).Select(e => e.IdMsb));
	}

	private static void EndWriterSession(string connectionString) {
		using var connection = new NpgsqlConnection(connectionString);
		connection.Open();
		using var command = connection.CreateCommand();
		command.CommandText =
			"""
			SELECT COUNT(pg_terminate_backend(l.pid, 5000))
			FROM pg_locks l JOIN pg_database d ON d.oid = l.database
			WHERE l.locktype = 'advisory' AND d.datname = current_database();
			""";
		Assert.Equal(1L, command.ExecuteScalar());
	}
}
