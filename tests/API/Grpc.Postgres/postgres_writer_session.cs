using System.Diagnostics;
using System.Net;
using System.Net.Sockets;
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

	[Fact]
	public async Task positions_are_not_reused_after_the_newest_events_are_scavenged_and_the_session_is_lost() {
		using var harness = new InProcessStreamsHarness();
		await harness.SetTruncateBeforeAsync("orders-1", 10);
		var scavenged = await harness.AppendAsync("orders-1", -2, 1, 2, 3);
		var report = await harness.Streams.ScavengeAsync(CancellationToken.None);
		Assert.Equal(3, report.EventsReclaimed);

		EndWriterSession(harness.ConnectionString);
		await Assert.ThrowsAsync<RpcException>(() => harness.AppendAsync("orders-2", -2, 4).WaitAsync(Hang));

		var next = await harness.AppendAsync("orders-2", -2, 4).WaitAsync(Hang);
		Assert.True(next.Success.Position.CommitPosition > scavenged.Success.Position.CommitPosition);
	}

	[Fact]
	public async Task the_lock_is_held_until_the_write_in_progress_is_finished() {
		var harness = InProcessStreamsHarness.WithProbe(out var probe);
		using var writing = new SemaphoreSlim(0);
		using var release = new ManualResetEventSlim();
		probe.Before = BlockAppend(writing, release);

		var write = Task.Run(() => harness.AppendAsync("orders-1", -1, 1));
		await writing.WaitAsync().WaitAsync(Hang);
		var disposing = Task.Run(harness.Streams.Dispose);
		await Task.Delay(500); // time for a Dispose that does not wait to release the lock
		Assert.Equal(1L, WriterLocks(harness.ConnectionString));

		release.Set();
		await disposing.WaitAsync(Hang);
		Assert.NotNull((await write.WaitAsync(Hang)).Success);
		Assert.Equal(0L, WriterLocks(harness.ConnectionString));
		harness.Dispose();
	}

	[Fact]
	public async Task a_write_that_does_not_finish_is_broken_off_when_the_store_is_disposed() {
		var harness = InProcessStreamsHarness.WithProbe(out var probe);
		using var writing = new SemaphoreSlim(0);
		using var release = new ManualResetEventSlim();
		probe.Before = BlockAppend(writing, release);

		var write = Task.Run(() => harness.AppendAsync("orders-1", -1, 1));
		await writing.WaitAsync().WaitAsync(Hang);
		await Task.Run(harness.Streams.Dispose).WaitAsync(Hang);
		release.Set();

		var lost = await Assert.ThrowsAsync<RpcException>(() => write.WaitAsync(Hang));
		Assert.Equal(StatusCode.Unavailable, lost.StatusCode);
		Assert.Equal(0, harness.CountMessages());
		harness.Dispose();
	}

	[Fact]
	public async Task disposing_the_store_abandons_a_connection_attempt() {
		var harness = InProcessStreamsHarness.WithProbe(out var probe);
		await harness.AppendAsync("orders-1", -1, 1);

		// Accepts the connection and never replies, like a database host that has stopped responding.
		using var silent = new TcpListener(IPAddress.Loopback, 0);
		silent.Start();
		var port = ((IPEndPoint)silent.LocalEndpoint).Port;
		probe.TakeStoreDown();
		probe.BringStoreBack();
		probe.ConnectInstead = () =>
			new NpgsqlConnection($"Host=127.0.0.1;Port={port};Username=x;Password=x;Pooling=false;Timeout=60");

		var write = Task.Run(() => harness.AppendAsync("orders-1", 0, 2));
		using var accepted = await silent.AcceptTcpClientAsync().WaitAsync(Hang);

		var stopwatch = Stopwatch.StartNew();
		await Task.Run(harness.Streams.Dispose).WaitAsync(Hang);
		Assert.True(stopwatch.Elapsed < TimeSpan.FromSeconds(4), $"Dispose took {stopwatch.Elapsed}.");
		var refused = await Assert.ThrowsAsync<RpcException>(() => write.WaitAsync(Hang));
		Assert.Equal(StatusCode.Unavailable, refused.StatusCode);
		harness.Dispose();
	}

	private static Action<string> BlockAppend(SemaphoreSlim writing, ManualResetEventSlim release) => member => {
		if (member == nameof(IStorageEngine.ExecuteAppendBatch)) {
			writing.Release();
			release.Wait();
		}
	};

	private static long WriterLocks(string connectionString) {
		using var connection = new NpgsqlConnection(connectionString);
		connection.Open();
		using var command = connection.CreateCommand();
		command.CommandText =
			"""
			SELECT COUNT(*) FROM pg_locks l JOIN pg_database d ON d.oid = l.database
			WHERE l.locktype = 'advisory' AND d.datname = current_database();
			""";
		return (long)command.ExecuteScalar()!;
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
