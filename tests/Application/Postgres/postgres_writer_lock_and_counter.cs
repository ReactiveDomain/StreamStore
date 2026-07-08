using KurrentDB.Client;
using Microsoft.Extensions.Internal;
using Microsoft.Extensions.Logging.Abstractions;
using ReactiveDomain.StreamStore.Grpc;
using ReactiveDomain.StreamStore.Testing;

namespace ReactiveDomain.StreamStore;

public class postgres_writer_lock_second_instance {
	[Fact]
	public async Task second_streams_instance_fails_advisory_lock() {
		var admin = PostgresAdminConnection.Require();
		var (connectionString, databaseName) = await PostgresTestDatabase.CreateUniqueAsync(admin);
		try {
			using var first = new Grpc.Streams(StorageOptions.ForPostgres(connectionString).CreateEngine(), new SystemClock(),
				NullLoggerFactory.Instance.CreateLogger<Grpc.Streams>());
			Assert.Throws<InvalidOperationException>(() =>
				_ = new Grpc.Streams(StorageOptions.ForPostgres(connectionString).CreateEngine(), new SystemClock(),
					NullLoggerFactory.Instance.CreateLogger<Grpc.Streams>()));
		} finally {
			await PostgresTestDatabase.DropAsync(admin, databaseName);
		}
	}
}

public class postgres_counter_crash_recovery {
	[Fact]
	public async Task restart_rehydrates_position_from_max() {
		var admin = PostgresAdminConnection.Require();
		var stream = Uuid.NewUuid().ToString();
		var (connectionString, databaseName) = await PostgresTestDatabase.CreateUniqueAsync(admin);
		try {
			using (var streams = new Grpc.Streams(StorageOptions.ForPostgres(connectionString).CreateEngine(), new SystemClock(),
				       NullLoggerFactory.Instance.CreateLogger<Grpc.Streams>())) {
				var client = await PostgresTestClient.CreateAsync(streams);
				await client.AppendToStreamAsync(stream, StreamState.Any,
					[new EventData(Uuid.NewUuid(), "test", "{}"u8.ToArray())]);
			}

			using (var restarted = new Grpc.Streams(StorageOptions.ForPostgres(connectionString).CreateEngine(), new SystemClock(),
				       NullLoggerFactory.Instance.CreateLogger<Grpc.Streams>())) {
				var client = await PostgresTestClient.CreateAsync(restarted);
				var events = await client.ReadStreamAsync(Direction.Forwards, stream, StreamPosition.Start, 10)
					.ToArrayAsync();
				Assert.Single(events);
				Assert.Equal(1UL, events[0].Event.Position.CommitPosition);
			}
		} finally {
			await PostgresTestDatabase.DropAsync(admin, databaseName);
		}
	}
}

public class postgres_counter_rollback {
	[Fact]
	public async Task failed_append_does_not_advance_global_position() {
		await using var session = await PostgresTestSession.CreateAsync();
		var client = await PostgresTestClient.CreateAsync(session.Streams);
		var streamA = Uuid.NewUuid().ToString();
		var streamB = Uuid.NewUuid().ToString();

		await client.AppendToStreamAsync(streamA, StreamState.Any,
			[new EventData(Uuid.NewUuid(), "test", "{}"u8.ToArray())]);

		var positionAfterFirstAppend = await GetMaxPositionAsync(session.ConnectionString);

		await Assert.ThrowsAsync<WrongExpectedVersionException>(async () =>
			await client.AppendToStreamAsync(streamB, StreamState.StreamRevision(0),
				[new EventData(Uuid.NewUuid(), "test", "{}"u8.ToArray())]));

		var positionAfterFailedAppend = await GetMaxPositionAsync(session.ConnectionString);
		Assert.Equal(positionAfterFirstAppend, positionAfterFailedAppend);

		await client.AppendToStreamAsync(streamB, StreamState.Any,
			[new EventData(Uuid.NewUuid(), "test", "{}"u8.ToArray())]);

		var positionAfterSecondAppend = await GetMaxPositionAsync(session.ConnectionString);
		Assert.True(positionAfterSecondAppend > positionAfterFailedAppend);
	}

	private static async Task<long> GetMaxPositionAsync(string connectionString) {
		await using var connection = new Npgsql.NpgsqlConnection(connectionString);
		await connection.OpenAsync();
		await using var command = connection.CreateCommand();
		command.CommandText = "SELECT COALESCE(MAX(position), 0) FROM messages;";
		return (long)(await command.ExecuteScalarAsync() ?? 0L);
	}
}
