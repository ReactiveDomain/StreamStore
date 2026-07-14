using System.Text;
using KurrentDB.Client;
using Npgsql;
using ReactiveDomain.StreamStore.Grpc;
using ReactiveDomain.StreamStore.Testing;

namespace ReactiveDomain.StreamStore;

// Integration tests for header-scoped Postgres schema partitioning. The partition is selected by the
// `streamstore-partition` header (set by PostgresTestClient's interceptor); inside a schema names are stored
// prefix-free and reconstructed for the client. Partitions are auto-created on first use.
public class postgres_schema_partitioning {
	private static EventData Event(string type = "test") => new(Uuid.NewUuid(), type, "{}"u8.ToArray());

	// ReactiveDomain aggregate stream name: prefix.camelCaseName-{guid:N} (single dash, dashless id).
	private static string Aggregate(string prefixDotName) => $"{prefixDotName}-{Guid.NewGuid():N}";

	private static async Task<long> RowCountAsync(string connectionString, string schema) {
		await using var connection = new NpgsqlConnection(connectionString);
		await connection.OpenAsync();
		await using var command = connection.CreateCommand();
		command.CommandText = $"SELECT COUNT(*) FROM \"{schema}\".messages;";
		return (long)(await command.ExecuteScalarAsync() ?? 0L);
	}

	private static async Task<List<string>> IdOriginalsAsync(string connectionString, string schema) {
		await using var connection = new NpgsqlConnection(connectionString);
		await connection.OpenAsync();
		await using var command = connection.CreateCommand();
		command.CommandText = $"SELECT id_original FROM \"{schema}\".streams ORDER BY id_internal;";
		var names = new List<string>();
		await using var reader = await command.ExecuteReaderAsync();
		while (await reader.ReadAsync()) {
			names.Add(reader.GetString(0));
		}

		return names;
	}

	[Fact]
	public async Task prefixed_stream_lands_in_its_own_schema_with_clean_names() {
		await using var session = await PostgresTestSession.CreateAsync();
		var client = await PostgresTestClient.CreateAsync(session.Streams, "tenanta");

		var wire = Aggregate("tenanta.order");
		await client.AppendToStreamAsync(wire, StreamState.Any, [Event()]);

		Assert.True(await RowCountAsync(session.ConnectionString, "tenanta") > 0);
		Assert.Equal(0, await RowCountAsync(session.ConnectionString, "public"));

		// Stored names are prefix-free: order-{id} and $ce-order, never tenanta.*.
		var stored = await IdOriginalsAsync(session.ConnectionString, "tenanta");
		Assert.DoesNotContain(stored, name => name.Contains("tenanta."));
		Assert.Contains(stored, name => name.StartsWith("order-"));
		Assert.Contains("$ce-order", stored);
	}

	[Fact]
	public async Task read_back_reconstructs_the_prefixed_name() {
		await using var session = await PostgresTestSession.CreateAsync();
		var client = await PostgresTestClient.CreateAsync(session.Streams, "tenanta");

		var wire = Aggregate("tenanta.order");
		await client.AppendToStreamAsync(wire, StreamState.Any, [Event()]);

		var events = await client.ReadStreamAsync(Direction.Forwards, wire, StreamPosition.Start, 10).ToArrayAsync();
		Assert.Single(events);
		Assert.Equal(wire, events[0].Event.EventStreamId);
	}

	[Fact]
	public async Task category_and_event_type_are_reachable_within_the_shard() {
		await using var session = await PostgresTestSession.CreateAsync();
		var client = await PostgresTestClient.CreateAsync(session.Streams, "tenanta");

		var source = new EventData(Uuid.NewUuid(), "OrderPlaced", "{}"u8.ToArray());
		var wire = Aggregate("tenanta.order");
		await client.AppendToStreamAsync(wire, StreamState.Any, [source]);

		var byCategory = await client.ReadStreamAsync(Direction.Forwards, "$ce-tenanta.order",
			StreamPosition.Start, 10, resolveLinkTos: true).ToArrayAsync();
		Assert.Contains(byCategory, e => e.Event.EventId == source.EventId && e.Event.EventStreamId == wire);

		// $et-Type carries no prefix but is reachable because the header — not the name — routes it to the shard.
		var byType = await client.ReadStreamAsync(Direction.Forwards, "$et-OrderPlaced",
			StreamPosition.Start, 10, resolveLinkTos: true).ToArrayAsync();
		Assert.Contains(byType, e => e.Event.EventId == source.EventId);
	}

	[Fact]
	public async Task all_read_is_scoped_to_the_shard() {
		await using var session = await PostgresTestSession.CreateAsync();
		var tenant = await PostgresTestClient.CreateAsync(session.Streams, "tenanta");
		var noHeader = await PostgresTestClient.CreateAsync(session.Streams);

		var wire = Aggregate("tenanta.order");
		await tenant.AppendToStreamAsync(wire, StreamState.Any, [Event()]);

		var tenantAll = await tenant.ReadAllAsync(Direction.Forwards, Position.Start).ToArrayAsync();
		Assert.Contains(tenantAll, e => e.Event.EventStreamId == wire);

		// The default (no-header) connection sees only `public`, never the tenant's events.
		var publicAll = await noHeader.ReadAllAsync(Direction.Forwards, Position.Start).ToArrayAsync();
		Assert.DoesNotContain(publicAll, e => e.Event.EventStreamId == wire);
	}

	[Fact]
	public async Task tenant_data_is_invisible_without_the_header() {
		await using var session = await PostgresTestSession.CreateAsync();
		var tenant = await PostgresTestClient.CreateAsync(session.Streams, "tenanta");
		var noHeader = await PostgresTestClient.CreateAsync(session.Streams);

		var wire = Aggregate("tenanta.order");
		await tenant.AppendToStreamAsync(wire, StreamState.Any, [Event()]);

		var read = noHeader.ReadStreamAsync(Direction.Forwards, wire, StreamPosition.Start, 10);
		Assert.Equal(ReadState.StreamNotFound, await read.ReadState);
	}

	[Fact]
	public async Task partitions_have_independent_position_sequences() {
		await using var session = await PostgresTestSession.CreateAsync();
		var a = await PostgresTestClient.CreateAsync(session.Streams, "tenanta");
		var b = await PostgresTestClient.CreateAsync(session.Streams, "tenantb");

		var ra = await a.AppendToStreamAsync(Aggregate("tenanta.order"), StreamState.Any, [Event()]);
		var rb = await b.AppendToStreamAsync(Aggregate("tenantb.order"), StreamState.Any, [Event()]);

		// Each shard's first append occupies the same low positions in its own sequence; equal positions prove
		// the sequences are independent (a shared log would put the second append far past the first).
		Assert.Equal(ra.LogPosition.CommitPosition, rb.LogPosition.CommitPosition);
		Assert.True(ra.LogPosition.CommitPosition > 0);
	}

	[Fact]
	public async Task concurrent_appends_across_partitions_all_succeed() {
		await using var session = await PostgresTestSession.CreateAsync();
		var a = await PostgresTestClient.CreateAsync(session.Streams, "tenanta");
		var b = await PostgresTestClient.CreateAsync(session.Streams, "tenantb");

		var tasks = new List<Task>();
		for (var i = 0; i < 20; i++) {
			var client = i % 2 == 0 ? a : b;
			var prefix = i % 2 == 0 ? "tenanta.order" : "tenantb.order";
			tasks.Add(client.AppendToStreamAsync(Aggregate(prefix), StreamState.Any, [Event()]));
		}

		await Task.WhenAll(tasks);

		Assert.True(await RowCountAsync(session.ConnectionString, "tenanta") > 0);
		Assert.True(await RowCountAsync(session.ConnectionString, "tenantb") > 0);
	}

	[Fact]
	public async Task user_link_resolves_within_a_partition() {
		await using var session = await PostgresTestSession.CreateAsync();
		var client = await PostgresTestClient.CreateAsync(session.Streams, "tenanta");

		var source = Aggregate("tenanta.order");
		var sourceEvent = Event("OrderPlaced");
		await client.AppendToStreamAsync(source, StreamState.Any, [sourceEvent]);

		// The link payload carries the client's PREFIXED target name. The server must normalize it to the in-schema
		// name to resolve it at append time, then reconstruct the prefixed name when the resolved event is read back.
		var linkStream = Aggregate("tenanta.links");
		await client.AppendToStreamAsync(linkStream, StreamState.Any, [
			new EventData(Uuid.NewUuid(), SystemEventTypes.LinkTo, Encoding.UTF8.GetBytes($"0@{source}"),
				Array.Empty<byte>(), "application/octet-stream")
		]);

		var resolved = await client
			.ReadStreamAsync(Direction.Forwards, linkStream, StreamPosition.Start, 10, resolveLinkTos: true)
			.ToArrayAsync();

		var single = Assert.Single(resolved);
		Assert.True(single.IsResolved);
		Assert.Equal(sourceEvent.EventId, single.Event.EventId);
		Assert.Equal(source, single.Event.EventStreamId);
	}

	[Fact]
	public async Task invalid_partition_identifier_is_rejected() {
		await using var session = await PostgresTestSession.CreateAsync();
		var client = await PostgresTestClient.CreateAsync(session.Streams, "bad-name");

		var ex = await Assert.ThrowsAnyAsync<Exception>(async () =>
			await client.AppendToStreamAsync(Aggregate("bad-name.order"), StreamState.Any, [Event()]));
		Assert.Contains("partition", ex.Message, StringComparison.OrdinalIgnoreCase);
	}

	[Fact]
	public async Task restart_rehydrates_per_schema_position_counters() {
		var admin = PostgresAdminConnection.Require();
		var (connectionString, databaseName) = await PostgresTestDatabase.CreateUniqueAsync(admin);
		var wire = Aggregate("tenanta.order");
		try {
			using (var streams = new Grpc.Streams(StorageOptions.ForPostgres(connectionString).CreateEngine(),
				       new Microsoft.Extensions.Internal.SystemClock(),
				       Microsoft.Extensions.Logging.Abstractions.NullLoggerFactory.Instance
					       .CreateLogger<Grpc.Streams>())) {
				var client = await PostgresTestClient.CreateAsync(streams, "tenanta");
				await client.AppendToStreamAsync(wire, StreamState.Any, [Event()]);
			}

			using (var restarted = new Grpc.Streams(StorageOptions.ForPostgres(connectionString).CreateEngine(),
				       new Microsoft.Extensions.Internal.SystemClock(),
				       Microsoft.Extensions.Logging.Abstractions.NullLoggerFactory.Instance
					       .CreateLogger<Grpc.Streams>())) {
				var client = await PostgresTestClient.CreateAsync(restarted, "tenanta");
				var append = await client.AppendToStreamAsync(wire, StreamState.Any, [Event()]);
				// First append filled tenanta positions 1..3 (user + $et + $ce). After restart the tenant counter
				// resumes from its own MAX, so the second batch continues past 3 (a reset would collide on the PK).
				Assert.True(append.LogPosition.CommitPosition > 3);
			}
		} finally {
			await PostgresTestDatabase.DropAsync(admin, databaseName);
		}
	}
}
