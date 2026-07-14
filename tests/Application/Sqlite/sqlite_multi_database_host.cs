using System.Diagnostics;
using System.Net;
using System.Net.Sockets;
using System.Text;
using Grpc.Core;
using KurrentDB.Client;
using Microsoft.AspNetCore.Server.Kestrel.Core;
using Microsoft.Data.Sqlite;
using ReactiveDomain.StreamStore.Grpc;
using ReactiveDomain.StreamStore.Storage;

namespace ReactiveDomain.StreamStore;

// Integration tests for the multi-database SQLite host (MultiDbStreams): the `streamstore-partition` header selects
// the database, each id is a self-contained {file + engine + Streams} provisioned on first use, an absent header
// routes to the default streamstore.db, and name semantics on the wire are identical to a Postgres schema shard
// (mirrors postgres_schema_partitioning).
public class sqlite_multi_database_host {
	private static EventData Event(string type = "test") => new(Uuid.NewUuid(), type, "{}"u8.ToArray());

	// ReactiveDomain aggregate stream name: prefix.camelCaseName-{guid:N} (single dash, dashless id).
	private static string Aggregate(string prefixDotName) => $"{prefixDotName}-{Guid.NewGuid():N}";

	private static List<string> IdOriginals(string databaseFile) {
		using var connection = new SqliteConnection(new SqliteConnectionStringBuilder {
			DataSource = databaseFile,
			Mode = SqliteOpenMode.ReadOnly,
			Pooling = false
		}.ToString());
		connection.Open();
		using var command = connection.CreateCommand();
		command.CommandText = "SELECT id_original FROM streams ORDER BY id_internal;";
		var names = new List<string>();
		using var reader = command.ExecuteReader();
		while (reader.Read()) {
			names.Add(reader.GetString(0));
		}

		return names;
	}

	private static long MessageCount(string databaseFile) {
		using var connection = new SqliteConnection(new SqliteConnectionStringBuilder {
			DataSource = databaseFile,
			Mode = SqliteOpenMode.ReadOnly,
			Pooling = false
		}.ToString());
		connection.Open();
		using var command = connection.CreateCommand();
		command.CommandText = "SELECT COUNT(*) FROM messages;";
		return (long)(command.ExecuteScalar() ?? 0L);
	}

	[Fact]
	public async Task prefixed_stream_lands_in_its_own_database_with_clean_names() {
		await using var session = await MultiDbHostSession.CreateAsync();
		var client = await session.ClientAsync("tenanta");

		var wire = Aggregate("tenanta.order");
		await client.AppendToStreamAsync(wire, StreamState.Any, [Event()]);

		Assert.True(File.Exists(session.DbPath("tenanta")));
		Assert.True(MessageCount(session.DbPath("tenanta")) > 0);
		Assert.Equal(0, MessageCount(session.DbPath("streamstore")));

		// Stored names are prefix-free: order-{id} and $ce-order, never tenanta.*.
		var stored = IdOriginals(session.DbPath("tenanta"));
		Assert.DoesNotContain(stored, name => name.Contains("tenanta."));
		Assert.Contains(stored, name => name.StartsWith("order-"));
		Assert.Contains("$ce-order", stored);
	}

	[Fact]
	public async Task read_back_reconstructs_the_prefixed_name() {
		await using var session = await MultiDbHostSession.CreateAsync();
		var client = await session.ClientAsync("tenanta");

		var wire = Aggregate("tenanta.order");
		await client.AppendToStreamAsync(wire, StreamState.Any, [Event()]);

		var events = await client.ReadStreamAsync(Direction.Forwards, wire, StreamPosition.Start, 10).ToArrayAsync();
		Assert.Single(events);
		Assert.Equal(wire, events[0].Event.EventStreamId);
	}

	[Fact]
	public async Task category_and_event_type_are_reachable_within_the_database() {
		await using var session = await MultiDbHostSession.CreateAsync();
		var client = await session.ClientAsync("tenanta");

		var source = new EventData(Uuid.NewUuid(), "OrderPlaced", "{}"u8.ToArray());
		var wire = Aggregate("tenanta.order");
		await client.AppendToStreamAsync(wire, StreamState.Any, [source]);

		var byCategory = await client.ReadStreamAsync(Direction.Forwards, "$ce-tenanta.order",
			StreamPosition.Start, 10, resolveLinkTos: true).ToArrayAsync();
		Assert.Contains(byCategory, e => e.Event.EventId == source.EventId && e.Event.EventStreamId == wire);

		// $et-Type carries no prefix but is reachable because the header — not the name — routes it to the database.
		var byType = await client.ReadStreamAsync(Direction.Forwards, "$et-OrderPlaced",
			StreamPosition.Start, 10, resolveLinkTos: true).ToArrayAsync();
		Assert.Contains(byType, e => e.Event.EventId == source.EventId);
	}

	[Fact]
	public async Task all_read_is_scoped_to_the_database() {
		await using var session = await MultiDbHostSession.CreateAsync();
		var tenant = await session.ClientAsync("tenanta");
		var noHeader = await session.ClientAsync();

		var wire = Aggregate("tenanta.order");
		await tenant.AppendToStreamAsync(wire, StreamState.Any, [Event()]);

		var tenantAll = await tenant.ReadAllAsync(Direction.Forwards, Position.Start).ToArrayAsync();
		Assert.Contains(tenantAll, e => e.Event.EventStreamId == wire);

		// The default (no-header) connection sees only streamstore.db, never the tenant's events.
		var publicAll = await noHeader.ReadAllAsync(Direction.Forwards, Position.Start).ToArrayAsync();
		Assert.DoesNotContain(publicAll, e => e.Event.EventStreamId == wire);
	}

	[Fact]
	public async Task no_header_routes_to_the_default_database_with_names_unchanged() {
		await using var session = await MultiDbHostSession.CreateAsync();
		var client = await session.ClientAsync();

		var wire = Aggregate("plain.order");
		await client.AppendToStreamAsync(wire, StreamState.Any, [Event()]);

		// Default database = today's single-database host: streamstore.db, names stored and returned verbatim.
		Assert.Contains(wire, IdOriginals(session.DbPath("streamstore")));
		var events = await client.ReadStreamAsync(Direction.Forwards, wire, StreamPosition.Start, 10).ToArrayAsync();
		Assert.Equal(wire, Assert.Single(events).Event.EventStreamId);
	}

	[Fact]
	public async Task databases_have_independent_position_sequences() {
		await using var session = await MultiDbHostSession.CreateAsync();
		var a = await session.ClientAsync("tenanta");
		var b = await session.ClientAsync("tenantb");

		var ra = await a.AppendToStreamAsync(Aggregate("tenanta.order"), StreamState.Any, [Event()]);
		var rb = await b.AppendToStreamAsync(Aggregate("tenantb.order"), StreamState.Any, [Event()]);

		// Each database's first append occupies the same low positions in its own sequence; equal positions prove
		// the sequences are independent (a shared log would put the second append far past the first).
		Assert.Equal(ra.LogPosition.CommitPosition, rb.LogPosition.CommitPosition);
		Assert.True(ra.LogPosition.CommitPosition > 0);
	}

	[Fact]
	public async Task concurrent_appends_across_databases_all_succeed() {
		await using var session = await MultiDbHostSession.CreateAsync();
		var a = await session.ClientAsync("tenanta");
		var b = await session.ClientAsync("tenantb");

		var tasks = new List<Task>();
		for (var i = 0; i < 20; i++) {
			var client = i % 2 == 0 ? a : b;
			var prefix = i % 2 == 0 ? "tenanta.order" : "tenantb.order";
			tasks.Add(client.AppendToStreamAsync(Aggregate(prefix), StreamState.Any, [Event()]));
		}

		await Task.WhenAll(tasks);

		Assert.True(MessageCount(session.DbPath("tenanta")) > 0);
		Assert.True(MessageCount(session.DbPath("tenantb")) > 0);
	}

	[Fact]
	public async Task user_link_resolves_within_a_database() {
		await using var session = await MultiDbHostSession.CreateAsync();
		var client = await session.ClientAsync("tenanta");

		var source = Aggregate("tenanta.order");
		var sourceEvent = Event("OrderPlaced");
		await client.AppendToStreamAsync(source, StreamState.Any, [sourceEvent]);

		// The link payload carries the client's PREFIXED target name. The server must normalize it to the stored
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
	public async Task stream_name_filters_use_client_names() {
		await using var session = await MultiDbHostSession.CreateAsync();
		var client = await session.ClientAsync("tenanta");

		var match = Aggregate("tenanta.flt");
		var noise = Aggregate("tenanta.other");
		await client.AppendToStreamAsync(match, StreamState.Any, [Event()]);
		await client.AppendToStreamAsync(noise, StreamState.Any, [Event()]);

		// Filter terms are client (prefixed) names, exactly like every other stream name on the wire; the server
		// normalizes them to the stored form before matching.
		var byPrefix = await client.ReadAllAsync(Direction.Forwards, Position.Start,
			StreamFilter.Prefix("tenanta.flt")).ToArrayAsync();
		Assert.Contains(byPrefix, e => e.Event.EventStreamId == match);
		Assert.DoesNotContain(byPrefix, e => e.Event.EventStreamId == noise);

		var byRegex = await client.ReadAllAsync(Direction.Forwards, Position.Start,
			StreamFilter.RegularExpression(@"^tenanta\.flt")).ToArrayAsync();
		Assert.Contains(byRegex, e => e.Event.EventStreamId == match);
		Assert.DoesNotContain(byRegex, e => e.Event.EventStreamId == noise);
	}

	[Fact]
	public async Task invalid_database_id_is_rejected() {
		await using var session = await MultiDbHostSession.CreateAsync();
		var client = await session.ClientAsync("bad-name");

		var ex = await Assert.ThrowsAnyAsync<Exception>(async () =>
			await client.AppendToStreamAsync(Aggregate("bad-name.order"), StreamState.Any, [Event()]));
		Assert.Contains("partition", ex.Message, StringComparison.OrdinalIgnoreCase);
		Assert.False(File.Exists(session.DbPath("bad-name")));
	}

	[Fact]
	public async Task reserved_default_name_is_rejected() {
		await using var session = await MultiDbHostSession.CreateAsync();
		var client = await session.ClientAsync("streamstore");

		// `streamstore` would collide with the default database's file; the id is reserved.
		var ex = await Assert.ThrowsAnyAsync<Exception>(async () =>
			await client.AppendToStreamAsync(Aggregate("streamstore.order"), StreamState.Any, [Event()]));
		Assert.Contains("partition", ex.Message, StringComparison.OrdinalIgnoreCase);
	}

	[Fact]
	public async Task database_file_is_provisioned_on_first_use() {
		await using var session = await MultiDbHostSession.CreateAsync();
		Assert.False(File.Exists(session.DbPath("fresh")));

		// The first request carrying the id — the client warm-up read here — provisions the database.
		_ = await session.ClientAsync("fresh");
		Assert.True(File.Exists(session.DbPath("fresh")));
	}

	[Fact]
	public async Task startup_pre_provisions_configured_databases() {
		await using var session = await MultiDbHostSession.CreateAsync(preProvision: ["seeded"]);
		Assert.True(File.Exists(session.DbPath("seeded")));
	}

	[Fact]
	public async Task restart_rehydrates_per_database_position_counters() {
		var dataDir = new DirectoryInfo(Path.Combine(Path.GetTempPath(), $"ssmulti_{Guid.NewGuid():N}"));
		var wire = Aggregate("tenanta.order");
		try {
			await using (var session = await MultiDbHostSession.CreateAsync(dataDir)) {
				var client = await session.ClientAsync("tenanta");
				await client.AppendToStreamAsync(wire, StreamState.Any, [Event()]);
			}

			await using (var restarted = await MultiDbHostSession.CreateAsync(dataDir)) {
				var client = await restarted.ClientAsync("tenanta");
				var append = await client.AppendToStreamAsync(wire, StreamState.Any, [Event()]);
				// First append filled positions 1..3 (user + $et + $ce). After restart the counter resumes from the
				// database's own MAX, so the second batch continues past 3 (a reset would collide on the PK).
				Assert.True(append.LogPosition.CommitPosition > 3);
			}
		} finally {
			MultiDbHostSession.TryDeleteDirectory(dataDir);
		}
	}
}

// One Kestrel host over a MultiDbStreams singleton (registered through the product's AddStreamStoreSqliteMultiDb),
// with per-partition clients — the SQLite analog of PostgresTestSession + PostgresTestClient.
internal sealed class MultiDbHostSession : IAsyncDisposable {
	private readonly WebApplication _app;
	private readonly bool _ownsDataDir;
	private readonly List<KurrentDBClient> _clients = [];
	private readonly int _port;

	public DirectoryInfo DataDir { get; }

	private MultiDbHostSession(WebApplication app, DirectoryInfo dataDir, bool ownsDataDir, int port) {
		_app = app;
		DataDir = dataDir;
		_ownsDataDir = ownsDataDir;
		_port = port;
	}

	public MultiDbStreams Streams => _app.Services.GetRequiredService<MultiDbStreams>();

	public string DbPath(string name) => Path.Combine(DataDir.FullName, $"{name}.db");

	public static Task<MultiDbHostSession> CreateAsync(IReadOnlyList<string>? preProvision = null) =>
		CreateAsync(new DirectoryInfo(Path.Combine(Path.GetTempPath(), $"ssmulti_{Guid.NewGuid():N}")), preProvision,
			ownsDataDir: true);

	public static Task<MultiDbHostSession> CreateAsync(DirectoryInfo dataDir,
		IReadOnlyList<string>? preProvision = null) =>
		CreateAsync(dataDir, preProvision, ownsDataDir: false);

	private static async Task<MultiDbHostSession> CreateAsync(DirectoryInfo dataDir,
		IReadOnlyList<string>? preProvision, bool ownsDataDir) {
		var port = GetFreePort();
		var builder = WebApplication.CreateBuilder();
		builder.Logging.ClearProviders();
		builder.WebHost.ConfigureKestrel(kestrel => kestrel
			.ListenAnyIP(port, listen => {
				listen.UseHttps();
				listen.Protocols = HttpProtocols.Http2;
			}));
		builder.Services.AddGrpc();
		builder.Services.AddStreamStoreSqliteMultiDb(dataDir, preProvision);

		var app = builder.Build();
		app.MapGrpcService<MultiDbStreams>();
		await app.StartAsync();

		// Construct the singleton eagerly so the default database (and any pre-seeds) exist before the first call.
		_ = app.Services.GetRequiredService<MultiDbStreams>();

		return new MultiDbHostSession(app, dataDir, ownsDataDir, port);
	}

	// When partition is supplied the client stamps the `streamstore-partition` header on every call (as a real
	// partition-bound ReactiveDomain connection would), so the host routes to that database.
	public async Task<KurrentDBClient> ClientAsync(string? partition = null) {
		var settings = KurrentDBClientSettings.Create($"esdb://localhost:{_port}/?tlsVerifyCert=false");
		// Mirror PostgresTestClient: each test spins up its own Kestrel host, so the client must tolerate the
		// cold-start discovery/first-call under CI load rather than eating the client's short default deadline.
		settings.DefaultDeadline = Debugger.IsAttached ? null : TimeSpan.FromSeconds(30);
		settings.ConnectivitySettings.MaxDiscoverAttempts = 20;
		settings.ConnectivitySettings.DiscoveryInterval = TimeSpan.FromSeconds(1);
		if (partition is not null) {
			settings.Interceptors = [new PartitionInterceptor(partition)];
		}

		var client = new KurrentDBClient(settings);
		_clients.Add(client);

		// Warm up the channel before the test's first real call (see PostgresTestClient for the rationale). Retry
		// only while the transport itself is not ready; any actual server response (missing stream, invalid
		// partition, …) means the channel is warm.
		for (var attempt = 1; ; attempt++) {
			try {
				await client.ReadStreamAsync(Direction.Forwards, "warmup-probe", StreamPosition.Start, maxCount: 1)
					.ToArrayAsync();
				break;
			} catch (RpcException rpc) when (attempt < 50 &&
			                                rpc.StatusCode is StatusCode.DeadlineExceeded or StatusCode.Unavailable) {
				await Task.Delay(100);
			} catch {
				break; // the server responded — the channel is ready
			}
		}

		return client;
	}

	public async ValueTask DisposeAsync() {
		foreach (var client in _clients) {
			await client.DisposeAsync();
		}

		await _app.StopAsync();
		await _app.DisposeAsync();

		// Pooled read connections release on engine dispose lazily; retry for Windows file-lock latency.
		SqliteConnection.ClearAllPools();
		if (_ownsDataDir) {
			TryDeleteDirectory(DataDir);
		}
	}

	public static void TryDeleteDirectory(DirectoryInfo directory) {
		for (var i = 0; i < 5; i++) {
			try {
				if (directory.Exists) {
					directory.Delete(recursive: true);
				}

				return;
			} catch (IOException) {
				Thread.Sleep(100);
			} catch (UnauthorizedAccessException) {
				Thread.Sleep(100);
			}
		}
	}

	private static int GetFreePort() {
		using var listener = new TcpListener(IPAddress.Loopback, 0);
		listener.Start();
		var port = ((IPEndPoint)listener.LocalEndpoint).Port;
		listener.Stop();
		return port;
	}
}
