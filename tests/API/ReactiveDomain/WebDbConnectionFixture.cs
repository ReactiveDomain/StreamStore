using Microsoft.Extensions.Logging.Abstractions;
using ReactiveDomain.StreamStore;
using ReactiveDomain.StreamStore.Grpc;
using ReactiveDomain.StreamStore.Testing;
using SpreadsheetAdapter;
using IStreamStoreConnection = ReactiveDomain.IStreamStoreConnection;
using UserCredentials = ReactiveDomain.UserCredentials;

namespace ReactiveDomain.StreamStore.Tests;

// Hosts the database gRPC Streams service in-process and exposes an ESDBConnectionWrapper
// pointed at it as `Connection`. The API suite uses the shared gRPC host + database per backend.
public sealed class WebDbConnectionFixture : IAsyncLifetime {
	private IStreamStoreConnection _connection = null!;

	public IStreamStoreConnection Connection => _connection;

	public UserCredentials AdminCredentials { get; } = new("admin", "changeit");

	public async Task InitializeAsync() {
		if (StorageTarget.UseLocalDataStore) {
			// The LocalDataStore (ReactiveDomain.StreamStore.DataStore) implements IStreamStoreConnection
			// directly and in-process, so there is no gRPC host or web DB to point at — exercise it raw.
			var dataStore = new DataStore("WebDbFixture");
			dataStore.Connect();
			_connection = dataStore;
		} else if (StorageTarget.UseExternalKurrentDb) {
			var connectionString = KurrentDbConnection.Require();
			_connection = new ESDBConnectionWrapper(
				"WebDbFixture",
				new Uri(connectionString),
				bearerToken: null,
				NullLogger.Instance);
		} else if (StorageTarget.Backend == StorageBackend.Postgres) {
			var shared = await PostgresSharedGrpcHost.EnsureStartedAsync();
			// Optional: run the whole conformance suite bound to a partition. Every conformance stream uses the
			// "UnitTest" prefix (PrefixedCamelCaseStreamNameBuilder), so STREAMSTORE_TEST_PARTITION=unittest makes
			// every test route to that dedicated schema; unset leaves it on the default `public` schema.
			var partition = Environment.GetEnvironmentVariable("STREAMSTORE_TEST_PARTITION");
			_connection = new ESDBConnectionWrapper(
				"WebDbFixture",
				new Uri($"esdb://localhost:{shared.Port}/?tlsVerifyCert=false"),
				bearerToken: null,
				NullLogger.Instance,
				string.IsNullOrWhiteSpace(partition) ? null : partition);
		} else {
			var shared = await SqliteSharedGrpcHost.EnsureStartedAsync();
			_connection = new ESDBConnectionWrapper(
				"WebDbFixture",
				new Uri($"esdb://localhost:{shared.Port}/?tlsVerifyCert=false"),
				bearerToken: null,
				NullLogger.Instance);
		}

		WarmUp(_connection);
	}

	// The shared connection cold-starts its HTTP/2 channel on first use; the first calls can race and fail
	// with transient "Unavailable"/handshake errors before the channel stabilizes — which otherwise surfaces
	// as whole test classes failing in their constructors (which seed events). Mirror ReactiveDomain's
	// EventStoreConnectionManager: poll a read on this very connection until it round-trips. Reading a
	// non-existent stream returns a StreamNotFoundSlice without throwing once the channel is live.
	private static void WarmUp(IStreamStoreConnection connection) {
		const int maxAttempts = 50;
		for (var attempt = 1; ; attempt++) {
			try {
				connection.ReadStreamForward("warmup-probe-stream", 0, 1);
				return;
			} catch when (attempt < maxAttempts) {
				Thread.Sleep(100);
			}
		}
	}

	public Task DisposeAsync() {
		_connection?.Dispose();
		return Task.CompletedTask;
	}
}

[CollectionDefinition(Name, DisableParallelization = true)]
public sealed class WebDbCollection : ICollectionFixture<WebDbConnectionFixture> {
	public const string Name = "WebDb";
}
