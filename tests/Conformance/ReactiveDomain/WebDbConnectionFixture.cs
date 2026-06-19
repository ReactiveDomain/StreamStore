using Microsoft.Extensions.Logging.Abstractions;
using PowerModels.Persistence;
using PowerModels.Persistence.Grpc;
using PowerModels.Persistence.Testing;
using SpreadsheetAdapter;
using IStreamStoreConnection = ReactiveDomain.IStreamStoreConnection;
using UserCredentials = ReactiveDomain.UserCredentials;

namespace PowerModels.Persistence.Tests;

// Hosts the database gRPC Streams service in-process and exposes a KurrentDBConnectionWrapper
// pointed at it as `Connection`. Conformance uses the shared gRPC host + database per backend.
public sealed class WebDbConnectionFixture : IAsyncLifetime {
	private KurrentDBConnectionWrapper _connection = null!;

	public IStreamStoreConnection Connection => _connection;

	public UserCredentials AdminCredentials { get; } = new("admin", "changeit");

	public async Task InitializeAsync() {
		if (StorageTarget.Backend == StorageBackend.Postgres) {
			var shared = await PostgresSharedGrpcHost.EnsureStartedAsync();
			_connection = new KurrentDBConnectionWrapper(
				"WebDbFixture",
				new Uri($"esdb://localhost:{shared.Port}/?tlsVerifyCert=false"),
				bearerToken: null,
				NullLogger.Instance);
		} else {
			var shared = await SqliteSharedGrpcHost.EnsureStartedAsync();
			_connection = new KurrentDBConnectionWrapper(
				"WebDbFixture",
				new Uri($"esdb://localhost:{shared.Port}/?tlsVerifyCert=false"),
				bearerToken: null,
				NullLogger.Instance);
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
