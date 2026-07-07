using ReactiveDomain.StreamStore.Grpc;

namespace ReactiveDomain.StreamStore.Testing;

public sealed class PostgresSharedGrpcHost {
	public const int MaxAppendSize = SharedGrpcHostDefaults.MaxAppendSize;
	public const int MaxEventSize = SharedGrpcHostDefaults.MaxEventSize;

	private static readonly SemaphoreSlim InitLock = new(1, 1);
	private static PostgresSharedGrpcHost? _instance;

	public static PostgresSharedGrpcHost Instance => _instance
	                                                   ?? throw new InvalidOperationException(
		                                                   "Postgres shared gRPC host has not been started.");

	public GrpcTestServer Server { get; private set; } = null!;
	public string ConnectionString { get; private set; } = null!;
	public int Port { get; private set; }

	public static async Task<PostgresSharedGrpcHost> EnsureStartedAsync(
		CancellationToken cancellationToken = default) {
		if (_instance is not null) {
			return _instance;
		}

		await InitLock.WaitAsync(cancellationToken);
		try {
			if (_instance is not null) {
				return _instance;
			}

			var admin = PostgresAdminConnection.Require();
			var connectionString = await PostgresTestDatabase.GetOrCreateSharedConnectionStringAsync(
				admin, cancellationToken);
			var storageOptions = StorageOptions.ForPostgres(connectionString);
			var host = new PostgresSharedGrpcHost {
				ConnectionString = connectionString,
				Server = new GrpcTestServer(() =>
					GrpcTestServer.Build(storageOptions, MaxAppendSize, MaxEventSize))
			};
			await host.Server.StartAsync(cancellationToken);
			host.Port = host.Server.BoundPort;
			_instance = host;
			return host;
		} finally {
			InitLock.Release();
		}
	}
}
