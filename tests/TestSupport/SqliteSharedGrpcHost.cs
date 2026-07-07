using ReactiveDomain.StreamStore.Grpc;

namespace ReactiveDomain.StreamStore.Testing;

public sealed class SqliteSharedGrpcHost {
	private static readonly SemaphoreSlim InitLock = new(1, 1);
	private static SqliteSharedGrpcHost? _instance;

	public static SqliteSharedGrpcHost Instance => _instance
	                                                   ?? throw new InvalidOperationException(
		                                                   "Sqlite shared gRPC host has not been started.");

	public GrpcTestServer Server { get; private set; } = null!;
	public FileInfo DatabaseFile { get; private set; } = null!;
	public int Port { get; private set; }

	public static async Task<SqliteSharedGrpcHost> EnsureStartedAsync(
		CancellationToken cancellationToken = default) {
		if (_instance is not null) {
			return _instance;
		}

		await InitLock.WaitAsync(cancellationToken);
		try {
			if (_instance is not null) {
				return _instance;
			}

			var databaseFile = new FileInfo(Path.Combine(
				Path.GetTempPath(),
				$"streamstore_shared_{Environment.ProcessId}.db"));

			if (databaseFile.Exists) {
				databaseFile.Delete();
			}

			var storageOptions = StorageOptions.ForSqlite(databaseFile);
			var host = new SqliteSharedGrpcHost {
				DatabaseFile = databaseFile,
				Server = new GrpcTestServer(() =>
					GrpcTestServer.Build(
						storageOptions,
						SharedGrpcHostDefaults.MaxAppendSize,
						SharedGrpcHostDefaults.MaxEventSize))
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
