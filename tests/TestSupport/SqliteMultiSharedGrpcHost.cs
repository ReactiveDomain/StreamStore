using ReactiveDomain.StreamStore.Grpc;

namespace ReactiveDomain.StreamStore.Testing;

// Shared multi-database SQLite host for the conformance suite running under a non-default partition id
// (API.Grpc.SqliteMulti). One host per test process over a temp data directory; the suite's clients all stamp the
// same id, so the shared database is that id's {id}.db.
public sealed class SqliteMultiSharedGrpcHost {
	private static readonly SemaphoreSlim InitLock = new(1, 1);
	private static SqliteMultiSharedGrpcHost? _instance;

	public static SqliteMultiSharedGrpcHost Instance => _instance
	                                                        ?? throw new InvalidOperationException(
		                                                        "SqliteMulti shared gRPC host has not been started.");

	public GrpcTestServer Server { get; private set; } = null!;
	public DirectoryInfo DataDirectory { get; private set; } = null!;
	public int Port { get; private set; }

	public static async Task<SqliteMultiSharedGrpcHost> EnsureStartedAsync(string partition,
		CancellationToken cancellationToken = default) {
		if (_instance is not null) {
			return _instance;
		}

		await InitLock.WaitAsync(cancellationToken);
		try {
			if (_instance is not null) {
				return _instance;
			}

			var dataDirectory = new DirectoryInfo(Path.Combine(
				Path.GetTempPath(),
				$"streamstore_shared_multi_{Environment.ProcessId}"));

			if (dataDirectory.Exists) {
				dataDirectory.Delete(recursive: true);
			}

			var storageOptions = StorageOptions.ForSqliteMultiDb(dataDirectory, partition);
			var host = new SqliteMultiSharedGrpcHost {
				DataDirectory = dataDirectory,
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
