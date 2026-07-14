using System.Diagnostics;
using System.Runtime.CompilerServices;
using System.Text;
using KurrentDB.Client;
using ReactiveDomain.StreamStore.Grpc;
using ReactiveDomain.StreamStore.Testing;

namespace ReactiveDomain.StreamStore;

public abstract class ESDBClientFixture : IAsyncLifetime {
	public const string TestEventType = "-";
	public const int DefaultMaxAppendSize = SharedGrpcHostDefaults.MaxAppendSize;
	public const int DefaultMaxEventSize = SharedGrpcHostDefaults.MaxEventSize;

	private readonly IList<IDisposable> _disposables;
	private GrpcTestServer? _ownedTestServer;
	private int _port;
	private string? _targetConnectionString;
	private string? _isolatedDatabaseFile;
	private string? _isolatedDataDirectory;
	private string? _postgresAdminConnectionString;
	private string? _postgresDatabaseName;

	public GrpcTestServer TestServer => UsesExternalTarget
		? throw new InvalidOperationException("External KurrentDB target does not host a local GrpcTestServer.")
		: _ownedTestServer ?? SharedTestServer;

	private GrpcTestServer SharedTestServer => StorageTarget.Backend switch {
		StorageBackend.Postgres => PostgresSharedGrpcHost.Instance.Server,
		StorageBackend.SqliteMulti => SqliteMultiSharedGrpcHost.Instance.Server,
		_ => SqliteSharedGrpcHost.Instance.Server
	};

	protected KurrentDBClientSettings Settings { get; private set; } = null!;
	public KurrentDBClient Client { get; private set; } = null!;

	protected virtual int MaxAppendSize => DefaultMaxAppendSize;
	protected virtual int MaxEventSize => DefaultMaxEventSize;
	internal Grpc.Streams Streams => UsesExternalTarget
		? throw new InvalidOperationException("External KurrentDB target does not expose StreamStore internals.")
		: TestServer.Streams;
	protected virtual int MaxDiscoverAttempts => 20;

	// Stop/start and custom server limits need a private host on an isolated store.
	protected virtual bool RequiresPrivateTestServer => false;

	// Empty-database edge cases need an isolated store with no shared test data.
	protected virtual bool RequiresDedicatedDatabase => false;

	protected string? PostgresConnectionString { get; set; }
	protected bool UsesExternalTarget => StorageTarget.UseExternalKurrentDb;

	private bool UseSharedHost => !UseIsolatedHost;

	private bool UseIsolatedHost =>
		RequiresPrivateTestServer ||
		RequiresDedicatedDatabase ||
		MaxAppendSize != DefaultMaxAppendSize ||
		MaxEventSize != DefaultMaxEventSize;

	protected virtual StorageOptions CreateStorageOptions() => StorageTarget.Backend switch {
		StorageBackend.Postgres => StorageOptions.ForPostgres(PostgresConnectionString!),
		StorageBackend.SqliteMulti => StorageOptions.ForSqliteMultiDb(
			new DirectoryInfo(_isolatedDataDirectory!), StorageTarget.Partition),
		_ => StorageOptions.ForSqlite(new FileInfo(_isolatedDatabaseFile!))
	};

	protected ESDBClientFixture() {
		_disposables = new List<IDisposable>();
	}

	private WebApplication BuildServer() =>
		GrpcTestServer.Build(CreateStorageOptions(), MaxAppendSize, MaxEventSize, _port);

	protected abstract Task Given();
	protected abstract Task When();

	public IEnumerable<EventData> CreateTestEvents(int count = 1, string? type = null, int metadataSize = 1)
		=> Enumerable.Range(0, count).Select(index => CreateTestEvent(index, type ?? TestEventType, metadataSize));

	protected static EventData CreateTestEvent(int index) => CreateTestEvent(index, TestEventType, 1);

	protected static EventData CreateTestEvent(int index, string type, int metadataSize)
		=> new(
			eventId: Uuid.NewUuid(),
			type: type,
			data: Encoding.UTF8.GetBytes($@"{{""x"":{index}}}"),
			metadata: Encoding.UTF8.GetBytes("\"" + new string('$', metadataSize) + "\""));

	public virtual async Task InitializeAsync() {
		if (UsesExternalTarget) {
			if (UseIsolatedHost) {
				throw new InvalidOperationException(
					"PrivateServer and DedicatedDatabase test modes are not supported for the external KurrentDB target.");
			}

			_targetConnectionString = KurrentDbConnection.Require();
			Settings = CreateSettings();
			Client = new KurrentDBClient(Settings);
			await Given().WithTimeout(TimeSpan.FromMinutes(5));
			await When().WithTimeout(TimeSpan.FromMinutes(5));
			return;
		}

		if (UseSharedHost) {
			if (StorageTarget.Backend == StorageBackend.Postgres) {
				var shared = await PostgresSharedGrpcHost.EnsureStartedAsync();
				PostgresConnectionString = shared.ConnectionString;
				_port = shared.Port;
			} else if (StorageTarget.Backend == StorageBackend.SqliteMulti) {
				var shared = await SqliteMultiSharedGrpcHost.EnsureStartedAsync(StorageTarget.Partition!);
				_port = shared.Port;
			} else {
				var shared = await SqliteSharedGrpcHost.EnsureStartedAsync();
				_port = shared.Port;
			}
		} else {
			if (StorageTarget.Backend == StorageBackend.Postgres) {
				_postgresAdminConnectionString = PostgresAdminConnection.Require();
				var (connectionString, databaseName) =
					await PostgresTestDatabase.CreateUniqueAsync(_postgresAdminConnectionString);
				PostgresConnectionString = connectionString;
				_postgresDatabaseName = databaseName;
			} else if (StorageTarget.Backend == StorageBackend.SqliteMulti) {
				_isolatedDataDirectory = Directory.CreateTempSubdirectory("ssmulti_").FullName;
			} else {
				_isolatedDatabaseFile = Path.GetTempFileName();
			}

			_ownedTestServer = new GrpcTestServer(BuildServer);
			await _ownedTestServer.StartAsync().WithTimeout(TimeSpan.FromMinutes(5));
			_port = _ownedTestServer.BoundPort;
		}

		Settings = CreateSettings();
		Client = new KurrentDBClient(Settings);
		await Given().WithTimeout(TimeSpan.FromMinutes(5));
		await When().WithTimeout(TimeSpan.FromMinutes(5));
	}

	private KurrentDBClientSettings CreateSettings() {
		var connectionString = _targetConnectionString ?? $"esdb://localhost:{_port}/?tlsVerifyCert=false";
		var settings = KurrentDBClientSettings.Create(connectionString);

		settings.DefaultDeadline = Debugger.IsAttached
			? null
			: TimeSpan.FromSeconds(30);

		settings.ConnectivitySettings.MaxDiscoverAttempts = MaxDiscoverAttempts;
		settings.ConnectivitySettings.DiscoveryInterval = TimeSpan.FromSeconds(1);

		// Under a partitioned target every connection is bound to the target's id, exactly like a partition-bound
		// ReactiveDomain connection: one interceptor stamps the `streamstore-partition` header on every call.
		if (StorageTarget.Partition is { } partition) {
			settings.Interceptors = [new PartitionInterceptor(partition)];
		}

		ConfigureSettings(settings);

		return settings;
	}

	protected virtual void ConfigureSettings(KurrentDBClientSettings settings) {
	}

	public virtual async Task DisposeAsync() {
		foreach (var disposable in _disposables) {
			disposable.Dispose();
		}

		await Client.DisposeAsync();

		if (_ownedTestServer is not null) {
			await _ownedTestServer.DisposeAsync();
		}

		if (_postgresAdminConnectionString is { } admin && _postgresDatabaseName is { } databaseName) {
			await PostgresTestDatabase.DropAsync(admin, databaseName);
		}

		if (_isolatedDatabaseFile is { } databaseFile) {
			for (var i = 0; i < 5; i++) {
				try {
					if (File.Exists(databaseFile)) {
						File.Delete(databaseFile);
					}

					break;
				} catch (IOException) {
					await Task.Delay(100);
				}
			}
		}

		if (_isolatedDataDirectory is { } dataDirectory) {
			for (var i = 0; i < 5; i++) {
				try {
					if (Directory.Exists(dataDirectory)) {
						Directory.Delete(dataDirectory, recursive: true);
					}

					break;
				} catch (IOException) {
					await Task.Delay(100);
				} catch (UnauthorizedAccessException) {
					await Task.Delay(100);
				}
			}
		}
	}

	// Stream names carry the partition prefix under a partitioned target, mirroring how a partition-bound
	// ReactiveDomain connection names its streams (`{partition}.{name}` on the wire, prefix-free in storage).
	public string GetStreamName([CallerMemberName] string? testMethod = null) {
		var type = GetType();

		return QualifyStreamName($"{type.DeclaringType?.Name}.{testMethod ?? "unknown"}");
	}

	// For fixtures that construct raw stream names instead of using GetStreamName.
	public static string QualifyStreamName(string name) =>
		StorageTarget.Partition is { } partition ? $"{partition}.{name}" : name;
}

