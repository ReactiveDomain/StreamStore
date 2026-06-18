using System.Diagnostics;
using System.Runtime.CompilerServices;
using System.Text;
using KurrentDB.Client;
using Microsoft.AspNetCore.Hosting.Server;
using Microsoft.AspNetCore.Hosting.Server.Features;
using Microsoft.AspNetCore.Server.Kestrel.Core;
using Microsoft.Extensions.Internal;

namespace PowerModels.Persistence;

public abstract class KurrentDBClientFixture : IAsyncLifetime {
	public const string TestEventType = "-";

	private readonly IList<IDisposable> _disposables;

	// Bound lazily: the server is started on port 0 so Kestrel atomically picks a free port (avoiding the
	// classic reserve-then-release race that collided under parallel runs), then the actual port is read
	// back after StartAsync. Kept stable across restarts so a "restarted" server returns on the same address.
	private int _port;
	private readonly string _databaseFile = Path.GetTempFileName();
	public RestartableServer TestServer { get; }
	protected KurrentDBClientSettings Settings { get; private set; } = null!;
	public KurrentDBClient Client { get; private set; } = null!;

	// Server-side append size limit for the test host. Mirrors the production default; the limits
	// fixture overrides it with a small value so the boundary tests stay fast.
	protected virtual int MaxAppendSize => 4 * 1024 * 1024;

	// Server-side per-event size limit for the test host. Mirrors the production default; fixtures
	// override it with a small value so the per-event boundary test stays fast.
	protected virtual int MaxEventSize => 1024 * 1024;

	// The in-process Streams service instance backing the test host. Lets tests exercise server-only
	// surface (backup, stop-accepting-writes) that has no gRPC endpoint.
	internal Grpc.Streams Streams => TestServer.Services.GetRequiredService<Grpc.Streams>();

	// Client discovery attempts before a connection failure surfaces. The retry fixture lowers this
	// so a write against a stopped server fails fast instead of retrying for a long time.
	protected virtual int MaxDiscoverAttempts => 20;

	protected KurrentDBClientFixture() {
		_disposables = new List<IDisposable>();
		TestServer = new RestartableServer(BuildServer);
	}

	// Builds a fresh gRPC host bound to the fixture's fixed port and backed by the fixture's fixed
	// SQLite file. Rebuilding after a stop reopens the same file, so stream state survives a
	// simulated server restart while the client keeps reconnecting to the same address.
	private WebApplication BuildServer() {
		var builder = WebApplication.CreateBuilder();

		builder.WebHost.ConfigureKestrel(kestrel => kestrel
			.ListenAnyIP(_port, listen => {
				listen.UseHttps();
				listen.Protocols = HttpProtocols.Http2;
			}));
		builder.Services.AddGrpc();
		builder.Services.AddSingleton<PowerModels.Persistence.Grpc.Streams>(sp =>
			new Grpc.Streams(new FileInfo(_databaseFile), new SystemClock(),
				sp.GetRequiredService<ILogger<Grpc.Streams>>(), maxAppendSize: MaxAppendSize,
				maxEventSize: MaxEventSize));

		var app = builder.Build();
		app.MapGrpcService<PowerModels.Persistence.Grpc.Streams>();
		return app;
	}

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
		await TestServer.StartAsync().WithTimeout(TimeSpan.FromMinutes(5));
		_port = TestServer.BoundPort;
		Settings = CreateSettings();
		Client = new KurrentDBClient(Settings);
		await Given().WithTimeout(TimeSpan.FromMinutes(5));
		await When().WithTimeout(TimeSpan.FromMinutes(5));
	}

	private KurrentDBClientSettings CreateSettings() {
		var settings = KurrentDBClientSettings.Create($"esdb://localhost:{_port}/?tlsVerifyCert=false");

		settings.DefaultDeadline = Debugger.IsAttached
			? null
			: TimeSpan.FromSeconds(30);


		// Settings.LoggerFactory ??= new SerilogLoggerFactory();

		settings.ConnectivitySettings.MaxDiscoverAttempts = MaxDiscoverAttempts;
		settings.ConnectivitySettings.DiscoveryInterval = TimeSpan.FromSeconds(1);

		ConfigureSettings(settings);

		return settings;
	}

	// Hook for fixtures to tweak client settings after the defaults are applied. Runs during
	// InitializeAsync (not the constructor), so Settings-dependent overrides are safe here.
	protected virtual void ConfigureSettings(KurrentDBClientSettings settings) {
	}

	public virtual async Task DisposeAsync() {
		foreach (var disposable in _disposables) {
			disposable.Dispose();
		}

		await Client.DisposeAsync();
		await TestServer.DisposeAsync();
	}

	public string GetStreamName([CallerMemberName] string? testMethod = null) {
		var type = GetType();

		return $"{type.DeclaringType?.Name}.{testMethod ?? "unknown"}";
	}

	// The ASP.NET generic host is single-use: once stopped it cannot be started again. This wrapper
	// preserves the StartAsync/StopAsync surface the tests expect by tearing the host down on stop
	// and rebuilding a fresh one (on the same fixed port/database) so the next start brings the
	// "same" server back online.
	public sealed class RestartableServer : IAsyncDisposable {
		private readonly Func<WebApplication> _factory;
		private WebApplication _app;

		public RestartableServer(Func<WebApplication> factory) {
			_factory = factory;
			_app = factory();
		}

		// The current host's service provider. Recreated alongside the host on restart.
		public IServiceProvider Services => _app.Services;

		// The port Kestrel actually bound. Read from the server address feature after StartAsync (the host
		// was asked to listen on 0). The fixture captures this and feeds it back into the factory, so a
		// restarted host rebinds to the same address.
		public int BoundPort {
			get {
				var addresses = _app.Services.GetRequiredService<IServer>()
					.Features.Get<IServerAddressesFeature>()!.Addresses;
				var address = addresses.First(); // e.g. "https://[::]:60193"
				return int.Parse(address[(address.LastIndexOf(':') + 1)..]);
			}
		}

		public Task StartAsync(CancellationToken cancellationToken = default)
			=> _app.StartAsync(cancellationToken);

		public async Task StopAsync(CancellationToken cancellationToken = default) {
			await _app.StopAsync(cancellationToken);
			await _app.DisposeAsync();
			_app = _factory();
		}

		public ValueTask DisposeAsync() => _app.DisposeAsync();
	}
}
