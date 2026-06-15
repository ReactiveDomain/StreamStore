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
	public WebApplication TestServer { get; }
	protected KurrentDBClientSettings Settings { get; private set; } = null!;
	public KurrentDBClient Client { get; private set; } = null!;

	protected KurrentDBClientFixture() {
		_disposables = new List<IDisposable>();

		var builder = WebApplication.CreateBuilder();

		builder.WebHost.ConfigureKestrel(kestrel => kestrel
			.ListenAnyIP(0, listen => {
				listen.UseHttps();
				listen.Protocols = HttpProtocols.Http2;
			}));
		builder.Services.AddGrpc();
		builder.Services.AddSingleton<PowerModels.Persistence.Grpc.Streams>(sp =>
			new Grpc.Streams(new FileInfo(Path.GetTempFileName()), new SystemClock(),
				sp.GetRequiredService<ILogger<Grpc.Streams>>()));

		TestServer = builder.Build();
		TestServer.MapGrpcService<PowerModels.Persistence.Grpc.Streams>();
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
		Settings = CreateSettings();
		Client = new KurrentDBClient(Settings);
		await Given().WithTimeout(TimeSpan.FromMinutes(5));
		await When().WithTimeout(TimeSpan.FromMinutes(5));
	}

	private KurrentDBClientSettings CreateSettings() {
		var server = TestServer.Services.GetRequiredService<IServer>();
		var address = server.Features.Get<IServerAddressesFeature>()?.Addresses.FirstOrDefault();

		var port = new Uri(address ?? throw new ArgumentNullException(nameof(address))).Port;

		var settings = KurrentDBClientSettings.Create($"esdb://localhost:{port}/?tlsVerifyCert=false");

		settings.DefaultDeadline = Debugger.IsAttached
			? null
			: TimeSpan.FromSeconds(30);


		// Settings.LoggerFactory ??= new SerilogLoggerFactory();

		settings.ConnectivitySettings.MaxDiscoverAttempts = 20;
		settings.ConnectivitySettings.DiscoveryInterval = TimeSpan.FromSeconds(1);

		return settings;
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
}
