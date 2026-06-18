using System.Net;
using System.Net.Sockets;
using Microsoft.AspNetCore.Server.Kestrel.Core;
using Microsoft.Extensions.DependencyInjection;
using Microsoft.Extensions.Internal;
using Microsoft.Extensions.Logging.Abstractions;
using SpreadsheetAdapter;
using IStreamStoreConnection = ReactiveDomain.IStreamStoreConnection;
using UserCredentials = ReactiveDomain.UserCredentials;

namespace PowerModels.Persistence.Tests;

// Hosts the database gRPC Streams service in-process (over a temp SQLite file on a free port) and
// exposes a KurrentDBConnectionWrapper pointed at it as `Connection`. This is the seam ReactiveDomain's
// own conformance suite uses (StreamStoreConnectionFixture.Connection); pointing it at the wrapper runs
// the entire suite against the web DB. Mirrors the public surface (Connection, AdminCredentials) RD's
// fixture exposes so the copied test bodies are unchanged.
public sealed class WebDbConnectionFixture : IAsyncLifetime {
	private readonly int _port = GetFreePort();
	private readonly string _databaseFile = Path.GetTempFileName();
	private WebApplication _app = null!;
	private KurrentDBConnectionWrapper _connection = null!;

	public IStreamStoreConnection Connection => _connection;

	public UserCredentials AdminCredentials { get; } = new("admin", "changeit");

	public async Task InitializeAsync() {
		var builder = WebApplication.CreateBuilder();
		builder.Logging.ClearProviders();
		builder.WebHost.ConfigureKestrel(kestrel => kestrel
			.ListenAnyIP(_port, listen => {
				listen.UseHttps();
				listen.Protocols = HttpProtocols.Http2;
			}));
		builder.Services.AddGrpc();
		builder.Services.AddSingleton(sp => new Grpc.Streams(
			new FileInfo(_databaseFile), new SystemClock(),
			new NullLoggerFactory().CreateLogger<Grpc.Streams>()));

		_app = builder.Build();
		_app.MapGrpcService<Grpc.Streams>();
		await _app.StartAsync();

		_connection = new KurrentDBConnectionWrapper(
			"WebDbFixture",
			new Uri($"esdb://localhost:{_port}/?tlsVerifyCert=false"),
			bearerToken: null,
			NullLogger.Instance);
	}

	public async Task DisposeAsync() {
		_connection?.Dispose();
		await _app.DisposeAsync();
		for (var i = 0; i < 5; i++) {
			try {
				if (File.Exists(_databaseFile)) {
					File.Delete(_databaseFile);
				}

				break;
			} catch (IOException) {
				await Task.Delay(100);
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

[CollectionDefinition(Name)]
public sealed class WebDbCollection : ICollectionFixture<WebDbConnectionFixture> {
	public const string Name = "WebDb";
}
