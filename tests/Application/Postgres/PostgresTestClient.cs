using System.Net;
using System.Net.Sockets;
using KurrentDB.Client;
using Microsoft.AspNetCore.Server.Kestrel.Core;
using Microsoft.Extensions.DependencyInjection;
using ReactiveDomain.StreamStore.Grpc;

namespace ReactiveDomain.StreamStore;

internal static class PostgresTestClient {
	// When partition is supplied the client stamps the `streamstore-partition` header on every call (as a real
	// partition-bound ReactiveDomain connection would), so the server routes to that schema.
	public static async Task<KurrentDBClient> CreateAsync(Grpc.Streams streams, string? partition = null) {
		var port = GetFreePort();
		var builder = WebApplication.CreateBuilder();
		builder.Logging.ClearProviders();
		builder.WebHost.ConfigureKestrel(kestrel => kestrel
			.ListenAnyIP(port, listen => {
				listen.UseHttps();
				listen.Protocols = HttpProtocols.Http2;
			}));
		builder.Services.AddGrpc();
		builder.Services.AddSingleton(streams);

		var app = builder.Build();
		app.MapGrpcService<Grpc.Streams>();
		await app.StartAsync();

		var settings = KurrentDBClientSettings.Create($"esdb://localhost:{port}/?tlsVerifyCert=false");
		if (partition is not null) {
			settings.Interceptors = [new PartitionInterceptor(partition)];
		}

		return new KurrentDBClient(settings);
	}

	private static int GetFreePort() {
		using var listener = new TcpListener(IPAddress.Loopback, 0);
		listener.Start();
		var port = ((IPEndPoint)listener.LocalEndpoint).Port;
		listener.Stop();
		return port;
	}
}
