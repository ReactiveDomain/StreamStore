using System.Net;
using System.Net.Sockets;
using KurrentDB.Client;
using Microsoft.AspNetCore.Server.Kestrel.Core;
using Microsoft.Extensions.DependencyInjection;

namespace PowerModels.Persistence;

internal static class PostgresTestClient {
	public static async Task<KurrentDBClient> CreateAsync(Grpc.Streams streams) {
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

		return new KurrentDBClient(KurrentDBClientSettings.Create(
			$"esdb://localhost:{port}/?tlsVerifyCert=false"));
	}

	private static int GetFreePort() {
		using var listener = new TcpListener(IPAddress.Loopback, 0);
		listener.Start();
		var port = ((IPEndPoint)listener.LocalEndpoint).Port;
		listener.Stop();
		return port;
	}
}
