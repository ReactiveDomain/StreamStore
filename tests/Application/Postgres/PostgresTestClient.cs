using System.Diagnostics;
using System.Net;
using System.Net.Sockets;
using Grpc.Core;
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
		// Mirror the shared Grpc.Postgres fixture (EventStoreClientFixtureBase.CreateSettings): each test spins
		// up its own Kestrel host, so the client must tolerate the cold-start discovery/first-call under CI load
		// rather than eating the client's short default deadline.
		settings.DefaultDeadline = Debugger.IsAttached ? null : TimeSpan.FromSeconds(60);
		settings.ConnectivitySettings.MaxDiscoverAttempts = 20;
		settings.ConnectivitySettings.DiscoveryInterval = TimeSpan.FromSeconds(1);
		if (partition is not null) {
			settings.Interceptors = [new PartitionInterceptor(partition)];
		}

		var client = new KurrentDBClient(settings);

		// Warm up the channel before the test's first real call. Otherwise that call eats the cold-start
		// discovery + capabilities handshake against a just-started host, which flakes as DeadlineExceeded
		// under CI load. A read of a missing stream is a full server round-trip (mirrors the retry-until-ready
		// probe the ReactiveDomain.Postgres partition harness uses). Retry only while the transport itself is
		// not ready; any actual server response (missing stream, invalid partition, …) means the channel is warm.
		for (var attempt = 1; ; attempt++) {
			try {
				await client.ReadStreamAsync(Direction.Forwards, "warmup-probe", StreamPosition.Start, maxCount: 1)
					.ToArrayAsync();
				break;
			} catch (RpcException rpc) when (attempt < 50 &&
			                                rpc.StatusCode is StatusCode.DeadlineExceeded or StatusCode.Unavailable) {
				await Task.Delay(100);
			} catch {
				break; // the server responded — the channel is ready
			}
		}

		return client;
	}

	private static int GetFreePort() {
		using var listener = new TcpListener(IPAddress.Loopback, 0);
		listener.Start();
		var port = ((IPEndPoint)listener.LocalEndpoint).Port;
		listener.Stop();
		return port;
	}
}
