using Microsoft.Extensions.Internal;
using Microsoft.Extensions.Logging.Abstractions;
using Npgsql;
using ReactiveDomain.StreamStore.Grpc;
using ReactiveDomain.StreamStore.Storage;

if (args.Length < 2 || args[0] != "--connection") {
	Console.Error.WriteLine("Usage: PostgresScaleSeed --connection <conn> [--rows N]");
	return 1;
}

var connectionString = args[1];
var rowCount = 100_000;
for (var i = 2; i < args.Length - 1; i++) {
	if (args[i] == "--rows" && int.TryParse(args[i + 1], out var parsed)) {
		rowCount = parsed;
	}
}

using var streams = new ReactiveDomain.StreamStore.Grpc.Streams(new PostgresStorageEngine(connectionString), new SystemClock(),
	NullLoggerFactory.Instance.CreateLogger<ReactiveDomain.StreamStore.Grpc.Streams>());

await using var connection = new NpgsqlConnection(connectionString);
await connection.OpenAsync();
await using (var count = connection.CreateCommand()) {
	count.CommandText = "SELECT COUNT(*) FROM messages";
	var existing = (long)(await count.ExecuteScalarAsync() ?? 0L);
	if (existing >= rowCount) {
		Console.WriteLine($"Already have {existing} rows; skipping seed.");
		return 0;
	}
}

var stream = "scale-seed";
var batch = 500;
var written = 0L;
while (written < rowCount) {
	var take = Math.Min(batch, rowCount - (int)written);
	var events = Enumerable.Range(0, take).Select(i =>
		new KurrentDB.Client.EventData(KurrentDB.Client.Uuid.NewUuid(), "scale",
			System.Text.Encoding.UTF8.GetBytes($"{{\"n\":{written + i}}}"))).ToArray();

	using var client = await CreateClient(connectionString, streams);
	await client.AppendToStreamAsync(stream, KurrentDB.Client.StreamState.Any, events);
	written += take;
	if (written % 10_000 == 0) {
		Console.WriteLine($"Seeded {written}/{rowCount}");
	}
}

Console.WriteLine($"Done. Seeded {written} events.");
return 0;

static async Task<KurrentDB.Client.KurrentDBClient> CreateClient(string connectionString, ReactiveDomain.StreamStore.Grpc.Streams streams) {
	var port = GetFreePort();
	var builder = WebApplication.CreateBuilder();
	builder.Logging.ClearProviders();
	builder.WebHost.ConfigureKestrel(kestrel => kestrel.ListenAnyIP(port, listen => {
		listen.UseHttps();
		listen.Protocols = Microsoft.AspNetCore.Server.Kestrel.Core.HttpProtocols.Http2;
	}));
	builder.Services.AddGrpc();
	builder.Services.AddSingleton(streams);
	var app = builder.Build();
	app.MapGrpcService<ReactiveDomain.StreamStore.Grpc.Streams>();
	await app.StartAsync();
	return new KurrentDB.Client.KurrentDBClient(KurrentDB.Client.KurrentDBClientSettings.Create(
		$"esdb://localhost:{port}/?tlsVerifyCert=false"));
}

static int GetFreePort() {
	using var listener = new System.Net.Sockets.TcpListener(System.Net.IPAddress.Loopback, 0);
	listener.Start();
	var port = ((System.Net.IPEndPoint)listener.LocalEndpoint).Port;
	listener.Stop();
	return port;
}
