using Microsoft.AspNetCore.Server.Kestrel.Core;
using ReactiveDomain.StreamStore.Grpc;
using ReactiveDomain.StreamStore.Storage;

// Minimal runnable StreamStore gRPC host: Kestrel + plaintext HTTP/2 (h2c) + Grpc.Streams over the
// configured backend. Built so the storage engine can be benchmarked over a real network hop (in a
// container), matching the deployed topology. No TLS/auth/cold-storage — just the storage service.
//
// Env:
//   PORT                       listen port (default 8080)
//   STREAMSTORE_PG_CONNECTION  if set -> Postgres backend; otherwise SQLite
//   STREAMSTORE_PG_SCHEMAS     comma-separated ReactiveDomain prefixes to map to dedicated schemas (Postgres
//                              partitioning). Empty/unset -> everything in the default `public` schema.
//   DATA_DIR                   SQLite data directory (default /data)
//   MAX_APPEND_SIZE            max append bytes (default 16 MiB, the product default)

var builder = WebApplication.CreateBuilder(args);
builder.Logging.ClearProviders();

var port = int.Parse(Environment.GetEnvironmentVariable("PORT") ?? "8080");
builder.WebHost.ConfigureKestrel(kestrel =>
	kestrel.ListenAnyIP(port, listen => listen.Protocols = HttpProtocols.Http2));

builder.Services.AddGrpc();

var maxAppend = int.Parse(Environment.GetEnvironmentVariable("MAX_APPEND_SIZE")
                          ?? (16 * 1024 * 1024).ToString());

var pg = Environment.GetEnvironmentVariable("STREAMSTORE_PG_CONNECTION");
string backendName;
if (!string.IsNullOrWhiteSpace(pg)) {
	var schemaPrefixes = (Environment.GetEnvironmentVariable("STREAMSTORE_PG_SCHEMAS") ?? "")
		.Split(',', StringSplitOptions.RemoveEmptyEntries | StringSplitOptions.TrimEntries);
	builder.Services.AddStreamStorePostgres(pg, schemaPrefixes, maxAppendSize: maxAppend);
	backendName = "Postgres";
} else {
	var dataDir = Environment.GetEnvironmentVariable("DATA_DIR") ?? "/data";
	Directory.CreateDirectory(dataDir);
	builder.Services.AddStreamStoreSqlite(new FileInfo(Path.Combine(dataDir, "streamstore.db")),
		maxAppendSize: maxAppend);
	backendName = "Sqlite";
}

var app = builder.Build();

// Construct eagerly so the write loop / advisory lock are ready before the first request.
_ = app.Services.GetRequiredService<ReactiveDomain.StreamStore.Grpc.Streams>();

app.MapGrpcService<ReactiveDomain.StreamStore.Grpc.Streams>();
app.MapGet("/", () => $"StreamStore host, backend={backendName}");

Console.Error.WriteLine($"StreamStore host listening on :{port}, backend={backendName}, maxAppend={maxAppend}");
app.Run();
