using Microsoft.AspNetCore.Server.Kestrel.Core;
using Microsoft.Extensions.Internal;
using Microsoft.Extensions.Logging.Abstractions;
using PowerModels.Persistence.Grpc;

// Minimal runnable StreamStore gRPC host: Kestrel + plaintext HTTP/2 (h2c) + Grpc.Streams over the
// configured backend. Built so the storage engine can be benchmarked over a real network hop (in a
// container), matching the deployed topology. No TLS/auth/cold-storage — just the storage service.
//
// Env:
//   PORT                       listen port (default 8080)
//   STREAMSTORE_PG_CONNECTION  if set -> Postgres backend; otherwise SQLite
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
StorageOptions storage;
if (!string.IsNullOrWhiteSpace(pg)) {
	storage = StorageOptions.ForPostgres(pg);
} else {
	var dataDir = Environment.GetEnvironmentVariable("DATA_DIR") ?? "/data";
	Directory.CreateDirectory(dataDir);
	storage = StorageOptions.ForSqlite(new FileInfo(Path.Combine(dataDir, "streamstore.db")));
}

builder.Services.AddSingleton(_ => new Streams(storage, new SystemClock(),
	NullLoggerFactory.Instance.CreateLogger<Streams>(), maxAppendSize: maxAppend));

var app = builder.Build();

// Construct eagerly so the write loop / advisory lock are ready before the first request.
_ = app.Services.GetRequiredService<Streams>();

app.MapGrpcService<Streams>();
app.MapGet("/", () => $"StreamStore host, backend={storage.Backend}");

Console.Error.WriteLine($"StreamStore host listening on :{port}, backend={storage.Backend}, maxAppend={maxAppend}");
app.Run();
