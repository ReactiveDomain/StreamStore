using Microsoft.AspNetCore.Server.Kestrel.Core;
using ReactiveDomain.StreamStore.Grpc;
using ReactiveDomain.StreamStore.Storage;

// Minimal runnable StreamStore gRPC host: Kestrel + plaintext HTTP/2 (h2c) + the storage service over the
// configured backend. Built so the storage engine can be benchmarked over a real network hop (in a
// container), matching the deployed topology. No TLS/auth/cold-storage — just the storage service.
//
// SQLite serves multi-database mode: DATA_DIR holds one {id}.db per `streamstore-partition` header value,
// provisioned on first use; no header -> streamstore.db, identical to the previous single-database host.
//
// Env:
//   PORT                       listen port (default 8080)
//   STREAMSTORE_PG_CONNECTION  if set -> Postgres backend; otherwise SQLite
//   STREAMSTORE_PG_SCHEMAS     comma-separated ReactiveDomain prefixes to map to dedicated schemas (Postgres
//                              partitioning). Empty/unset -> everything in the default `public` schema.
//   DATA_DIR                   SQLite data directory (default /data)
//   STREAMSTORE_SQLITE_DBS     comma-separated database ids to provision at startup (SQLite multi-database
//                              pre-seed, the parallel of STREAMSTORE_PG_SCHEMAS). Others appear on first use.
//   MAX_APPEND_SIZE            max append bytes (default 16 MiB, the product default)

var builder = WebApplication.CreateBuilder(args);
builder.Logging.ClearProviders();

var port = int.Parse(Environment.GetEnvironmentVariable("PORT") ?? "8080");
builder.WebHost.ConfigureKestrel(kestrel =>
	kestrel.ListenAnyIP(port, listen => listen.Protocols = HttpProtocols.Http2));

// Optional shared-secret bearer gate (#19). When STREAMSTORE_AUTH_TOKEN is set the host requires
// `authorization: Bearer <token>` on every call and rejects anything else with UNAUTHENTICATED; when unset the
// host runs open (the historical local/dev sidecar behavior), now explicitly rather than implicitly.
var authToken = Environment.GetEnvironmentVariable("STREAMSTORE_AUTH_TOKEN");
builder.Services.AddGrpc(options => {
	if (!string.IsNullOrEmpty(authToken)) {
		options.Interceptors.Add<BearerValidationInterceptor>(authToken);
	}
});

var maxAppend = int.Parse(Environment.GetEnvironmentVariable("MAX_APPEND_SIZE")
                          ?? (16 * 1024 * 1024).ToString());

var pg = Environment.GetEnvironmentVariable("STREAMSTORE_PG_CONNECTION");
var usePostgres = !string.IsNullOrWhiteSpace(pg);
string backendName;
if (usePostgres) {
	var schemaPrefixes = (Environment.GetEnvironmentVariable("STREAMSTORE_PG_SCHEMAS") ?? "")
		.Split(',', StringSplitOptions.RemoveEmptyEntries | StringSplitOptions.TrimEntries);
	builder.Services.AddStreamStorePostgres(pg!, schemaPrefixes, maxAppendSize: maxAppend);
	backendName = "Postgres";
} else {
	var dataDir = Environment.GetEnvironmentVariable("DATA_DIR") ?? "/data";
	var preProvision = (Environment.GetEnvironmentVariable("STREAMSTORE_SQLITE_DBS") ?? "")
		.Split(',', StringSplitOptions.RemoveEmptyEntries | StringSplitOptions.TrimEntries);
	builder.Services.AddStreamStoreSqliteMultiDb(new DirectoryInfo(dataDir), preProvision,
		maxAppendSize: maxAppend);
	backendName = "Sqlite";
}

var app = builder.Build();

// Construct eagerly so the write loop / advisory lock are ready before the first request.
if (usePostgres) {
	_ = app.Services.GetRequiredService<ReactiveDomain.StreamStore.Grpc.Streams>();
	app.MapGrpcService<ReactiveDomain.StreamStore.Grpc.Streams>();
} else {
	_ = app.Services.GetRequiredService<ReactiveDomain.StreamStore.Grpc.MultiDbStreams>();
	app.MapGrpcService<ReactiveDomain.StreamStore.Grpc.MultiDbStreams>();
}
app.MapGet("/", () => $"StreamStore host, backend={backendName}");

var authMode = string.IsNullOrEmpty(authToken) ? "open" : "bearer-required";
Console.Error.WriteLine(
	$"StreamStore host listening on :{port}, backend={backendName}, maxAppend={maxAppend}, auth={authMode}");
app.Run();
