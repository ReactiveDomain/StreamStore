using Microsoft.AspNetCore.Builder;
using Microsoft.AspNetCore.Hosting;
using Microsoft.AspNetCore.Hosting.Server;
using Microsoft.AspNetCore.Hosting.Server.Features;
using Microsoft.AspNetCore.Server.Kestrel.Core;
using Microsoft.Extensions.DependencyInjection;
using Microsoft.Extensions.Internal;
using Microsoft.Extensions.Logging;
using Microsoft.Extensions.Logging.Abstractions;
using ReactiveDomain.StreamStore.Grpc;
using ReactiveDomain.StreamStore.Storage;

namespace ReactiveDomain.StreamStore.Testing;

public sealed class GrpcTestServer : IAsyncDisposable {
	private readonly Func<WebApplication> _factory;
	private WebApplication _app;

	public GrpcTestServer(Func<WebApplication> factory) {
		_factory = factory;
		_app = factory();
	}

	public IServiceProvider Services => _app.Services;

	// The Streams instance internals-probing tests inspect. For the multi-database host that is the database the
	// test client's partition is bound to (the default database when unpartitioned).
	public Grpc.Streams Streams {
		get {
			var options = Services.GetRequiredService<StorageOptions>();
			if (options.Backend != StorageBackend.SqliteMulti) {
				return Services.GetRequiredService<Grpc.Streams>();
			}

			var multi = Services.GetRequiredService<Grpc.MultiDbStreams>();
			return options.Partition is null ? multi.DefaultDatabase : multi.GetDatabase(options.Partition);
		}
	}

	public int BoundPort {
		get {
			var addresses = Services.GetRequiredService<IServer>()
				.Features.Get<IServerAddressesFeature>()!.Addresses;
			var address = addresses.First();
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

	public static WebApplication Build(StorageOptions storageOptions, int maxAppendSize, int maxEventSize,
		int port = 0, string? expectedToken = null) {
		var builder = WebApplication.CreateBuilder();
		builder.Logging.ClearProviders();
		builder.WebHost.ConfigureKestrel(kestrel => kestrel
			.ListenAnyIP(port, listen => {
				listen.UseHttps();
				listen.Protocols = HttpProtocols.Http2;
			}));
		builder.Services.AddGrpc(options => {
			// When a token is configured the host requires it on every call (#19); otherwise it stays open.
			if (!string.IsNullOrEmpty(expectedToken)) {
				options.Interceptors.Add<BearerValidationInterceptor>(expectedToken);
			}
		});
		builder.Services.AddSingleton(storageOptions);

		if (storageOptions.Backend == StorageBackend.SqliteMulti) {
			builder.Services.AddStreamStoreSqliteMultiDb(storageOptions.DataDirectory!,
				headerCacheCapacity: storageOptions.HeaderCacheCapacity,
				maxAppendSize: maxAppendSize, maxEventSize: maxEventSize);

			var multiApp = builder.Build();
			multiApp.MapGrpcService<Grpc.MultiDbStreams>();
			return multiApp;
		}

		builder.Services.AddSingleton(_ =>
			new Grpc.Streams(storageOptions.CreateEngine(), new SystemClock(),
				NullLoggerFactory.Instance.CreateLogger<Grpc.Streams>(),
				schemaPrefixes: storageOptions.SchemaPrefixes,
				headerCacheCapacity: storageOptions.HeaderCacheCapacity,
				maxAppendSize: maxAppendSize, maxEventSize: maxEventSize));

		var app = builder.Build();
		app.MapGrpcService<Grpc.Streams>();
		return app;
	}
}
