using Microsoft.Extensions.DependencyInjection;
using Microsoft.Extensions.Internal;
using Microsoft.Extensions.Logging;
using Microsoft.Extensions.Logging.Abstractions;

namespace ReactiveDomain.StreamStore.Storage;

public static class PostgresServiceCollectionExtensions {
	public static IServiceCollection AddStreamStorePostgres(this IServiceCollection services,
		string connectionString,
		IReadOnlyList<string>? schemaPrefixes = null,
		int headerCacheCapacity = 100_000,
		int maxAppendSize = 16 * 1024 * 1024,
		int maxEventSize = 1024 * 1024) {
		services.AddSingleton<IStorageEngine>(_ => new PostgresStorageEngine(connectionString));
		services.AddSingleton(sp => new Grpc.Streams(
			sp.GetRequiredService<IStorageEngine>(),
			new SystemClock(),
			sp.GetService<ILogger<Grpc.Streams>>() ?? NullLoggerFactory.Instance.CreateLogger<Grpc.Streams>(),
			schemaPrefixes: schemaPrefixes,
			headerCacheCapacity: headerCacheCapacity,
			maxAppendSize: maxAppendSize,
			maxEventSize: maxEventSize));
		return services;
	}
}
