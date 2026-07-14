using Microsoft.Extensions.DependencyInjection;
using Microsoft.Extensions.Internal;
using Microsoft.Extensions.Logging;
using Microsoft.Extensions.Logging.Abstractions;

namespace ReactiveDomain.StreamStore.Storage;

public static class SqliteServiceCollectionExtensions {
	public static IServiceCollection AddStreamStoreSqlite(this IServiceCollection services, FileInfo databaseFile,
		int headerCacheCapacity = 100_000,
		int maxAppendSize = 16 * 1024 * 1024,
		int maxEventSize = 1024 * 1024) {
		services.AddSingleton<IStorageEngine>(_ => new SqliteStorageEngine(databaseFile));
		services.AddSingleton(sp => new Grpc.Streams(
			sp.GetRequiredService<IStorageEngine>(),
			new SystemClock(),
			sp.GetService<ILogger<Grpc.Streams>>() ?? NullLoggerFactory.Instance.CreateLogger<Grpc.Streams>(),
			headerCacheCapacity: headerCacheCapacity,
			maxAppendSize: maxAppendSize,
			maxEventSize: maxEventSize));
		return services;
	}
}
