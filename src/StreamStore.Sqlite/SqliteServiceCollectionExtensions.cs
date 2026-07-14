using Microsoft.Extensions.DependencyInjection;
using Microsoft.Extensions.Internal;
using Microsoft.Extensions.Logging;
using Microsoft.Extensions.Logging.Abstractions;

namespace ReactiveDomain.StreamStore.Storage;

public static class SqliteServiceCollectionExtensions {
	// The default database's file name (sans extension) in multi-database mode — the same file the single-database
	// host serves — and therefore a reserved id no database may claim.
	public const string DefaultDatabaseName = "streamstore";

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

	// Multi-database host mode: one gRPC endpoint serving a directory of {id}.db files selected by the
	// `streamstore-partition` header, provisioned on first use; absent header → {DefaultDatabaseName}.db, identical
	// to the single-database host.
	public static IServiceCollection AddStreamStoreSqliteMultiDb(this IServiceCollection services,
		DirectoryInfo dataDirectory,
		IReadOnlyList<string>? preProvision = null,
		int headerCacheCapacity = 100_000,
		int maxAppendSize = 16 * 1024 * 1024,
		int maxEventSize = 1024 * 1024) {
		services.AddSingleton(sp => {
			var logger = sp.GetService<ILogger<Grpc.Streams>>()
			             ?? NullLoggerFactory.Instance.CreateLogger<Grpc.Streams>();
			dataDirectory.Create();

			Grpc.Streams Create(string? id) => new(
				new SqliteStorageEngine(
					new FileInfo(Path.Combine(dataDirectory.FullName, $"{id ?? DefaultDatabaseName}.db"))),
				new SystemClock(),
				logger,
				headerCacheCapacity: headerCacheCapacity,
				maxAppendSize: maxAppendSize,
				maxEventSize: maxEventSize,
				fixedPartition: id);

			return new Grpc.MultiDbStreams(() => Create(null), id => Create(id), DefaultDatabaseName, preProvision);
		});
		return services;
	}
}
