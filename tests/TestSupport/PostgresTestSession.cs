using Microsoft.Extensions.Internal;
using Microsoft.Extensions.Logging.Abstractions;
using ReactiveDomain.StreamStore.Grpc;

namespace ReactiveDomain.StreamStore.Testing;

public sealed class PostgresTestSession : IAsyncDisposable {
	private readonly string _adminConnectionString;
	private readonly string _databaseName;

	public Grpc.Streams Streams { get; }
	public string ConnectionString { get; }

	private PostgresTestSession(string adminConnectionString, string connectionString, string databaseName,
		Grpc.Streams streams) {
		_adminConnectionString = adminConnectionString;
		ConnectionString = connectionString;
		_databaseName = databaseName;
		Streams = streams;
	}

	public static async Task<PostgresTestSession> CreateAsync(IReadOnlyList<string>? schemaPrefixes = null) {
		var adminConnectionString = PostgresAdminConnection.Require();
		var (connectionString, databaseName) =
			await PostgresTestDatabase.CreateUniqueAsync(adminConnectionString);
		var options = StorageOptions.ForPostgres(connectionString, schemaPrefixes);
		var streams = new Grpc.Streams(options.CreateEngine(), new SystemClock(),
			NullLogger<Grpc.Streams>.Instance, schemaPrefixes: options.SchemaPrefixes,
			headerCacheCapacity: options.HeaderCacheCapacity);
		return new PostgresTestSession(adminConnectionString, connectionString, databaseName, streams);
	}

	public ValueTask DisposeAsync() {
		Streams.Dispose();
		return new ValueTask(PostgresTestDatabase.DropAsync(_adminConnectionString, _databaseName));
	}
}