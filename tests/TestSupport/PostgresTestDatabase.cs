using Npgsql;

namespace ReactiveDomain.StreamStore.Testing;

public static class PostgresTestDatabase {
	public const string AdminConnectionEnvironmentVariable = "STREAMSTORE_PG_CONNECTION";

	private static readonly SemaphoreSlim SharedInitLock = new(1, 1);
	private static string? _sharedConnectionString;

	public static string? EnvironmentAdminConnectionString =>
		Environment.GetEnvironmentVariable(AdminConnectionEnvironmentVariable);

	public static async Task<string> GetOrCreateSharedConnectionStringAsync(
		string adminConnectionString, CancellationToken cancellationToken = default) {
		if (_sharedConnectionString is { Length: > 0 }) {
			return _sharedConnectionString;
		}

		await SharedInitLock.WaitAsync(cancellationToken);
		try {
			if (_sharedConnectionString is { Length: > 0 }) {
				return _sharedConnectionString;
			}

			var databaseName = $"ss_shared_{Environment.ProcessId}";
			await using (var connection = new NpgsqlConnection(adminConnectionString)) {
				await connection.OpenAsync(cancellationToken);
				await using var command = connection.CreateCommand();
				command.CommandText = $"""CREATE DATABASE "{databaseName}" """;
				try {
					await command.ExecuteNonQueryAsync(cancellationToken);
				} catch (PostgresException ex) when (ex.SqlState is PostgresErrorCodes.DuplicateDatabase) {
				}
			}

			_sharedConnectionString = new NpgsqlConnectionStringBuilder(adminConnectionString) {
				Database = databaseName
			}.ConnectionString;
			return _sharedConnectionString;
		} finally {
			SharedInitLock.Release();
		}
	}

	public static async Task<(string ConnectionString, string DatabaseName)> CreateUniqueAsync(
		string adminConnectionString, CancellationToken cancellationToken = default) {
		var databaseName = $"ss_{Guid.NewGuid():N}";
		await using var connection = new NpgsqlConnection(adminConnectionString);
		await connection.OpenAsync(cancellationToken);
		await using var command = connection.CreateCommand();
		command.CommandText = $"""CREATE DATABASE "{databaseName}" """;
		await command.ExecuteNonQueryAsync(cancellationToken);

		var builder = new NpgsqlConnectionStringBuilder(adminConnectionString) {
			Database = databaseName
		};
		return (builder.ConnectionString, databaseName);
	}

	public static async Task DropAsync(string adminConnectionString, string databaseName,
		CancellationToken cancellationToken = default) {
		await using var connection = new NpgsqlConnection(adminConnectionString);
		await connection.OpenAsync(cancellationToken);
		await using var terminate = connection.CreateCommand();
		terminate.CommandText =
			"""
			SELECT pg_terminate_backend(pid)
			FROM pg_stat_activity
			WHERE datname = @database AND pid <> pg_backend_pid();
			""";
		terminate.Parameters.Add(new NpgsqlParameter("database", databaseName));
		await terminate.ExecuteNonQueryAsync(cancellationToken);

		await using var drop = connection.CreateCommand();
		drop.CommandText = $"""DROP DATABASE IF EXISTS "{databaseName}" """;
		await drop.ExecuteNonQueryAsync(cancellationToken);
	}
}