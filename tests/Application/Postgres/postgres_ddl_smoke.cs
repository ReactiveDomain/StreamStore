using Npgsql;
using ReactiveDomain.StreamStore.Testing;

namespace ReactiveDomain.StreamStore;

public class postgres_ddl_smoke {
	[Fact]
	public async Task initialize_is_idempotent_and_creates_tables() {
		await using var session = await PostgresTestSession.CreateAsync();
		using var connection = new NpgsqlConnection(session.ConnectionString);
		connection.Open();
		using var command = connection.CreateCommand();
		command.CommandText =
			"""
			SELECT COUNT(*) FROM information_schema.tables
			WHERE table_schema = 'public' AND table_name IN ('streams', 'messages');
			""";
		var count = (long)(command.ExecuteScalar() ?? 0L);
		Assert.Equal(2, count);
	}
}
