using Testcontainers.PostgreSql;

namespace ReactiveDomain.StreamStore.Testing;

public sealed class PostgresBootstrapFixture {
	private readonly PostgreSqlContainer? _container;

	public PostgresBootstrapFixture() {
		if (PostgresTestDatabase.EnvironmentAdminConnectionString is { Length: > 0 }) {
			return;
		}

		_container = new PostgreSqlBuilder("postgres:16")
			.WithDatabase("streamstore_test")
			.WithUsername("streamstore")
			.WithPassword("streamstore")
			.Build();
	}

	public async Task InitializeAsync() {
		if (_container is null) {
			PostgresAdminConnection.Register(PostgresTestDatabase.EnvironmentAdminConnectionString!);
			return;
		}

		await _container.StartAsync();
		PostgresAdminConnection.Register(_container.GetConnectionString());
	}

	public async Task DisposeAsync() {
		if (_container is not null) {
			await _container.DisposeAsync();
		}
	}
}