namespace ReactiveDomain.StreamStore.Testing;

public static class PostgresAdminConnection {
	public static string Require() {
		EnsureInitialized();
		if (Current is { Length: > 0 }) {
			return Current;
		}

		throw new InvalidOperationException(
			"Postgres admin connection is not available after bootstrap. Set " +
			$"{PostgresTestDatabase.AdminConnectionEnvironmentVariable} or ensure Docker is running for Testcontainers.");
	}

	internal static string Current { get; private set; } = "";

	internal static void Register(string adminConnectionString) => Current = adminConnectionString;

	private static readonly object InitLock = new();
	private static PostgresBootstrapFixture? _fixture;
	private static bool _initialized;

	private static void EnsureInitialized() {
		if (_initialized) {
			return;
		}

		lock (InitLock) {
			if (_initialized) {
				return;
			}

			_fixture = new PostgresBootstrapFixture();
			_fixture.InitializeAsync().GetAwaiter().GetResult();
			_initialized = true;
		}
	}
}
