namespace ReactiveDomain.StreamStore.Testing;

public static class KurrentDbConnection {
	public static string Require() {
		EnsureInitialized();
		if (Current is { Length: > 0 }) {
			return Current;
		}

		throw new InvalidOperationException(
			"KurrentDB connection is not available after bootstrap. Set " +
			$"{KurrentDbBootstrapFixture.ConnectionStringEnvironmentVariable} or ensure Docker is running for Testcontainers.");
	}

	internal static string Current { get; private set; } = "";

	internal static void Register(string connectionString) => Current = connectionString;

	private static readonly object InitLock = new();
	private static KurrentDbBootstrapFixture? _fixture;
	private static bool _initialized;

	private static void EnsureInitialized() {
		if (_initialized) {
			return;
		}

		lock (InitLock) {
			if (_initialized) {
				return;
			}

			_fixture = new KurrentDbBootstrapFixture();
			_fixture.InitializeAsync().GetAwaiter().GetResult();
			_initialized = true;
		}
	}
}
