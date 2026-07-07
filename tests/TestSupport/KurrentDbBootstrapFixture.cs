using DotNet.Testcontainers.Builders;
using DotNet.Testcontainers.Containers;
using KurrentDB.Client;

namespace ReactiveDomain.StreamStore.Testing;

public sealed class KurrentDbBootstrapFixture {
	public const string ConnectionStringEnvironmentVariable = "STREAMSTORE_KURRENTDB_CONNECTION";
	public const string DockerImageEnvironmentVariable = "STREAMSTORE_KURRENTDB_IMAGE";

	private const string DefaultImage = "docker.kurrent.io/kurrent-latest/kurrentdb:latest";
	private const string ProbeCategory = "kurrentdb_bootstrap_probe";
	private readonly IContainer? _container;

	public KurrentDbBootstrapFixture() {
		if (Environment.GetEnvironmentVariable(ConnectionStringEnvironmentVariable) is { Length: > 0 }) {
			return;
		}

		var image = Environment.GetEnvironmentVariable(DockerImageEnvironmentVariable);
		if (string.IsNullOrWhiteSpace(image)) {
			image = DefaultImage;
		}

		// --mem-db: keep the transaction log in memory. Each Testcontainers instance starts from a clean
		// store with no data carried between runs, and it's faster than on-disk chunks. Verified to behave
		// identically to disk mode for this suite (same pass/fail set), so it costs no fidelity.
		_container = new ContainerBuilder(image)
			.WithPortBinding(2113, true)
			.WithCommand("--insecure", "--run-projections=All", "--start-standard-projections=true", "--enable-atom-pub-over-http", "--mem-db")
			.Build();
	}

	public async Task InitializeAsync() {
		if (_container is null) {
			var external = Environment.GetEnvironmentVariable(ConnectionStringEnvironmentVariable)!;
			await WaitUntilProjectionsServingAsync(external);
			KurrentDbConnection.Register(external);
			return;
		}

		await _container.StartAsync();
		var port = _container.GetMappedPublicPort(2113);
		var connectionString = $"esdb://127.0.0.1:{port}/?tls=false";
		await WaitUntilProjectionsServingAsync(connectionString);
		KurrentDbConnection.Register(connectionString);
	}

	public async Task DisposeAsync() {
		if (_container is not null) {
			await _container.DisposeAsync();
		}
	}

	// KurrentDB reports leadership (and /health/live returns 200) before its projections subsystem is
	// actually serving, so tests that read standard projections ($ce-/$by_event_type) — or just make gRPC
	// calls during that window — race a not-ready node and fail with HTTP/2 handshake errors. Container log
	// markers ("IS LEADER... SPARTA!", "Projections initialized") are necessary but still precede the point
	// where reads round-trip. Mirror ReactiveDomain's EventStoreConnectionManager readiness check instead:
	// write a probe event and poll the category ($ce-) projection until it surfaces, which proves the
	// projections subsystem is live and processing rather than merely enabled.
	private static async Task WaitUntilProjectionsServingAsync(string connectionString) {
		var settings = KurrentDBClientSettings.Create(connectionString);
		await using var client = new KurrentDBClient(settings);

		var deadline = DateTime.UtcNow + TimeSpan.FromMinutes(2);
		Exception? lastError = null;
		while (DateTime.UtcNow < deadline) {
			try {
				var stream = $"{ProbeCategory}-{Guid.NewGuid():N}";
				await client.AppendToStreamAsync(stream, StreamState.NoStream, [
					new EventData(Uuid.NewUuid(), "BootstrapProbe", "{}"u8.ToArray())
				]);

				var read = client.ReadStreamAsync(Direction.Forwards, $"$ce-{ProbeCategory}", StreamPosition.Start,
					maxCount: 1, resolveLinkTos: true);
				if (await read.ReadState == ReadState.Ok) {
					return;
				}
			} catch (Exception ex) {
				lastError = ex;
			}

			await Task.Delay(TimeSpan.FromMilliseconds(200));
		}

		throw new InvalidOperationException(
			"KurrentDB projections subsystem did not become ready within the timeout.", lastError);
	}
}
