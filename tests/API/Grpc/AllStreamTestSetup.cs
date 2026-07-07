using KurrentDB.Client;

namespace ReactiveDomain.StreamStore;

/// <summary>
/// Bootstraps $all metastream ACL metadata once per process (ESDB parity). First caller writes;
/// others wait. Requires a shared store (Postgres or Sqlite shared host).
/// </summary>
internal static class AllStreamTestSetup {
	private const int NotStarted = 0;
	private const int Writing = 1;
	private const int Written = 2;

	private static int _state;

	public static async Task EnsureMetadataAsync(
		KurrentDBClient client,
		StreamMetadata metadata,
		UserCredentials? userCredentials = null) {
		userCredentials ??= TestCredentials.Root;

		while (true) {
			switch (Volatile.Read(ref _state)) {
			case Written:
				return;
			case NotStarted:
				if (Interlocked.CompareExchange(ref _state, Writing, NotStarted) == NotStarted) {
					try {
						await client.SetStreamMetadataAsync(
							SystemStreams.AllStream,
							StreamState.NoStream,
							metadata,
							userCredentials: userCredentials);
						Volatile.Write(ref _state, Written);
					} catch {
						Interlocked.Exchange(ref _state, NotStarted);
						throw;
					}

					return;
				}

				break;
			case Writing:
				await WaitUntilWrittenAsync();
				break;
			}
		}
	}

	private static async Task WaitUntilWrittenAsync() {
		while (Volatile.Read(ref _state) == Writing) {
			await Task.Yield();
		}
	}
}
