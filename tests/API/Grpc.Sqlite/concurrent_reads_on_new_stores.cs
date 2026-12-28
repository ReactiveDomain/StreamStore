using System.Collections.Concurrent;
using Microsoft.Data.Sqlite;

namespace ReactiveDomain.StreamStore;

// Microsoft.Data.Sqlite's pool could hand one connection to two readers, but only while the pool was growing
// (dotnet/efcore#39253): about one in every thousand new pools. The number of pools is what makes this test reliable;
// at 10,000 an affected version fails around 10 reads.
public sealed class concurrent_reads_on_new_stores {
	private const int Stores = 100;
	private const int PoolsPerStore = 100;
	private const int Readers = 8;
	private const string Stream = "orders-1";

	[Fact]
	public async Task every_read_returns_the_stream() {
		var failures = new ConcurrentQueue<Exception>();
		var succeeded = 0;

		for (var store = 0; store < Stores; store++) {
			using var harness = new InProcessStreamsHarness();
			await harness.AppendAsync(Stream, -1, 1, 2, 3);

			// Without it, clearing the pool closes the store's last connection, SQLite tears the WAL down, and the
			// readers spend the test waiting for each other to rebuild it instead of racing for connections.
			using var keepsWalOpen = harness.OpenData();
			using (var command = keepsWalOpen.CreateCommand()) {
				command.CommandText = "SELECT COUNT(*) FROM messages;";
				command.ExecuteScalar();
			}

			// Each round starts from an empty pool, with every reader released at once.
			using var round = new Barrier(Readers, _ => SqliteConnection.ClearAllPools());
			var readers = Enumerable.Range(0, Readers).Select(_ => new Thread(() => {
				for (var pool = 0; pool < PoolsPerStore; pool++) {
					round.SignalAndWait();
					try {
						var events = harness.ReadStreamAsync(Stream).GetAwaiter().GetResult();
						Assert.Equal([1L, 2L, 3L], events.Select(e => e.IdMsb));
						Interlocked.Increment(ref succeeded);
					} catch (Exception ex) {
						failures.Enqueue(ex);
					}
				}
			})).ToList();

			readers.ForEach(reader => reader.Start());
			readers.ForEach(reader => reader.Join());
		}

		Assert.True(failures.IsEmpty,
			$"{failures.Count} of {Stores * PoolsPerStore * Readers} reads failed. First: {failures.FirstOrDefault()}");
		Assert.Equal(Stores * PoolsPerStore * Readers, succeeded);
	}
}
