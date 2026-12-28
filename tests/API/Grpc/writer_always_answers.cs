using Grpc.Core;
using ReactiveDomain.StreamStore.Storage;

namespace ReactiveDomain.StreamStore;

public class writer_always_answers {
	// Far above any healthy write; reaching it means the request was never answered.
	private static readonly TimeSpan Hang = TimeSpan.FromSeconds(20);

	[Fact]
	public async Task a_connection_that_cannot_be_opened_fails_that_write_and_the_writer_recovers() {
		using var harness = InProcessStreamsHarness.WithProbe(out var probe);
		await harness.AppendAsync("orders-1", -1, 1);

		probe.TakeStoreDown();
		for (var attempt = 0; attempt < 2; attempt++) {
			var append = await Assert.ThrowsAsync<RpcException>(() =>
				harness.AppendAsync("orders-1", 0, 2).WaitAsync(Hang));
			Assert.Equal(StatusCode.Unavailable, append.StatusCode);
		}

		var delete = await Assert.ThrowsAsync<RpcException>(() => harness.DeleteAsync("orders-1", 0).WaitAsync(Hang));
		Assert.Equal(StatusCode.Unavailable, delete.StatusCode);
		var scavenge = await Assert.ThrowsAsync<RpcException>(() =>
			harness.Streams.ScavengeAsync(CancellationToken.None).WaitAsync(Hang));
		Assert.Equal(StatusCode.Unavailable, scavenge.StatusCode);

		probe.BringStoreBack();
		await harness.AppendAsync("orders-1", 0, 2).WaitAsync(Hang);
		Assert.Equal([1L, 2L], (await harness.ReadStreamAsync("orders-1")).Select(e => e.IdMsb));
	}

	[Fact]
	public async Task a_committed_write_succeeds_even_if_the_engine_is_unable_to_act_on_it() {
		using var harness = InProcessStreamsHarness.WithProbe(out var probe);
		probe.Before = member => {
			if (member == nameof(IStorageEngine.OnWriteSucceeded)) {
				throw new IOException("replica unreachable");
			}
		};

		await harness.AppendAsync("orders-1", -1, 1).WaitAsync(Hang);
		await harness.AppendAsync("orders-1", 0, 2).WaitAsync(Hang);
		await harness.DeleteAsync("orders-1", 1).WaitAsync(Hang);
		await harness.TombstoneAsync("orders-1", -2).WaitAsync(Hang);
	}

	[Fact]
	public async Task writes_waiting_when_the_store_is_disposed_are_answered() {
		var harness = InProcessStreamsHarness.WithProbe(out var probe);
		using var writing = new SemaphoreSlim(0);
		using var release = new ManualResetEventSlim();
		probe.Before = member => {
			if (member == nameof(IStorageEngine.BeginWriteTransaction)) {
				writing.Release();
				release.Wait();
			}
		};

		// One write in progress, one queued behind it, and the rest waiting for room in the queue.
		var writes = Enumerable.Range(1, 5)
			.Select(label => Task.Run(() => harness.AppendAsync($"orders-{label}", -2, label))).ToList();
		await writing.WaitAsync().WaitAsync(Hang);
		await Task.Delay(200);

		harness.Streams.Dispose();
		release.Set();

		try {
			await Task.WhenAll(writes).WaitAsync(Hang);
		} catch (Exception ex) when (ex is not TimeoutException) {
			// Refused is an answer.
		}

		Assert.All(writes, write => Assert.True(write.IsCompleted));
		harness.Dispose();
	}
}
