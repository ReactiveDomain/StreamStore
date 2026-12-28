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
	public async Task writes_can_be_stopped_while_the_store_is_unreachable() {
		using var harness = InProcessStreamsHarness.WithProbe(out var probe);
		await harness.AppendAsync("orders-1", -1, 1);

		probe.TakeStoreDown();
		await harness.Streams.StopAcceptingWrites(CancellationToken.None).WaitAsync(Hang);

		probe.BringStoreBack();
		await Assert.ThrowsAsync<InvalidOperationException>(() =>
			harness.AppendAsync("orders-1", 0, 2).WaitAsync(Hang));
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
	public async Task writes_already_waiting_share_one_failed_connection_attempt() {
		using var harness = InProcessStreamsHarness.WithProbe(out var probe);
		await harness.AppendAsync("orders-1", -1, 1);
		probe.TakeStoreDown();
		using var connecting = new SemaphoreSlim(0);
		using var release = new ManualResetEventSlim();
		probe.Before = member => {
			if (member == nameof(IStorageEngine.CreateWriteConnection)) {
				connecting.Release();
				release.Wait();
			}
		};
		var attemptsBefore = probe.Requested;

		var writes = new List<Task> { Task.Run(() => harness.AppendAsync("orders-1", 0, 2)) };
		await connecting.WaitAsync().WaitAsync(Hang);
		// Called directly, so each is waiting in the queue by the time the call returns.
		writes.AddRange(Enumerable.Range(3, 4).Select(label => harness.AppendAsync("orders-1", 0, label)));
		release.Set();

		foreach (var write in writes) {
			var refused = await Assert.ThrowsAsync<RpcException>(() => write.WaitAsync(Hang));
			Assert.Equal(StatusCode.Unavailable, refused.StatusCode);
		}

		Assert.Equal(1, probe.Requested - attemptsBefore);
	}

	[Fact]
	public async Task disposing_the_store_finishes_the_write_in_progress_and_answers_the_rest() {
		var harness = InProcessStreamsHarness.WithProbe(out var probe);
		using var writing = new SemaphoreSlim(0);
		using var release = new ManualResetEventSlim();
		probe.Before = member => {
			if (member == nameof(IStorageEngine.BeginWriteTransaction)) {
				writing.Release();
				release.Wait();
			}
		};

		var inProgress = Task.Run(() => harness.AppendAsync("orders-1", -2, 1));
		await writing.WaitAsync().WaitAsync(Hang);
		// One queued behind it, and the rest waiting for room in the queue.
		var waiting = Enumerable.Range(2, 4).Select(label => harness.AppendAsync($"orders-{label}", -2, label)).ToList();

		var disposing = Task.Run(harness.Streams.Dispose);
		// Refused at once, so these also show that Dispose has begun.
		foreach (var write in waiting.Skip(1)) {
			await Assert.ThrowsAnyAsync<Exception>(() => write.WaitAsync(Hang));
		}

		Assert.False(disposing.IsCompleted);
		release.Set();
		await disposing.WaitAsync(Hang);

		Assert.NotNull((await inProgress.WaitAsync(Hang)).Success);
		var refused = await Assert.ThrowsAsync<RpcException>(() => waiting[0].WaitAsync(Hang));
		Assert.Equal(StatusCode.Unavailable, refused.StatusCode);
		harness.Dispose();
	}

	[Fact]
	public async Task a_caller_can_dispose_the_store_as_soon_as_its_write_is_answered() {
		var harness = new InProcessStreamsHarness();
		var elapsed = await Task.Run(async () => {
			await harness.AppendAsync("orders-1", -1, 1).ConfigureAwait(false);
			var stopwatch = System.Diagnostics.Stopwatch.StartNew();
			harness.Streams.Dispose();
			return stopwatch.Elapsed;
		}).WaitAsync(Hang);

		Assert.True(elapsed < TimeSpan.FromSeconds(4), $"Dispose waited {elapsed} for its own thread.");
		harness.Dispose();
	}
}
