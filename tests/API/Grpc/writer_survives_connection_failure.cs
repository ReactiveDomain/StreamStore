using Grpc.Core;

namespace ReactiveDomain.StreamStore;

public class writer_survives_connection_failure {
	// Far above any healthy write; reaching it means the request was never answered.
	private static readonly TimeSpan Hang = TimeSpan.FromSeconds(20);

	[Fact]
	public async Task a_connection_that_cannot_be_opened_fails_that_write_and_the_writer_recovers() {
		WriteConnectionProbe probe = null!;
		using var harness = new InProcessStreamsHarness(decorateEngine: inner => {
			(var engine, probe) = WriteConnectionProbe.Around(inner);
			return engine;
		});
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
}
