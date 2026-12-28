using Grpc.Core;
using ReactiveDomain.StreamStore.Grpc;
using ReactiveDomain.StreamStore.Streams;

namespace ReactiveDomain.StreamStore;

// Over the wire, a call rejected mid-send only sometimes reaches the client as Cancelled, so this checks the cause
// in-process: whether any of the request was left unread.
public class rejected_partition_drains_the_append {
	[Fact]
	public async Task the_whole_request_is_read_before_the_rejection() {
		using var harness = new InProcessStreamsHarness();
		var streams = new MultiDbStreams(() => harness.Streams, _ => throw new InvalidOperationException(), "streamstore");
		var request = new ListAsyncStreamReader<AppendReq>([new AppendReq(), new AppendReq(), new AppendReq()]);
		var context = new FakeServerCallContext(CancellationToken.None);
		context.RequestHeaders.Add(PartitionHeaders.Partition, "bad-name");

		var rejection = await Assert.ThrowsAsync<RpcException>(() => streams.Append(request, context));

		Assert.Equal(StatusCode.InvalidArgument, rejection.StatusCode);
		Assert.False(await request.MoveNext(CancellationToken.None), "part of the request was left unread");
	}
}
