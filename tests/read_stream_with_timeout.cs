using Grpc.Core;
using KurrentDB.Client;

namespace PowerModels.Persistence;

[Trait("Category", "Network")]
public class read_stream_with_timeout : IClassFixture<read_stream_with_timeout.Fixture> {
	private readonly Fixture _fixture;

	public read_stream_with_timeout(Fixture fixture) {
		_fixture = fixture;
	}

	[Fact]
	public async Task fails_when_operation_expired() {
		var stream = _fixture.GetStreamName();

		await _fixture.Client.AppendToStreamAsync(stream, StreamState.NoStream, _fixture.CreateTestEvents());

		var rpcException = await Assert.ThrowsAsync<RpcException>(() => _fixture.Client
			.ReadStreamAsync(Direction.Backwards, stream, StreamPosition.End,
				maxCount: 1, resolveLinkTos: false, deadline: TimeSpan.Zero)
			.ToArrayAsync().AsTask());

		Assert.Equal(StatusCode.DeadlineExceeded, rpcException.StatusCode);
	}

	public class Fixture : KurrentDBClientFixture {
		protected override Task Given() => Task.CompletedTask;
		protected override Task When() => Task.CompletedTask;
	}
}
