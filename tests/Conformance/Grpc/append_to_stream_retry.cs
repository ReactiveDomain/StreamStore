using Grpc.Core;
using KurrentDB.Client;
using Polly;

namespace PowerModels.Persistence;

[Trait("Category", "Network")]
[Trait("Category", "PrivateServer")]
public class append_to_stream_retry : IClassFixture<append_to_stream_retry.Fixture> {
	private readonly Fixture _fixture;

	public append_to_stream_retry(Fixture fixture) {
		_fixture = fixture;
	}

	[Fact]
	public async Task can_retry() {
		var stream = _fixture.GetStreamName();

		// can definitely write without throwing
		var nextExpected = (await WriteAnEventAsync(StreamState.NoStream)).NextExpectedStreamState;
		Assert.Equal(StreamState.StreamRevision(0), nextExpected);

		await _fixture.TestServer.StopAsync();

		// writeTask cannot complete because ES is stopped
		var ex = await Assert.ThrowsAnyAsync<Exception>(() => WriteAnEventAsync(StreamState.StreamRevision(0)));
		Assert.True(ex is RpcException {
			Status: {
				StatusCode: StatusCode.Unavailable
			}
		} or DiscoveryException);

		await _fixture.TestServer.StartAsync().WithTimeout();

		// write can be retried
		var writeResult = await Policy
			.Handle<Exception>()
			.WaitAndRetryAsync(5, _ => TimeSpan.FromSeconds(3))
			.ExecuteAsync(async () => await WriteAnEventAsync(StreamState.StreamRevision(0)));

		Assert.Equal(StreamState.StreamRevision(1), writeResult.NextExpectedStreamState);

		Task<IWriteResult> WriteAnEventAsync(StreamState expectedRevision) => _fixture.Client.AppendToStreamAsync(
			streamName: stream,
			expectedState: expectedRevision,
			eventData: _fixture.CreateTestEvents(1));
	}

	public class Fixture : KurrentDBClientFixture {
		protected override bool RequiresPrivateTestServer => true;

		// Fail fast when the server is stopped instead of retrying discovery for a long time.
		protected override int MaxDiscoverAttempts => 2;

		protected override Task Given() => Task.CompletedTask;
		protected override Task When() => Task.CompletedTask;
	}
}
