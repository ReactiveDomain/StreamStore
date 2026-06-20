using Grpc.Core;
using KurrentDB.Client;

namespace PowerModels.Persistence;

// A ~16MB oversize upload races the server's gRPC receive-limit abort over HTTP/2. On the shared
// fast host this upload competes with ~50 parallel tests for one Kestrel host + one serialized
// writer; under that contention the abort-vs-send race can stall the client past its deadline and
// the rejection surfaces as DeadlineExceeded instead of ResourceExhausted/Cancelled. Run it on a
// private isolated host (like append_to_stream_limits / _event_size_limit) so it isn't contended.
[Trait("Category", "PrivateServer")]
public class sending_and_receiving_large_messages : IClassFixture<sending_and_receiving_large_messages.Fixture> {
	private readonly Fixture _fixture;

	public sending_and_receiving_large_messages(Fixture fixture, ITestOutputHelper outputHelper) {
		_fixture = fixture;
	}

	[Fact]
	public async Task over_the_hard_limit() {
		var streamName = _fixture.GetStreamName();
		var ex = await Assert.ThrowsAsync<RpcException>(() => _fixture.Client.AppendToStreamAsync(
			streamName, StreamState.NoStream,
			_fixture.LargeEvent));

		// The oversize append must be rejected. The clean rejection is ResourceExhausted (the server
		// enforces the max append/event size). Over HTTP/2 there is a race between the server aborting the
		// oversized request stream + sending that status and the client finishing its send: when the client
		// loses that race it observes Cancelled instead. Both mean "rejected" (a successful append would not
		// throw at all), so accept either rather than flaking under load.
		Assert.Contains(ex.StatusCode, (StatusCode[]) [StatusCode.ResourceExhausted, StatusCode.Cancelled]);
	}

	public class Fixture : KurrentDBClientFixture {
		private const int MaximumSize = 16 * 1024 * 1024 - 10000; // magic number

		// Isolated private host: the oversize upload must not race the shared host under parallel load.
		protected override bool RequiresPrivateTestServer => true;

		public Fixture() : base() {

		}

		public IEnumerable<EventData> LargeEvent => CreateTestEvents()
			.Select(e => new EventData(e.EventId, "-", new byte[MaximumSize + 1]));

		protected override Task Given() => Task.CompletedTask;
		protected override Task When() => Task.CompletedTask;
	}
}
