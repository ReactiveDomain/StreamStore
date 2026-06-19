using System.Linq;
using Grpc.Core;
using KurrentDB.Client;

namespace PowerModels.Persistence;

[Trait("Category", "Network")]
[Trait("Category", "PrivateServer")]
public class append_to_stream_event_size_limit : IClassFixture<append_to_stream_event_size_limit.Fixture> {
	// Small per-event limit so a single tiny event trips the boundary (well under the append-size limit,
	// so this exercises the per-event check, not the whole-batch check).
	private const int MaxEventSize = 256;

	private readonly Fixture _fixture;

	public append_to_stream_event_size_limit(Fixture fixture) {
		_fixture = fixture;
	}

	[Fact]
	public async Task fails_and_reports_the_event_size_limit_when_a_single_event_is_too_large() {
		var stream = _fixture.GetStreamName();

		var oversized = new EventData(Uuid.NewUuid(), KurrentDBClientFixture.TestEventType,
			new byte[MaxEventSize * 2], contentType: "application/octet-stream");

		// The client has no typed exception for the per-event-size trailer, so it surfaces as a raw
		// RpcException; assert the status and the reported maximum (the event-size limit, not append size).
		var ex = await Assert.ThrowsAsync<RpcException>(() =>
			_fixture.Client.AppendToStreamAsync(stream, StreamState.NoStream, [oversized]));

		Assert.Equal(StatusCode.InvalidArgument, ex.StatusCode);

		var reported = ex.Trailers.FirstOrDefault(x => x.Key == Constants.Exceptions.MaximumAppendEventSize)?.Value;
		Assert.Equal(MaxEventSize.ToString(), reported);
	}

	public class Fixture : KurrentDBClientFixture {
		protected override int MaxEventSize => append_to_stream_event_size_limit.MaxEventSize;
		protected override Task Given() => Task.CompletedTask;
		protected override Task When() => Task.CompletedTask;
	}
}
