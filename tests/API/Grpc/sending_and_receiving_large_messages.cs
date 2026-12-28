using System.Buffers.Binary;
using System.Net;
using System.Net.Http.Headers;
using Grpc.Core;
using KurrentDB.Client;

namespace ReactiveDomain.StreamStore;

// Runs on a private host so that 16 MB uploads do not slow the tests sharing the main one.
[Trait("Category", "PrivateServer")]
public class sending_and_receiving_large_messages : IClassFixture<sending_and_receiving_large_messages.Fixture> {
	private static readonly TimeSpan Hang = TimeSpan.FromSeconds(20);
	private readonly Fixture _fixture;

	public sending_and_receiving_large_messages(Fixture fixture, ITestOutputHelper outputHelper) {
		_fixture = fixture;
	}

	[Fact]
	public async Task over_the_hard_limit() {
		var ex = await Assert.ThrowsAsync<RpcException>(() => _fixture.Client.AppendToStreamAsync(
			_fixture.GetStreamName(), StreamState.NoStream, _fixture.LargeEvent));

		Assert.Equal(StatusCode.ResourceExhausted, ex.StatusCode);
	}

	// Ending the call sooner races the rest of the upload, which can hang the client or cost it the whole connection.
	[Fact]
	public async Task over_the_hard_limit_is_not_rejected_until_the_upload_ends() {
		var upload = new PausedUpload(messageSize: 5 * 1024 * 1024);
		using var client = new HttpClient(new HttpClientHandler {
			ServerCertificateCustomValidationCallback = HttpClientHandler.DangerousAcceptAnyServerCertificateValidator
		});
		using var request = new HttpRequestMessage(HttpMethod.Post,
			$"https://localhost:{_fixture.TestServer.BoundPort}/event_store.client.streams.Streams/Append") {
			Version = HttpVersion.Version20,
			VersionPolicy = HttpVersionPolicy.RequestVersionExact,
			Content = upload
		};
		request.Headers.TE.ParseAdd("trailers");

		var responding = client.SendAsync(request, HttpCompletionOption.ResponseHeadersRead);
		await upload.Paused.WaitAsync(Hang);
		// Long enough for a server that does not wait to have answered.
		await Task.WhenAny(responding, Task.Delay(TimeSpan.FromSeconds(1)));
		Assert.False(responding.IsCompleted);

		upload.Resume();
		using var response = await responding.WaitAsync(Hang);
		await response.Content.ReadAsByteArrayAsync().WaitAsync(Hang);
		var status = response.TrailingHeaders.Concat(response.Headers).First(header => header.Key == "grpc-status");
		Assert.Equal(((int)StatusCode.ResourceExhausted).ToString(), status.Value.Single());
	}

	// One gRPC message whose remainder after the first 1 KB is held back until Resume.
	private sealed class PausedUpload : HttpContent {
		private readonly byte[] _message;
		private readonly TaskCompletionSource _paused = new(TaskCreationOptions.RunContinuationsAsynchronously);
		private readonly TaskCompletionSource _resumed = new(TaskCreationOptions.RunContinuationsAsynchronously);

		public PausedUpload(int messageSize) {
			_message = new byte[5 + messageSize]; // an uncompressed flag and a big-endian length come first
			BinaryPrimitives.WriteInt32BigEndian(_message.AsSpan(1), messageSize);
			Headers.ContentType = new MediaTypeHeaderValue("application/grpc");
		}

		public Task Paused => _paused.Task;
		public void Resume() => _resumed.SetResult();

		protected override async Task SerializeToStreamAsync(Stream stream, TransportContext? context) {
			// Within the initial flow-control window, so it is sent even if the server reads nothing.
			await stream.WriteAsync(_message.AsMemory(0, 1024));
			await stream.FlushAsync();
			_paused.SetResult();
			await _resumed.Task;
			await stream.WriteAsync(_message.AsMemory(1024));
		}

		protected override bool TryComputeLength(out long length) {
			length = 0;
			return false;
		}
	}

	public class Fixture : ESDBClientFixture {
		private const int MaximumSize = 16 * 1024 * 1024 - 10000; // magic number

		protected override bool RequiresPrivateTestServer => true;

		public Fixture() : base() {

		}

		public IEnumerable<EventData> LargeEvent => CreateTestEvents()
			.Select(e => new EventData(e.EventId, "-", new byte[MaximumSize + 1]));

		protected override Task Given() => Task.CompletedTask;
		protected override Task When() => Task.CompletedTask;
	}
}
