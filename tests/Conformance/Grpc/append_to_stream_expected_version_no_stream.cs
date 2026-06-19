using KurrentDB.Client;

namespace PowerModels.Persistence;

public class append_to_stream_expected_version_no_stream :
	IClassFixture<append_to_stream_expected_version_no_stream.Fixture> {
	private readonly Fixture _fixture;

	public append_to_stream_expected_version_no_stream(Fixture fixture) {
		_fixture = fixture;
	}

	[Fact]
	public void succeeds() {
		Assert.Equal(StreamState.StreamRevision(0), _fixture.Result.NextExpectedStreamState);
	}

	[Fact]
	public void returns_position() {
		Assert.True(_fixture.Result.LogPosition > Position.Start);
	}

	public class Fixture : KurrentDBClientFixture {
		public IWriteResult Result { get; private set; } = null!;

		protected override Task Given() => Task.CompletedTask;

		protected override async Task When() {
			Result = await Client.AppendToStreamAsync(GetStreamName(), StreamState.NoStream,
				CreateTestEvents());
		}
	}
}
