using System.Text;
using Grpc.Core;
using ReactiveDomain.StreamStore.Streams;

namespace ReactiveDomain.StreamStore;

// Append-time enforcement of the metastream data contract: every event written to a $$<stream> must carry
// a JSON OBJECT body (or empty, read as "{}"). The newest metastream event's data IS the stream's current
// metadata, so before this validation a payload like `42` was accepted and later crashed the write loop
// when Delete/undelete parsed it for $maxCount ($tb mirroring). Also pins that only metadata-carrying event
// types ($metadata + the lifecycle markers) feed the server's lifecycle carry-forward.
public sealed class metastream_data_validation : IDisposable {
	private const long Any = -2;
	private const long NoStream = -1;

	private readonly InProcessStreamsHarness _harness = new();

	private static byte[] Utf8(string text) => Encoding.UTF8.GetBytes(text);

	private Task<AppendResp> AppendToMetastreamAsync(string stream, string payload,
		string eventType = "diagnostic") =>
		_harness.AppendRawAsync("$$" + stream, Any, eventType,
			Constants.Metadata.ContentTypes.ApplicationJson, Utf8(payload));

	[Fact]
	public async Task non_json_data_appended_to_metastream_is_rejected() {
		var ex = await Assert.ThrowsAsync<RpcException>(() => AppendToMetastreamAsync("meta-val-1", "not json"));
		Assert.Equal(StatusCode.InvalidArgument, ex.StatusCode);
	}

	[Theory]
	[InlineData("42")]
	[InlineData("[1,2]")]
	[InlineData("\"text\"")]
	[InlineData("null")]
	public async Task non_object_json_appended_to_metastream_is_rejected(string payload) {
		var ex = await Assert.ThrowsAsync<RpcException>(() => AppendToMetastreamAsync("meta-val-2", payload));
		Assert.Equal(StatusCode.InvalidArgument, ex.StatusCode);
	}

	[Fact]
	public async Task empty_data_appended_to_metastream_is_allowed() {
		var response = await _harness.AppendRawAsync("$$meta-val-3", Any, "diagnostic",
			Constants.Metadata.ContentTypes.ApplicationJson, []);
		Assert.Equal(AppendResp.ResultOneofCase.Success, response.ResultCase);
	}

	[Fact]
	public async Task json_object_custom_event_appended_to_metastream_is_allowed() {
		var response = await AppendToMetastreamAsync("meta-val-4", "{\"note\":\"probe\"}");
		Assert.Equal(AppendResp.ResultOneofCase.Success, response.ResultCase);
	}

	[Fact]
	public async Task link_event_appended_to_metastream_is_rejected() {
		const int A = 71;
		const string stream = "meta-val-links";
		await _harness.AppendAsync(stream, NoStream, A);

		// A $> payload ("0@stream") is not a JSON object — links have no meaning in a metastream.
		var ex = await Assert.ThrowsAsync<RpcException>(
			() => _harness.AppendLinkAsync("$$" + stream, Any, $"0@{stream}"));
		Assert.Equal(StatusCode.InvalidArgument, ex.StatusCode);
	}

	// A JSON object with a non-numeric $maxCount passes the shape validation; the value-level parse must
	// degrade to "no floor" instead of crashing the write loop when Delete carries the metadata forward
	// (pre-fix: uncaught InvalidOperationException from ReadMetadataLong killed the Delete RPC).
	[Fact]
	public async Task wrong_value_type_in_metadata_object_does_not_crash_delete() {
		const int A = 81;
		const string stream = "meta-val-badvalue";
		await _harness.AppendAsync(stream, NoStream, A);

		var response = await AppendToMetastreamAsync(stream, "{\"$maxCount\":\"x\"}",
			Constants.EventTypes.StreamMetadata);
		Assert.Equal(AppendResp.ResultOneofCase.Success, response.ResultCase);

		// Delete parses the metadata for mirroring; it must succeed and the write loop must stay alive.
		await _harness.DeleteAsync(stream, Any);
		var after = await _harness.AppendAsync("other-" + stream, NoStream, A + 1);
		Assert.Equal(AppendResp.ResultOneofCase.Success, after.ResultCase);
	}

	// Lifecycle transitions carry forward the latest METADATA-CARRYING event, not just the newest metastream
	// event: a custom diagnostic event appended after $metadata must not become the snapshot in the
	// $streamSoftDeleted marker (pre-fix it did, erasing $maxCount from the mirrored columns).
	[Fact]
	public async Task custom_metastream_event_does_not_become_authoritative_metadata() {
		const int A = 91;
		const string stream = "meta-val-authority";
		await _harness.AppendAsync(stream, NoStream, A);

		await AppendToMetastreamAsync(stream, "{\"$maxCount\":5}", Constants.EventTypes.StreamMetadata);
		await AppendToMetastreamAsync(stream, "{\"note\":\"junk\"}");

		await _harness.DeleteAsync(stream, Any);

		var responses = await _harness.ReadRawAsync("$$" + stream, forwards: true);
		var marker = responses
			.Where(r => r.ContentCase == ReadResp.ContentOneofCase.Event)
			.Select(r => r.Event.Event)
			.Single(e => e.Metadata[Constants.Metadata.Type] == Constants.EventTypes.StreamSoftDeleted);
		Assert.Equal("{\"$maxCount\":5}", marker.Data.ToStringUtf8());
	}

	[Fact]
	public async Task rejected_metastream_append_leaves_no_partial_state() {
		const string stream = "meta-val-atomic";
		var messagesBefore = _harness.CountMessages();

		await Assert.ThrowsAsync<RpcException>(() => AppendToMetastreamAsync(stream, "[]"));

		// Validation runs before any DB work: no metastream row, no messages.
		Assert.Null(_harness.QueryStreamVersionByOriginalName("$$" + stream));
		Assert.Equal(messagesBefore, _harness.CountMessages());
	}

	public void Dispose() => _harness.Dispose();
}
