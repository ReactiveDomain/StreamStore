using ReactiveDomain.StreamStore.Streams;

namespace ReactiveDomain.StreamStore;

// Deterministic in-process (no-timing) white-box probes that need direct SQL / raw-ReadResp access the
// high-level KurrentDB client can't give:
//   * that an accepted user $> link actually materializes link_target_position (the fast self-join path is
//     taken, not the read-time ResolveLink fallback), and
//   * that an Active-but-fully-trimmed stream emits the empty-SUCCESS markers (FirstStreamPosition /
//     LastStreamPosition) with the exact KurrentDB-parity values — invisible through the high-level client,
//     which collapses them to an empty enumerable.
[Trait("Category", "Idempotency")]
public sealed class in_process_link_and_marker_probes : IDisposable {
	private const long Any = -2;
	private const long NoStream = -1;

	private readonly InProcessStreamsHarness _harness = new();

	[Fact]
	public async Task accepted_user_link_materializes_link_target_position() {
		await _harness.AppendAsync("source", NoStream, 1, 2, 3); // revisions 0,1,2
		await _harness.AppendLinkAsync("link-stream", NoStream, "1@source");

		// The column is populated at append time, so reads use the self-join and never fall back to ResolveLink.
		// (If it were left null, the resolution tests would still pass via the fallback — this is what they cannot
		// catch.)
		var target = _harness.QueryUserLinkTargetPosition("link-stream");
		Assert.NotNull(target);
		Assert.True(target > 0);
	}

	[Fact]
	public async Task forward_read_of_fully_trimmed_active_stream_emits_first_and_last_markers() {
		await _harness.AppendAsync("trim-fwd", NoStream, 1, 2, 3); // revisions 0,1,2 (lastVersion = 2)
		await _harness.SetTruncateBeforeAsync("trim-fwd", 3);      // $tb past the end → every event hidden

		var responses = await _harness.ReadRawAsync("trim-fwd", forwards: true);

		// Empty SUCCESS: no events, but the boundary markers are present with KurrentDB-parity values —
		// FirstStreamPosition = lastVersion + 1, LastStreamPosition = lastVersion. NOT a StreamNotFound.
		Assert.DoesNotContain(responses, r => r.ContentCase == ReadResp.ContentOneofCase.Event);
		Assert.DoesNotContain(responses, r => r.ContentCase == ReadResp.ContentOneofCase.StreamNotFound);
		Assert.Equal(3ul, Assert.Single(responses,
			r => r.ContentCase == ReadResp.ContentOneofCase.FirstStreamPosition).FirstStreamPosition);
		Assert.Equal(2ul, Assert.Single(responses,
			r => r.ContentCase == ReadResp.ContentOneofCase.LastStreamPosition).LastStreamPosition);
	}

	[Fact]
	public async Task backward_read_of_fully_trimmed_active_stream_emits_only_last_marker() {
		await _harness.AppendAsync("trim-bwd", NoStream, 1, 2, 3);
		await _harness.SetTruncateBeforeAsync("trim-bwd", 3);

		var responses = await _harness.ReadRawAsync("trim-bwd", forwards: false);

		// Backward empty SUCCESS emits LastStreamPosition only (KurrentDB NextEventNumber = -1), no FirstStreamPosition.
		Assert.DoesNotContain(responses, r => r.ContentCase == ReadResp.ContentOneofCase.Event);
		Assert.DoesNotContain(responses, r => r.ContentCase == ReadResp.ContentOneofCase.StreamNotFound);
		Assert.DoesNotContain(responses, r => r.ContentCase == ReadResp.ContentOneofCase.FirstStreamPosition);
		Assert.Equal(2ul, Assert.Single(responses,
			r => r.ContentCase == ReadResp.ContentOneofCase.LastStreamPosition).LastStreamPosition);
	}

	public void Dispose() => _harness.Dispose();
}
