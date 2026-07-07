using KurrentDB.Client;
using ReactiveDomain.StreamStore.Streams;

namespace ReactiveDomain.StreamStore;

// In-process invariants for soft-delete metastream naming, DB rows, and the write-through header cache:
// the metastream is recorded at revision 0 under its hash and $$-prefixed original name, the cache mirrors
// that, the $$$$ "metastream of a metastream" trap stays distinct, and an append at the recreated revision
// succeeds. Runs on whichever backend the shell targets (the harness honors StorageTarget).
public sealed class soft_delete_metastream_diagnostics : IDisposable {
	private const int NoStream = -1;
	private const int A = 1;
	private const int B = 2;
	private const int X = 99;

	private readonly InProcessStreamsHarness _harness = new();

	[Fact]
	public async Task after_soft_delete_metastream_db_version_is_zero_by_hash_and_original_name() {
		const string userStream = "diag-soft-delete-meta";
		var metastream = SystemStreams.MetastreamOf(userStream);

		await _harness.AppendAsync(userStream, NoStream, A, B);
		await _harness.DeleteAsync(userStream, 1);

		Assert.Equal(0, _harness.QueryStreamVersion(metastream));
		Assert.Equal(0, _harness.QueryStreamVersionByOriginalName(metastream));
	}

	[Fact]
	public void metastream_hash_matches_server_and_differs_from_user_stream() {
		const string userStream = "diag-hash";
		var metastream = SystemStreams.MetastreamOf(userStream);

		var harnessHash = InProcessStreamsHarness.ComputeStreamNameHash(metastream);
		var serverHash = Grpc.Streams.StreamNameHashForTests(metastream);

		Assert.Equal(harnessHash, serverHash);
		Assert.NotEqual(
			InProcessStreamsHarness.ComputeStreamNameHash(userStream),
			InProcessStreamsHarness.ComputeStreamNameHash(metastream));
	}

	[Fact]
	public async Task after_soft_delete_metastream_metadata_row_is_under_double_dollar_original_name() {
		const string userStream = "diag-id-original";
		var metastream = SystemStreams.MetastreamOf(userStream);
		var quadrupleDollar = "$$" + metastream;

		await _harness.AppendAsync(userStream, NoStream, A);
		await _harness.DeleteAsync(userStream, 0);

		Assert.Equal(0, _harness.QueryStreamVersionByOriginalName(metastream));
		Assert.Null(_harness.QueryStreamVersionByOriginalName(quadrupleDollar));
		// User stream row remains from the append; soft delete adds metadata on $$user, not $$$$user.
		Assert.NotNull(_harness.QueryStreamVersionByOriginalName(userStream));
	}

	[Fact]
	public async Task after_soft_delete_header_cache_has_metastream_at_revision_zero() {
		const string userStream = "diag-cache";
		var metastream = SystemStreams.MetastreamOf(userStream);

		await _harness.AppendAsync(userStream, NoStream, A, B);
		await _harness.DeleteAsync(userStream, 1);

		Assert.True(_harness.TryGetHeaderCacheVersion(metastream, out var cachedVersion));
		Assert.Equal(0, cachedVersion);
		Assert.False(_harness.TryGetHeaderCacheVersion(userStream, out _));
	}

	[Fact]
	public void metastream_of_metastream_produces_quad_dollar_trap() {
		const string userStream = "diag-trap";
		var metastream = SystemStreams.MetastreamOf(userStream);
		var wrongName = SystemStreams.MetastreamOf(metastream);

		Assert.Equal("$$$$" + userStream, wrongName);
		Assert.NotEqual(
			InProcessStreamsHarness.ComputeStreamNameHash(metastream),
			InProcessStreamsHarness.ComputeStreamNameHash(wrongName));
	}

	[Fact]
	public async Task after_soft_delete_metastream_append_at_revision_zero_succeeds() {
		const string userStream = "diag-append-meta";
		var metastream = SystemStreams.MetastreamOf(userStream);

		await _harness.AppendAsync(userStream, NoStream, A, B);
		await _harness.DeleteAsync(userStream, 1);

		Assert.Equal(0, _harness.QueryStreamVersion(metastream));
		Assert.True(_harness.TryGetHeaderCacheVersion(metastream, out var cachedVersion));
		Assert.Equal(0, cachedVersion);

		// Appending to a soft-deleted stream's metastream recreates (un-deletes) it: the event lands at revision 1
		// and the server appends an explicit $streamUndeleted transition marker at revision 2, so the metastream head
		// — and thus CurrentRevision — is 2 (the next-expected version the client must use).
		var response = await _harness.AppendAsync(metastream, 0, X);
		Assert.Equal(AppendResp.ResultOneofCase.Success, response.ResultCase);
		Assert.Equal(2ul, response.Success.CurrentRevision);
		Assert.Equal(2, _harness.QueryStreamVersion(metastream));
	}

	public void Dispose() => _harness.Dispose();
}
