using System;
using System.IO;
using System.Threading.Tasks;
using Microsoft.Extensions.Logging.Abstractions;
using ReactiveDomain;
using ReactiveDomain.StreamStore.Grpc;
using ReactiveDomain.StreamStore.Testing;
using SpreadsheetAdapter;
using Xunit;

namespace ReactiveDomain.StreamStore.Tests;

// #19: a host configured with a token requires `authorization: Bearer <token>` on every call. This also
// closes #18's end-to-end gap — it proves the client BearerTokenInterceptor actually puts the header on the
// wire (over the no-cert-verify transport) and the server reads it. Builds its own token-requiring Sqlite host
// so it is independent of the shared open host, and runs on any lane.
public class BearerAuthEndToEndTests {
	private const string Token = "s3cret-token";

	private static ESDBConnectionWrapper Wrapper(int port, string? token) =>
		new("auth-test", new Uri($"esdb://localhost:{port}/?tlsVerifyCert=false"), token, NullLogger.Instance);

	[Fact]
	public async Task token_required_host_accepts_the_token_and_rejects_missing_or_wrong_tokens() {
		var dbFile = new FileInfo(Path.Combine(Path.GetTempPath(), $"streamstore_authtest_{Guid.NewGuid():N}.db"));
		var options = StorageOptions.ForSqlite(dbFile);
		var server = new GrpcTestServer(() => GrpcTestServer.Build(
			options, SharedGrpcHostDefaults.MaxAppendSize, SharedGrpcHostDefaults.MaxEventSize,
			expectedToken: Token));
		await server.StartAsync();
		try {
			var port = server.BoundPort;

			// Correct token: the connection-wide BearerTokenInterceptor stamps the header, the server accepts,
			// and a read of a missing stream round-trips to StreamNotFoundSlice.
			using (var authed = Wrapper(port, Token)) {
				Assert.IsType<StreamNotFoundSlice>(authed.ReadStreamForward("no-such-stream", 0, 1));
			}

			// No token and wrong token: the server rejects with UNAUTHENTICATED, surfaced as an exception.
			using (var anonymous = Wrapper(port, null)) {
				Assert.NotNull(Record.Exception(() => anonymous.ReadStreamForward("no-such-stream", 0, 1)));
			}
			using (var wrong = Wrapper(port, "not-the-token")) {
				Assert.NotNull(Record.Exception(() => wrong.ReadStreamForward("no-such-stream", 0, 1)));
			}
		} finally {
			await server.StopAsync();
			try {
				if (dbFile.Exists) {
					dbFile.Delete();
				}
			} catch (IOException) {
				// Temp file still locked by the just-stopped host; leave it for the OS to reap.
			}
		}
	}
}
