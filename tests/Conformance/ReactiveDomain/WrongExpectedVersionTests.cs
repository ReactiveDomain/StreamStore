using System;
using ReactiveDomain;
using Xunit;

namespace PowerModels.Persistence.Tests;

// Covers KurrentDBConnectionWrapper.AppendToStream translating the KurrentDB client's
// WrongExpectedVersionException into ReactiveDomain's, so optimistic-concurrency callers (e.g.
// StreamStoreRepository.Save) observe the IStreamStoreConnection contract's exception type rather than
// the raw client exception. Without the translation this throws KurrentDB.Client.WrongExpectedVersionException.
[Collection(WebDbCollection.Name)]
public class WrongExpectedVersionTests {
	private readonly IStreamStoreConnection _connection;

	public WrongExpectedVersionTests(WebDbConnectionFixture fixture) => _connection = fixture.Connection;

	private static EventData Event() =>
		new(Guid.NewGuid(), "WevTestEvent", false, new byte[] { 1, 2, 3 }, Array.Empty<byte>());

	[Fact]
	public void append_with_conflicting_expected_version_throws_reactive_domain_exception() {
		var stream = $"wev-{Guid.NewGuid():N}";

		// Create the stream (NoStream is satisfied: the stream does not yet exist).
		_connection.AppendToStream(stream, ExpectedVersion.NoStream, null, Event());

		// Appending again with NoStream now conflicts (the stream exists) -> WrongExpectedVersion.
		var ex = Assert.Throws<WrongExpectedVersionException>(
			() => _connection.AppendToStream(stream, ExpectedVersion.NoStream, null, Event()));

		Assert.Contains(stream, ex.Message);
	}

	[Fact]
	public void append_at_wrong_explicit_revision_throws_reactive_domain_exception() {
		var stream = $"wev-{Guid.NewGuid():N}";

		_connection.AppendToStream(stream, ExpectedVersion.NoStream, null, Event()); // now at revision 0

		// Expected revision 5 does not match the actual tail (0).
		Assert.Throws<WrongExpectedVersionException>(
			() => _connection.AppendToStream(stream, 5, null, Event()));
	}
}
