using System;
using System.Threading;
using ReactiveDomain;
using ReactiveDomain.Foundation;
using ReactiveDomain.Messaging;
using ReactiveDomain.Testing;
using Xunit;

namespace ReactiveDomain.StreamStore.Tests;

// #21: the connection must track live subscriptions and tear them down on Close()/Dispose(), and disposal
// (of a subscription and of the connection) must be idempotent — a second Dispose()/Close() is a no-op and
// never surfaces ObjectDisposedException. Runs against whichever backend the lane selects (wrapper or
// LocalDataStore); both are expected to honor the contract.
[Collection(WebDbCollection.Name)]
public class StreamStoreDisposalTests {
	private readonly WebDbConnectionFixture _fixture;
	private readonly IEventSerializer _serializer = new JsonMessageSerializer();
	private readonly IStreamNameBuilder _streamNameBuilder = new PrefixedCamelCaseStreamNameBuilder("UnitTest");

	public StreamStoreDisposalTests(WebDbConnectionFixture fixture) {
		_fixture = fixture;
	}

	private string NewStream() => _streamNameBuilder.GenerateForAggregate(typeof(TestAggregate), Guid.NewGuid());

	// Appending an event first guarantees the stream exists so the subscription establishes promptly
	// (a Subscribe* that never establishes now throws TimeoutException — see #17).
	private void Seed(IStreamStoreConnection conn, string stream) =>
		conn.AppendToStream(stream, ExpectedVersion.Any, null, _serializer.Serialize(new DisposalTestEvent()));

	public class DisposalTestEvent : IMessage {
		public Guid MsgId { get; private set; } = Guid.NewGuid();
	}

	[Fact]
	public void disposing_a_subscription_twice_is_safe() {
		var conn = _fixture.Connection;
		var stream = NewStream();
		Seed(conn, stream);
		long drops = 0;
		var sub = conn.SubscribeToStream(stream, _ => { }, (reason, ex) => Interlocked.Increment(ref drops));

		sub.Dispose();                                   // cancels the pump -> one UserInitiated drop
		var second = Record.Exception(() => sub.Dispose()); // must be a no-op, not ObjectDisposedException

		Assert.Null(second);
		AssertEx.IsOrBecomesTrue(() => Interlocked.Read(ref drops) == 1, TimeSpan.FromSeconds(5),
			msg: $"Expected exactly one drop, got {Interlocked.Read(ref drops)} on {conn.ConnectionName}");
		Thread.Sleep(200);
		Assert.Equal(1, Interlocked.Read(ref drops));    // second dispose produced no extra drop
	}

	[Fact]
	public void closing_the_connection_disposes_outstanding_subscriptions() {
		// A throwaway connection so Close() doesn't tear down the shared fixture connection.
		using var conn = _fixture.CreateConnection("disposal-close");
		var streamA = NewStream();
		var streamB = NewStream();
		Seed(conn, streamA);
		Seed(conn, streamB);
		long drops = 0;
		conn.SubscribeToStream(streamA, _ => { }, (reason, ex) => Interlocked.Increment(ref drops));
		conn.SubscribeToStream(streamB, _ => { }, (reason, ex) => Interlocked.Increment(ref drops));

		conn.Close();

		AssertEx.IsOrBecomesTrue(() => Interlocked.Read(ref drops) == 2, TimeSpan.FromSeconds(5),
			msg: $"Expected both outstanding subscriptions dropped on Close(), got {Interlocked.Read(ref drops)}");
	}

	[Fact]
	public void closing_or_disposing_the_connection_twice_is_safe() {
		var conn = _fixture.CreateConnection("disposal-idempotent");
		var stream = NewStream();
		Seed(conn, stream);
		conn.SubscribeToStream(stream, _ => { }, (reason, ex) => { });

		conn.Close();
		Assert.Null(Record.Exception(() => conn.Close()));
		conn.Dispose();
		Assert.Null(Record.Exception(() => conn.Dispose()));
	}
}
