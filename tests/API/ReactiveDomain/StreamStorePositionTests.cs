using System;
using ReactiveDomain;
using ReactiveDomain.Foundation;
using ReactiveDomain.Messaging;
using ReactiveDomain.Testing;
using Xunit;

namespace ReactiveDomain.StreamStore.Tests;

// #252: RecordedEvent.Position carries the global $all position on stream reads. The gRPC host stamps it and
// RD 0.16.0's GrpcConnectionWrapper maps OriginalPosition; DataStore stamps it from the $all index. Both
// backends must return a non-null, strictly increasing position across a stream's events — the property a
// read model needs to resume $all from a saved position.
[Collection(WebDbCollection.Name)]
public class StreamStorePositionTests {
	private readonly WebDbConnectionFixture _fixture;
	private readonly IStreamNameBuilder _streamNameBuilder = new PrefixedCamelCaseStreamNameBuilder("UnitTest");
	private readonly IEventSerializer _serializer = new JsonMessageSerializer();

	public StreamStorePositionTests(WebDbConnectionFixture fixture) {
		_fixture = fixture;
	}

	[Fact]
	public void stream_read_carries_the_all_position() {
		var conn = _fixture.Connection;
		var stream = _streamNameBuilder.GenerateForAggregate(typeof(TestAggregate), Guid.NewGuid());

		const int count = 5;
		for (var i = 0; i < count; i++) {
			conn.AppendToStream(stream, ExpectedVersion.Any, null,
				_serializer.Serialize(new PositionTestEvent()));
		}

		var slice = conn.ReadStreamForward(stream, 0, count);
		Assert.NotNull(slice);
		Assert.Equal(count, slice!.Events.Length);

		Position? previous = null;
		foreach (var evt in slice.Events) {
			Assert.True(evt.Position.HasValue,
				$"RecordedEvent {evt.EventNumber} on {conn.ConnectionName} has no $all Position");
			if (previous is { } p) {
				Assert.True(p < evt.Position!.Value,
					$"$all Position not increasing on {conn.ConnectionName}: {p.CommitPosition} !< {evt.Position.Value.CommitPosition}");
			}
			previous = evt.Position;
		}
	}

	public class PositionTestEvent : IMessage {
		public Guid MsgId { get; private set; } = Guid.NewGuid();
	}
}
