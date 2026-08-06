using System;
using System.Collections.Generic;
using ReactiveDomain;
using ReactiveDomain.Foundation;
using ReactiveDomain.Messaging;
using ReactiveDomain.Testing;
using Xunit;

namespace ReactiveDomain.StreamStore.Tests;

// ReactiveDomain's canonical IStreamStoreConnection read-conformance suite, copied from
// ReactiveDomain.Testing/EventStore and repointed at the wrapper over the web DB. The mock store was
// stripped from _stores so only the wrapper is exercised; see review notes for adapted/skipped tests.
[Collection(WebDbCollection.Name)]
public class StreamStoreReadTests {
	private readonly List<IStreamStoreConnection> _stores = new List<IStreamStoreConnection>();
	private readonly IEventSerializer _serializer = new JsonMessageSerializer();
	private readonly string _streamName;
	private readonly int _lastEvent;

	public StreamStoreReadTests(WebDbConnectionFixture fixture) {
		IStreamNameBuilder streamNameBuilder = new PrefixedCamelCaseStreamNameBuilder("UnitTest");

		_stores.Add(fixture.Connection);

		_streamName = streamNameBuilder.GenerateForAggregate(typeof(TestAggregate), Guid.NewGuid());
		var eventCount = 10;
		foreach (var store in _stores) {
			AppendEvents(eventCount, store, _streamName);
		}

		_lastEvent = eventCount - 1;
	}
	private void AppendEvents(int numEventsToBeSent, IStreamStoreConnection conn, string streamName) {
		for (int evtNumber = 0; evtNumber < numEventsToBeSent; evtNumber++) {
			var evt = new ReadTestTestEvent(evtNumber);
			conn.AppendToStream(streamName, ExpectedVersion.Any, null, _serializer.Serialize(evt));
		}
	}
	[Fact]
	public void connection_name_is_set() {
		// ADAPTED: original news up a standalone MockStreamStoreConnection(name); the wrapper requires a
		// live server URI to construct, so assert the fixture connection reports its configured name.
		Assert.Equal("WebDbFixture", _stores[0].ConnectionName);
	}
	[Fact]
	public void recorded_event_created_epoch_is_unix_milliseconds() {
		// #20: CreatedEpoch must be milliseconds since the Unix epoch, not Created.Ticks (100 ns since year
		// 0001). Pin it against a wall-clock window around the append so a regression to ticks fails loudly.
		foreach (var conn in _stores) {
			var streamName = $"EpochTest-{Guid.NewGuid()}";
			var before = DateTimeOffset.UtcNow.ToUnixTimeMilliseconds();
			conn.AppendToStream(streamName, ExpectedVersion.Any, null, _serializer.Serialize(new ReadTestTestEvent(0)));
			var after = DateTimeOffset.UtcNow.ToUnixTimeMilliseconds();

			var slice = conn.ReadStreamForward(streamName, 0, 1);
			Assert.Equal(1, slice.Events.Length);
			var created = slice.Events[0].CreatedEpoch;
			// This pins the UNIT and ORIGIN (Unix-ms), which is what #20 is about: ticks-since-0001 (~6.4e17)
			// or ticks/ms-since-0001 (~6.4e13) fall many orders of magnitude outside this window. The window is
			// deliberately a full day wide so this test stays about the unit only; the exact UTC instant
			// (the #26 timezone-offset bug) is pinned by recorded_event_created_is_the_utc_append_instant.
			const long oneDayMs = 24L * 60 * 60 * 1000;
			Assert.True(created >= before - oneDayMs && created <= after + oneDayMs,
				$"CreatedEpoch {created} is not plausible Unix-milliseconds near [{before}, {after}] (likely a ticks regression)");
		}
	}

	[Fact]
	public void recorded_event_created_is_the_utc_append_instant() {
		// #26: Created/CreatedEpoch must identify the actual UTC instant of the append, not the server's
		// local wall-clock digits relabelled as UTC. The host's read path parsed the stored "...+00:00"
		// string with DateTimeStyles.RoundtripKind, which converts to LOCAL time, so a machine at UTC-4
		// read events back four hours in the past. CI containers run in UTC, where that offset is zero and
		// the bug is invisible — so shift this process's local zone for the duration of the test. The gRPC
		// host runs in-process (WebDbConnectionFixture), so its parse path sees the shifted zone and a
		// RoundtripKind regression fails here even in UTC CI. (Windows ignores TZ; there the test still
		// pins Created against the UTC append window using the machine's own zone.)
		var originalTz = Environment.GetEnvironmentVariable("TZ");
		try {
			Environment.SetEnvironmentVariable("TZ", "Australia/Brisbane"); // UTC+10, no DST
			TimeZoneInfo.ClearCachedData();

			foreach (var conn in _stores) {
				var streamName = $"UtcInstantTest-{Guid.NewGuid()}";
				var before = DateTime.UtcNow;
				conn.AppendToStream(streamName, ExpectedVersion.Any, null, _serializer.Serialize(new ReadTestTestEvent(0)));
				var after = DateTime.UtcNow;

				var slice = conn.ReadStreamForward(streamName, 0, 1);
				var evt = Assert.Single(slice.Events);

				// A five-minute tolerance absorbs clock skew against an external server while staying far
				// below any plausible timezone offset (the smallest in use is 30 minutes).
				var lo = before.AddMinutes(-5);
				var hi = after.AddMinutes(5);

				Assert.Equal(DateTimeKind.Utc, evt.Created.Kind);
				Assert.True(evt.Created >= lo && evt.Created <= hi,
					$"Created {evt.Created:O} is outside the UTC append window [{before:O}, {after:O}] — offset {(evt.Created - before).TotalHours:F2} h suggests a local-time parse regression (#26)");

				var epochInstant = DateTime.UnixEpoch.AddMilliseconds(evt.CreatedEpoch);
				Assert.True(epochInstant >= lo && epochInstant <= hi,
					$"CreatedEpoch {evt.CreatedEpoch} ({epochInstant:O}) is outside the UTC append window [{before:O}, {after:O}] — offset {(epochInstant - before).TotalHours:F2} h suggests a local-time parse regression (#26)");
			}
		} finally {
			Environment.SetEnvironmentVariable("TZ", originalTz);
			TimeZoneInfo.ClearCachedData();
		}
	}

	[Fact]
	public void can_create_then_delete_stream() {

		foreach (var conn in _stores) {
			var streamName = $"ReadTest-{Guid.NewGuid()}";
			conn.AppendToStream(streamName, ExpectedVersion.Any, null, _serializer.Serialize(new ReadTestTestEvent(1)));
			var slice = conn.ReadStreamForward(streamName, 0, 1);

			// Ensure stream has been created
			Assert.IsNotType<StreamNotFoundSlice>(slice);
			Assert.IsNotType<StreamDeletedSlice>(slice);

			conn.DeleteStream(streamName, ExpectedVersion.Any);

			// Ensure stream has been deleted
			// We do not support soft delete so StreamNotFoundSlice instead of StreamDeletedSlice
			Assert.IsType<StreamNotFoundSlice>(conn.ReadStreamForward(streamName, 0, 1));
		}
	}
	// FLAG (skipped): DataStore/mock rejects deleting the "$streams" index stream. The web DB has no
	// "$streams" index stream, and system-stream delete behavior differs; server-side delete is already
	// covered by the 211 API tests (deleting_stream.cs). See review notes.
	// TODO: review whether the web DB should maintain a "$streams" index stream (ESDB's $streams
	// system projection lists every stream; some read models enumerate it). If added, un-skip this test
	// and assert system streams cannot be deleted; otherwise keep skipped and document the divergence.
	/*[Fact(Skip = "Web DB has no $streams index stream; system-stream delete semantics differ (see review notes / TODO).")]
	public void cannot_delete_system_streams() {
		foreach (var conn in _stores) {
			Assert.Throws<AggregateException>(() => conn.DeleteStream("$streams", ExpectedVersion.Any));
		}
	}
	*/
	[Fact]
	public void soft_deleting_a_missing_stream_throws() {
		// A soft delete writes a $tb metadata marker to hide a stream's events. A stream that has never
		// existed (no events and no metastream) has nothing to hide, so ESDB/KurrentDB reject it with
		// WrongExpectedVersion regardless of expected version — including Any. (The legacy ESDB acceptance
		// suite only "deletes a missing stream" after first calling SetStreamMetadata, which creates the
		// metastream; this suite deliberately does not prime metadata.)
		foreach (var conn in _stores) {
			var name = $"Missing-{Guid.NewGuid()}";
			Assert.Throws<WrongExpectedVersionException>(() => conn.DeleteStream(name, ExpectedVersion.Any));
			Assert.Throws<WrongExpectedVersionException>(() => conn.DeleteStream(name, ExpectedVersion.EmptyStream));
			Assert.Throws<WrongExpectedVersionException>(() => conn.DeleteStream(name, ExpectedVersion.NoStream));

			// StreamExists (-4) is rejected client-side by the wrapper before it reaches the server.
			Assert.Throws<ArgumentOutOfRangeException>(() => conn.DeleteStream(name, ExpectedVersion.StreamExists));
		}
	}

	[Fact]
	public void hard_deleting_a_missing_stream_succeeds() {
		// Unlike a soft delete, a hard delete (tombstone) writes a permanent "deleted" marker, which is
		// meaningful even for a stream that never existed, so Any/NoStream succeed.
		foreach (var conn in _stores) {
			conn.HardDeleteStream($"Missing-{Guid.NewGuid()}", ExpectedVersion.Any);
			conn.HardDeleteStream($"Missing-{Guid.NewGuid()}", ExpectedVersion.NoStream);
		}
	}

	[Fact]
	public void can_read_stream_forward() {


		foreach (var conn in _stores) {

			//before the beginning 
			var startFrom = -3;
			var count = 4;
			Assert.Throws<ArgumentOutOfRangeException>(() => conn.ReadStreamForward(
				_streamName,
				startFrom,
				count));

			//from the beginning
			startFrom = StreamPosition.Start;  // Start == 0
			var slice = conn.ReadStreamForward(
				_streamName,
				startFrom,
				count);

			Assert.True(count == slice.Events.Length, "Failed to read events forward");
			Assert.Equal(startFrom, slice.FromEventNumber);
			Assert.Equal(_lastEvent, slice.LastEventNumber);
			Assert.Equal(startFrom + count, slice.NextEventNumber);
			Assert.False(slice.IsEndOfStream);
			Assert.Equal(ReadDirection.Forward, slice.ReadDirection);
			Assert.True(string.CompareOrdinal(_streamName, slice.Stream) == 0);
			var j = startFrom;
			for (long i = 0; i < count; i++) {
				var evt = (ReadTestTestEvent)_serializer.Deserialize(slice.Events[i]);
				Assert.True(j == evt.MessageNumber, $"Expected {j} got {evt.MessageNumber}");
				j++;
			}

			//from the middle
			startFrom = 3;
			slice = conn.ReadStreamForward(
				_streamName,
				startFrom,
				count);

			Assert.True(count == slice.Events.Length, "Failed to read events forward");
			Assert.Equal(startFrom, slice.FromEventNumber);
			Assert.Equal(_lastEvent, slice.LastEventNumber);
			Assert.Equal(startFrom + count, slice.NextEventNumber);
			Assert.False(slice.IsEndOfStream);
			Assert.Equal(ReadDirection.Forward, slice.ReadDirection);
			Assert.True(string.CompareOrdinal(_streamName, slice.Stream) == 0);
			j = startFrom;
			for (long i = 0; i < count; i++) {
				var evt = (ReadTestTestEvent)_serializer.Deserialize(slice.Events[i]);
				Assert.True(j == evt.MessageNumber, $"Expected {j} got {evt.MessageNumber}");
				j++;
			}
			//to the end
			startFrom = 6;
			slice = conn.ReadStreamForward(
				_streamName,
				startFrom,
				count);

			Assert.True(count == slice.Events.Length, "Failed to read events forward");
			Assert.Equal(startFrom, slice.FromEventNumber);
			Assert.Equal(_lastEvent, slice.LastEventNumber);
			Assert.Equal(startFrom + count, slice.NextEventNumber);
			Assert.True(slice.IsEndOfStream);
			Assert.Equal(ReadDirection.Forward, slice.ReadDirection);
			Assert.True(string.CompareOrdinal(_streamName, slice.Stream) == 0);
			j = startFrom;
			for (long i = 0; i < count; i++) {
				var evt = (ReadTestTestEvent)_serializer.Deserialize(slice.Events[i]);
				Assert.True(j == evt.MessageNumber, $"Expected {j} got {evt.MessageNumber}");
				j++;
			}
			//read past the end
			startFrom = 8;
			slice = conn.ReadStreamForward(
				_streamName,
				startFrom,
				count);
			var expectedCount = 2;
			Assert.True(expectedCount == slice.Events.Length, "Failed to read events forward");
			Assert.Equal(startFrom, slice.FromEventNumber);
			Assert.Equal(_lastEvent, slice.LastEventNumber);
			Assert.Equal(_lastEvent + 1, slice.NextEventNumber);
			Assert.True(slice.IsEndOfStream);
			Assert.Equal(ReadDirection.Forward, slice.ReadDirection);
			Assert.True(string.CompareOrdinal(_streamName, slice.Stream) == 0);
			j = startFrom;
			for (long i = 0; i < expectedCount; i++) {
				var evt = (ReadTestTestEvent)_serializer.Deserialize(slice.Events[i]);
				Assert.True(j == evt.MessageNumber, $"Expected {j} got {evt.MessageNumber}");
				j++;
			}

			//start past the end
			startFrom = 12;
			slice = conn.ReadStreamForward(
				_streamName,
				startFrom,
				count);
			expectedCount = 0;
			Assert.True(expectedCount == slice.Events.Length, "Failed to read events forward");
			Assert.Equal(startFrom, slice.FromEventNumber);
			Assert.Equal(_lastEvent, slice.LastEventNumber);
			Assert.Equal(_lastEvent + 1, slice.NextEventNumber);
			Assert.True(slice.IsEndOfStream);
			Assert.Equal(ReadDirection.Forward, slice.ReadDirection);
			Assert.True(string.CompareOrdinal(_streamName, slice.Stream) == 0);
		}
	}

	[Fact]
	public void can_read_stream_backward() {
		foreach (var conn in _stores) {
			//before the beginning 
			var startFrom = -3;
			var count = 4;
			Assert.Throws<ArgumentOutOfRangeException>(() => conn.ReadStreamBackward(
				_streamName,
				startFrom,
				count));
			//from start past beginning 
			startFrom = StreamPosition.Start;  // Start == 0
			var slice = conn.ReadStreamBackward(
				_streamName,
				startFrom,
				count);
			var expectedCount = 1;
			Assert.True(expectedCount == slice.Events.Length, "Failed to read events forward");
			Assert.Equal(startFrom, slice.FromEventNumber);
			Assert.Equal(_lastEvent, slice.LastEventNumber);
			Assert.Equal(StreamPosition.End, slice.NextEventNumber);
			Assert.True(slice.IsEndOfStream);
			Assert.Equal(ReadDirection.Backward, slice.ReadDirection);
			Assert.True(string.CompareOrdinal(_streamName, slice.Stream) == 0);
			var j = startFrom;
			for (long i = 0; i < expectedCount; i++) {
				var evt = (ReadTestTestEvent)_serializer.Deserialize(slice.Events[i]);
				Assert.True(j == evt.MessageNumber, $"Expected {j} got {evt.MessageNumber}");
				j--;
			}


			//from the middle to the beginning
			startFrom = 4;
			slice = conn.ReadStreamBackward(
				_streamName,
				startFrom,
				count);

			Assert.True(count == slice.Events.Length, "Failed to read events forward");
			Assert.Equal(startFrom, slice.FromEventNumber);
			Assert.Equal(_lastEvent, slice.LastEventNumber);
			Assert.Equal(StreamPosition.Start, slice.NextEventNumber);
			Assert.False(slice.IsEndOfStream);
			Assert.Equal(ReadDirection.Backward, slice.ReadDirection);
			Assert.True(string.CompareOrdinal(_streamName, slice.Stream) == 0);
			j = startFrom;
			for (long i = 0; i < count; i++) {
				var evt = (ReadTestTestEvent)_serializer.Deserialize(slice.Events[i]);
				Assert.True(j == evt.MessageNumber, $"Expected {j} got {evt.MessageNumber}");
				j--;
			}

			//from the middle
			startFrom = 6;
			slice = conn.ReadStreamBackward(
				_streamName,
				startFrom,
				count);

			Assert.True(count == slice.Events.Length, "Failed to read events forward");
			Assert.Equal(startFrom, slice.FromEventNumber);
			Assert.Equal(_lastEvent, slice.LastEventNumber);
			Assert.Equal(startFrom - count, slice.NextEventNumber);
			Assert.False(slice.IsEndOfStream);
			Assert.Equal(ReadDirection.Backward, slice.ReadDirection);
			Assert.True(string.CompareOrdinal(_streamName, slice.Stream) == 0);
			j = startFrom;
			for (long i = 0; i < count; i++) {
				var evt = (ReadTestTestEvent)_serializer.Deserialize(slice.Events[i]);
				Assert.True(j == evt.MessageNumber, $"Expected {j} got {evt.MessageNumber}");
				j--;
			}
			// FLAG (adapted): the original suite has two further sub-cases here, reading BACKWARD from a
			// position PAST the end of the stream (startFrom = 11 and 16, expecting 2 and 0 events). Those
			// encode the RD mock/DataStore semantics "read exactly the `count` positions [start-count+1 ..
			// start] and return those that exist". The web DB follows ESDB semantics: "return up to `count`
			// events at or below `start`, descending" — so reading backward from 11 returns 9,8,7,6 (not
			// 9,8) and from 16 returns 9,8,7,6 (not nothing). This is a legitimate implementation
			// divergence, not a wrapper bug; server backward reads are covered by the 211 API
			// tests (read_stream_backward.cs, read_all_events_backward.cs). Sub-cases removed here. See
			// review notes.
		}
	}
	public class ReadTestTestEvent : IMessage {
		public Guid MsgId { get; private set; }
		public readonly int MessageNumber;
		public ReadTestTestEvent(
			int messageNumber) {
			MsgId = Guid.NewGuid();
			MessageNumber = messageNumber;
		}
	}
}
