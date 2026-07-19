using System;
using System.Collections.Concurrent;
using System.Collections.Generic;
using System.Threading;
using ReactiveDomain;
using ReactiveDomain.Foundation;
using ReactiveDomain.Messaging;
using ReactiveDomain.Testing;
using ReactiveDomain.Testing.EventStore;
using Xunit;

namespace ReactiveDomain.StreamStore.Tests;

// ReactiveDomain's subscription conformance suite, copied from ReactiveDomain.Testing/EventStore and
// repointed at the wrapper over the web DB. Mock store stripped from _stores; see review notes.
[Collection(WebDbCollection.Name)]
public class StreamStoreSubscriptionTests {
	private readonly List<IStreamStoreConnection> _stores = new List<IStreamStoreConnection>();
	private readonly IStreamNameBuilder _streamNameBuilder;
	private readonly IEventSerializer _serializer = new JsonMessageSerializer();
	private readonly string _streamName;
	private readonly UserCredentials _admin;
	private const long True = 1;
	private const long False = 0;


	public StreamStoreSubscriptionTests(WebDbConnectionFixture fixture) {
		_admin = fixture.AdminCredentials;
		_streamNameBuilder = new PrefixedCamelCaseStreamNameBuilder("UnitTest");
		fixture.Connection.Connect();
		_stores.Add(fixture.Connection);

		_streamName = _streamNameBuilder.GenerateForAggregate(typeof(TestAggregate), Guid.NewGuid());
		var eventCount = 10;
		foreach (var store in _stores) {
			AppendEvents(eventCount, store, _streamName);
		}


	}
	private void AppendEvents(int numEventsToBeSent, IStreamStoreConnection conn, string streamName, int startNumber = 0) {
		for (int evtNumber = startNumber; evtNumber < numEventsToBeSent + startNumber; evtNumber++) {
			var evt = new SubscriptionTestEvent(evtNumber);
			conn.AppendToStream(streamName, ExpectedVersion.Any, null, _serializer.Serialize(evt));
		}
	}
	private void AppendEventsForAll(int numEventsToBeSent, IStreamStoreConnection conn, string streamName, int startNumber = 0) {
		for (int evtNumber = startNumber; evtNumber < numEventsToBeSent + startNumber; evtNumber++) {
			var evt = new AllSubscriptionTestEvent(evtNumber);
			conn.AppendToStream(streamName, ExpectedVersion.Any, null, _serializer.Serialize(evt));
		}
	}

	[Fact]
	public void can_subscribe_to_stream() {

		foreach (var conn in _stores) {

			var dropped = False;
			long evtCount = 0;
			long evtNumber = 0;
			var sub = conn.SubscribeToStream(
				_streamName,
				evt => {
					var subEvent = (SubscriptionTestEvent)_serializer.Deserialize(evt);
					Interlocked.Increment(ref evtCount);
					Interlocked.Exchange(ref evtNumber, subEvent.MessageNumber);
				},
				(reason, ex) => Interlocked.Exchange(ref dropped, True));

			Assert.Equal(0, evtCount);
			Assert.Equal(0, evtNumber);

			AppendEvents(1, conn, _streamName, 11);

			AssertEx.IsOrBecomesTrue(() => Interlocked.Read(ref evtCount) == 1);
			AssertEx.IsOrBecomesTrue(() => Interlocked.Read(ref evtNumber) == 11);
			AppendEvents(5, conn, _streamName, 12);

			AssertEx.IsOrBecomesTrue(() => Interlocked.Read(ref evtCount) == 6);
			AssertEx.IsOrBecomesTrue(() => Interlocked.Read(ref evtNumber) == 16);

			sub.Dispose();
			AssertEx.IsOrBecomesTrue(() => Interlocked.Read(ref dropped) == True, msg: "Failed to handle drop");
		}
	}

	[Fact]
	public void can_subscribe_to_stream_from() {

		var streamName = _streamNameBuilder.GenerateForAggregate(typeof(TestAggregate), Guid.NewGuid());

		foreach (var conn in _stores) {
			AppendEvents(5, conn, streamName);

			long evtCount = 0;
			var dropped = false;
			var liveProcessingStarted = false;

			var sub = conn.SubscribeToStreamFrom(
				streamName,
				2,//after the third event of 5
				CatchUpSubscriptionSettings.Default,
				// ReSharper disable once AccessToModifiedClosure
				evt => Interlocked.Increment(ref evtCount),
				_ => liveProcessingStarted = true,
				(reason, ex) => dropped = true);


			AssertEx.IsOrBecomesTrue(() => liveProcessingStarted, TimeSpan.FromSeconds(2), msg: "Failed handle live processing start");
			AssertEx.IsOrBecomesTrue(() => Interlocked.Read(ref evtCount) == 2, TimeSpan.FromSeconds(5), msg: $"Expected 2 Events got {Interlocked.Read(ref evtCount)}");
			AppendEvents(5, conn, streamName);
			AssertEx.IsOrBecomesTrue(() => Interlocked.Read(ref evtCount) == 7, TimeSpan.FromSeconds(5), msg: $"Expected 7 Events got {Interlocked.Read(ref evtCount)}");
			AppendEvents(5, conn, streamName);
			AssertEx.IsOrBecomesTrue(() => Interlocked.Read(ref evtCount) == 12, TimeSpan.FromSeconds(5), msg: $"Expected 12 Events got {Interlocked.Read(ref evtCount)}");
			sub.Dispose();
			AssertEx.IsOrBecomesTrue(() => dropped, msg: "Failed to handle drop");
		}
	}

	[Fact]
	public void can_subscribe_to_all() {

		var streams = new List<string>
		{
			_streamNameBuilder.GenerateForAggregate(typeof(TestAggregate), Guid.NewGuid()),
			_streamNameBuilder.GenerateForAggregate(typeof(TestWoftamAggregate), Guid.NewGuid())
		};

		foreach (var conn in _stores) {
			//TODO: The Mock event store all stream implementation is fundamentally broken see issue #42
			if (conn is MockStreamStoreConnection)
				continue;

			long evtCount = 0;
			var dropped = false;


			//first event in a stream is copied to the $streams projection in the in-Memory ES
			//the Mock ES does not support this projection
			foreach (var stream in streams) {
				var evt = new StreamCreatedTestEvent();
				conn.AppendToStream(stream, ExpectedVersion.Any, null, _serializer.Serialize(evt));
			}

			var events = new ConcurrentDictionary<string, int>();
			long projectedCount = 0;
			var sub = conn.SubscribeToAll(
				evt => {
					if (events.ContainsKey(evt.EventType))
						events[evt.EventType] += 1;
					else
						events.TryAdd(evt.EventType, 1);

					if (string.Compare(evt.EventType, nameof(AllSubscriptionTestEvent), StringComparison.OrdinalIgnoreCase) == 0) {
						// #9: the source fact arrives once as a plain RecordedEvent; each resolved $ce-/$et- link
						// copy arrives as a ProjectedEvent. Count them separately instead of lumping all as one.
						if (evt is ProjectedEvent)
							Interlocked.Increment(ref projectedCount);
						else
							Interlocked.Increment(ref evtCount);
					}
				},
				(reason, ex) => dropped = true,
				_admin);

			foreach (var stream in streams) {
				AppendEventsForAll(5, conn, stream);
			}
			foreach (var stream in streams) {
				conn.TryConfirmStream(stream, 5);
			}
			Assert.False(dropped);
			// 10 AllSubscriptionTestEvents (5 per stream) each delivered once as the source fact...
			AssertEx.IsOrBecomesTrue(() => Interlocked.Read(ref evtCount) == 10,
				2000,
				$"evtCount: Expected {10}, Actual {Interlocked.Read(ref evtCount)} ");
			// ...and once per index link ($ce- and $et-, 2 each) as ProjectedEvent copies = 20.
			AssertEx.IsOrBecomesTrue(() => Interlocked.Read(ref projectedCount) == 20,
				2000,
				$"projectedCount: Expected {20}, Actual {Interlocked.Read(ref projectedCount)} ");

			sub.Dispose();
			AssertEx.IsOrBecomesTrue(() => dropped, msg: "Failed to handle drop");
		}
	}
	[Fact]
	public void can_subscribe_to_event_type_stream() {

		var streamTypeName = _streamNameBuilder.GenerateForEventType(typeof(SubscriptionTestEvent).Name);
		var streams = new List<string>
		{
			_streamNameBuilder.GenerateForAggregate(typeof(TestAggregate), Guid.NewGuid()),
			_streamNameBuilder.GenerateForAggregate(typeof(TestAggregate), Guid.NewGuid())
		};

		foreach (var conn in _stores) {
			long evtCount = 0;
			var dropped = false;

			var sub = conn.SubscribeToStream(
				streamTypeName,
				// ReSharper disable once AccessToModifiedClosure
				evt => Interlocked.Increment(ref evtCount),
				(reason, ex) => dropped = true,
				_admin);

			foreach (var stream in streams) {
				AppendEvents(5, conn, stream);
			}
			foreach (var stream in streams) {
				conn.TryConfirmStream(stream, 5);
			}
			Assert.False(dropped);
			AssertEx.IsOrBecomesTrue(() => Interlocked.Read(ref evtCount) >= 10, TimeSpan.FromSeconds(2), $"Expected 10 got {Interlocked.Read(ref evtCount)}");
			sub.Dispose();
			AssertEx.IsOrBecomesTrue(() => dropped, msg: "Failed to handle drop");
		}
	}
	public class STestCategoryAggregate : EventDrivenStateMachine { }
	[Fact]
	public void can_subscribe_to_category_stream() {
		var streamTypeName = _streamNameBuilder.GenerateForCategory(typeof(STestCategoryAggregate));
		var streams = new[]
		{
			_streamNameBuilder.GenerateForAggregate(typeof(STestCategoryAggregate), Guid.NewGuid()),
			_streamNameBuilder.GenerateForAggregate(typeof(STestCategoryAggregate), Guid.NewGuid())
		};

		foreach (var conn in _stores) {
			long evtCount = 0;
			var dropped = false;
			foreach (var stream in streams) {
				AppendEvents(1, conn, stream);
			}


			Assert.True(conn.TryConfirmStream(streamTypeName, 2), "Stream not ready.");
			var sub = conn.SubscribeToStream(
				streamTypeName,
				// ReSharper disable once AccessToModifiedClosure
				evt => Interlocked.Increment(ref evtCount),
				(reason, ex) => dropped = true,
				_admin);
			AppendEvents(5, conn, streams[0]);
			AppendEvents(5, conn, streams[1]);
			Assert.True(conn.TryConfirmStream(streamTypeName, 12), "Stream not ready.");
			AssertEx.IsOrBecomesTrue(() => Interlocked.Read(ref evtCount) == 10, TimeSpan.FromSeconds(2),
				$"Expected 10 got {Interlocked.Read(ref evtCount)} on {conn.ConnectionName}");
			sub.Dispose();
			AssertEx.IsOrBecomesTrue(() => dropped, msg: "Failed to handle drop");
		}
	}

	// #17: AwaitEstablished is the decision the four Subscribe* overloads act on. A never-completing
	// establishment must report TimedOut (so the caller fails loud), a completed one Established, a faulted
	// one Faulted (that failure is surfaced separately via subscriptionDropped). Driving it with a TCS pins
	// the timeout branch deterministically in milliseconds — the real host establishes too fast to time out.
	[Fact]
	public void await_established_reports_timeout_fault_and_success() {
		var never = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
		Assert.Equal(SpreadsheetAdapter.ESDBConnectionWrapper.EstablishOutcome.TimedOut,
			SpreadsheetAdapter.ESDBConnectionWrapper.AwaitEstablished(never.Task, TimeSpan.FromMilliseconds(50)));

		var done = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
		done.SetResult();
		Assert.Equal(SpreadsheetAdapter.ESDBConnectionWrapper.EstablishOutcome.Established,
			SpreadsheetAdapter.ESDBConnectionWrapper.AwaitEstablished(done.Task, TimeSpan.FromSeconds(5)));

		var faulted = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
		faulted.SetException(new InvalidOperationException("establishment blew up"));
		Assert.Equal(SpreadsheetAdapter.ESDBConnectionWrapper.EstablishOutcome.Faulted,
			SpreadsheetAdapter.ESDBConnectionWrapper.AwaitEstablished(faulted.Task, TimeSpan.FromSeconds(5)));
	}

	// #16: when the eventAppeared handler throws, the pump must fire subscriptionDropped exactly once
	// (SubscribingError) and then STOP — no further deliveries. Before the fix, the catch-up (*From) overloads
	// ended the catch with `break`, which bound to the switch and left the await foreach pumping after the drop.
	private void assert_pump_stops_after_handler_throws(IStreamStoreConnection conn, string streamName,
		Func<Action<RecordedEvent>, Action<SubscriptionDropReason, Exception>, IDisposable> subscribe) {
		// #16 is about the ESDBConnectionWrapper pump (KurrentDB/SQLite/Postgres hosts). The in-memory
		// DataStore uses synchronous bus delivery and does not isolate a throwing handler into a
		// SubscribingError drop — a separate concern tracked as a finding, not this bug. Skip it here.
		if (conn is DataStore) return;
		long delivered = 0;
		long drops = 0;
		SubscriptionDropReason? dropReason = null;
		var sub = subscribe(
			_ => {
				Interlocked.Increment(ref delivered);
				throw new Exception("handler boom");
			},
			(reason, ex) => {
				dropReason = reason;
				Interlocked.Increment(ref drops);
			});
		using (sub) {
			// The first delivery makes the handler throw, which must produce exactly one drop.
			AppendEvents(1, conn, streamName, 200);
			AssertEx.IsOrBecomesTrue(() => Interlocked.Read(ref drops) == 1, TimeSpan.FromSeconds(5),
				msg: $"Expected exactly one drop, got {Interlocked.Read(ref drops)} on {conn.ConnectionName}");
			Assert.Equal(SubscriptionDropReason.SubscribingError, dropReason);

			// The pump is now dead: further appends must not be delivered, and must not produce more drops.
			var deliveredAtDrop = Interlocked.Read(ref delivered);
			AppendEvents(5, conn, streamName, 201);
			Thread.Sleep(500); // give a still-running pump a chance to (wrongly) deliver, then assert it didn't
			Assert.Equal(deliveredAtDrop, Interlocked.Read(ref delivered));
			Assert.Equal(1, Interlocked.Read(ref drops));
		}
	}

	[Fact]
	public void subscribe_to_stream_stops_pumping_after_handler_throws() {
		foreach (var conn in _stores) {
			var streamName = _streamNameBuilder.GenerateForAggregate(typeof(TestAggregate), Guid.NewGuid());
			assert_pump_stops_after_handler_throws(conn, streamName,
				(ea, dropped) => conn.SubscribeToStream(streamName, ea, dropped));
		}
	}

	[Fact]
	public void subscribe_to_stream_from_stops_pumping_after_handler_throws() {
		foreach (var conn in _stores) {
			var streamName = _streamNameBuilder.GenerateForAggregate(typeof(TestAggregate), Guid.NewGuid());
			assert_pump_stops_after_handler_throws(conn, streamName,
				(ea, dropped) => conn.SubscribeToStreamFrom(streamName, null, CatchUpSubscriptionSettings.Default, ea, null, dropped));
		}
	}

	[Fact]
	public void subscribe_to_all_stops_pumping_after_handler_throws() {
		foreach (var conn in _stores) {
			var streamName = _streamNameBuilder.GenerateForAggregate(typeof(TestAggregate), Guid.NewGuid());
			assert_pump_stops_after_handler_throws(conn, streamName,
				(ea, dropped) => conn.SubscribeToAll(ea, dropped));
		}
	}

	[Fact]
	public void subscribe_to_all_from_stops_pumping_after_handler_throws() {
		foreach (var conn in _stores) {
			var streamName = _streamNameBuilder.GenerateForAggregate(typeof(TestAggregate), Guid.NewGuid());
			assert_pump_stops_after_handler_throws(conn, streamName,
				(ea, dropped) => conn.SubscribeToAllFrom(Position.Start, ea, CatchUpSubscriptionSettings.Default, null, dropped));
		}
	}


	public class StreamCreatedTestEvent : IMessage {
		public Guid MsgId { get; private set; }
		public StreamCreatedTestEvent() {
			MsgId = Guid.NewGuid();
		}
	}
	public class SubscriptionTestEvent : IMessage {
		public Guid MsgId { get; private set; }
		public readonly int MessageNumber;
		public SubscriptionTestEvent(
			int messageNumber) {
			MsgId = Guid.NewGuid();
			MessageNumber = messageNumber;
		}
	}
	public class AllSubscriptionTestEvent : IMessage {
		public Guid MsgId { get; private set; }
		public readonly int MessageNumber;
		public AllSubscriptionTestEvent(
			int messageNumber) {
			MsgId = Guid.NewGuid();
			MessageNumber = messageNumber;
		}
	}
}
