// VERBATIM COPY of ReactiveDomain/src/ModelServer/SpreadsheetAdapter/ESDBConnectionWrapper.cs
// (frontend repo) so the ReactiveDomain IStreamStoreConnection conformance suite can run against the
// database web DB. This is the artifact under test for the "switch LocalDataStore to the web DB" work.
// Any fix made here MUST be ported back to the frontend copy (the repos intentionally do not
// cross-reference). Keep this file byte-identical to the frontend except for this header.
//
// INTENTIONAL DIVERGENCE (port back): the optional `partition` constructor parameter installs a
// PartitionInterceptor so every call on the connection carries the `streamstore-partition` header, binding
// the connection to a dedicated Postgres schema. A partition-bound frontend connection wires it the same way:
// pass the ReactiveDomain prefix as `partition`.

using System.Diagnostics;
using System.Reactive;
using Grpc.Core.Interceptors;
using KurrentDB.Client;
using Microsoft.Extensions.Logging;
using ReactiveDomain.StreamStore.Grpc;
using ReactiveDomain;
using ReactiveDomain.Util;
using CatchUpSubscriptionSettings = ReactiveDomain.CatchUpSubscriptionSettings;
using EventData = KurrentDB.Client.EventData;
using EventDataRD = ReactiveDomain.EventData;
using IStreamStoreConnection = ReactiveDomain.IStreamStoreConnection;
using Position = KurrentDB.Client.Position;
using PositionRD = ReactiveDomain.Position;
using RecordedEventRD = ReactiveDomain.RecordedEvent;
using StreamEventsSlice = ReactiveDomain.StreamEventsSlice;
using StreamPosition = KurrentDB.Client.StreamPosition;
using SubscriptionDropReasonRD = ReactiveDomain.SubscriptionDropReason;
using UserCredentials = KurrentDB.Client.UserCredentials;
using UserCredentialsRD = ReactiveDomain.UserCredentials;
using WriteResult = ReactiveDomain.WriteResult;
using WrongExpectedVersionException = KurrentDB.Client.WrongExpectedVersionException;
using WrongExpectedVersionExceptionRD = ReactiveDomain.WrongExpectedVersionException;

namespace SpreadsheetAdapter;

internal class ESDBConnectionWrapper(
	string connectionName,
	Uri connectionString,
	string? bearerToken,
	ILogger logger,
	string? partition = null,
	string? username = null,
	string? password = null)
	: IStreamStoreConnectionV2 {
	private readonly KurrentDBClient _client =
		CreateClient(connectionString, bearerToken, username, password, partition);

	private static KurrentDBClient CreateClient(Uri connectionString, string? bearerToken, string? username,
		string? password, string? partition) {
		var settings = KurrentDBClientSettings.Create(connectionString.ToString());
		// Large single-transaction appends/reads (e.g. CanHandleLargeNumberOfEventsInOneTransaction at 50k
		// events) legitimately take many seconds on the shared host; give operations generous bounded headroom
		// so they don't trip the default operation deadline under load.
		settings.DefaultDeadline = TimeSpan.FromMinutes(2);

		// Connection-wide interceptors. Auth MUST ride an interceptor, not per-call KurrentDB UserCredentials:
		// the .NET gRPC client drops per-call credentials on insecure (h2c) channels, and every StreamStore
		// host deployment is h2c, so a per-call token would silently never reach the wire (#18). Bearer (the
		// StreamStore host) and basic username/password (real KurrentDB nodes, #13) are mutually exclusive; a
		// partition-bound connection also stamps the streamstore-partition header, routing to a Postgres schema.
		var interceptors = new List<Interceptor>();
		if (bearerToken is not null) {
			interceptors.Add(new BearerTokenInterceptor(bearerToken));
		} else if (username is not null && password is not null) {
			interceptors.Add(new BasicAuthInterceptor(username, password));
		}
		if (partition is not null) {
			interceptors.Add(new PartitionInterceptor(partition));
		}
		if (interceptors.Count > 0) {
			settings.Interceptors = interceptors;
		}

		return new KurrentDBClient(settings);
	}

	public string ConnectionName { get; } = connectionName;

	private readonly HashSet<IDisposable> _subscriptions = new();
	private readonly object _subscriptionsLock = new();
	private int _disposed;

	// Register a live subscription so Close()/Dispose() can tear it down in bulk (#21), and hand back an
	// idempotent, exception-safe disposable. The caller disposing it and a connection-wide Close()/Dispose()
	// both route through the same idempotent teardown.
	private IDisposable TrackSubscription(CancellationTokenSource cts) {
		var subscription = new SubscriptionDisposable(this, cts);
		lock (_subscriptionsLock) {
			_subscriptions.Add(subscription);
		}
		return subscription;
	}

	private void Unregister(IDisposable subscription) {
		lock (_subscriptionsLock) {
			_subscriptions.Remove(subscription);
		}
	}

	public void Dispose() {
		if (Interlocked.Exchange(ref _disposed, 1) != 0) {
			return;
		}
		Close();
		_client.Dispose();
	}

	public void Connect() { }

	// Proactively cancel every outstanding subscription. Snapshot under the lock, then dispose outside it —
	// each SubscriptionDisposable.Dispose() calls back into Unregister, which takes the same lock.
	public void Close() {
		IDisposable[] outstanding;
		lock (_subscriptionsLock) {
			outstanding = [.. _subscriptions];
		}
		foreach (var subscription in outstanding) {
			subscription.Dispose();
		}
	}

	public WriteResult AppendToStream(string stream, long expectedVersion, UserCredentialsRD? credentials = null,
		params EventDataRD[] events) {
		ArgumentOutOfRangeException.ThrowIfLessThan(expectedVersion, -3);
		IWriteResult result;
		try {
			result = _client.AppendToStreamAsync(stream, ToStreamState(expectedVersion), events.Select(ToEventData)).GetAwaiter().GetResult();
		} catch (WrongExpectedVersionException ex) {
			// The client throws on a version conflict by default (ThrowOnAppendFailure); translate to
			// ReactiveDomain's exception so callers (e.g. StreamStoreRepository) see the contract type.
			throw new WrongExpectedVersionExceptionRD(stream, (int)ex.ActualStreamState.ToInt64(),
				(int)expectedVersion, ex);
		}

		return result switch {
			SuccessResult success => new WriteResult(success.NextExpectedVersion),
			WrongExpectedVersionResult wev => throw new WrongExpectedVersionExceptionRD(stream,
				(int)wev.ActualStreamState.ToInt64(), (int)expectedVersion),
			_ => throw new InvalidOperationException($"Unexpected result type: {result.GetType().Name}")
		};
	}

	public StreamEventsSlice ReadStreamForward(string stream, long start, long count,
		UserCredentialsRD? credentials = null) {
		ArgumentOutOfRangeException.ThrowIfGreaterThan(count, int.MaxValue);
		ArgumentOutOfRangeException.ThrowIfNegative(start);

		var events = new List<RecordedEventRD>();
		var lastEventNumber = -1L;
		var notFound = false;
		foreach (var message in _client.ReadStreamAsync(Direction.Forwards, stream, new StreamPosition((ulong)start),
						 count, resolveLinkTos: true).Messages
					 .ToBlockingEnumerable()) {
			switch (message) {
				case StreamMessage.NotFound:
					notFound = true;
					break;
				case StreamMessage.LastStreamPosition(var position):
					lastEventNumber = position.ToInt64();
					break;
				case StreamMessage.Event(var resolvedEvent):
					events.Add(ToRecordedEventRD(resolvedEvent));
					break;
			}
		}

		if (notFound) {
			return new StreamNotFoundSlice(stream);
		}

		// Reading at/after the end of an existing stream yields no events and no LastStreamPosition, which
		// is indistinguishable on the wire from a missing stream. Probe the tail to disambiguate.
		if (events.Count == 0 && lastEventNumber < 0) {
			var last = TryGetLastEventNumber(stream);
			if (last is null) {
				return new StreamNotFoundSlice(stream);
			}

			lastEventNumber = last.Value;
		} else if (lastEventNumber < 0) {
			lastEventNumber = events[^1].EventNumber;
		}

		var nextEventNumber = events.Count > 0
			? events[^1].EventNumber + 1
			: Math.Min(start, lastEventNumber + 1);
		var isEndOfStream = (events.Count > 0 ? events[^1].EventNumber : start - 1) >= lastEventNumber;

		return new StreamEventsSlice(stream, start, ReadDirection.Forward, events.ToArray(), nextEventNumber,
			lastEventNumber, isEndOfStream);
	}

	public StreamEventsSlice ReadStreamBackward(string stream, long start, long count,
		UserCredentialsRD? credentials = null) {
		ArgumentOutOfRangeException.ThrowIfGreaterThan(count, int.MaxValue);
		// start == -1 is StreamPosition.End ("from the end"), the normal backward entry point used by
		// StreamReader; anything below -1 is invalid.
		ArgumentOutOfRangeException.ThrowIfLessThan(start, -1);
		var from = start < 0 ? StreamPosition.End : new StreamPosition((ulong)start);

		var events = new List<RecordedEventRD>();
		var lastEventNumber = -1L;
		var notFound = false;
		foreach (var message in _client.ReadStreamAsync(Direction.Backwards, stream, from,
						 count, resolveLinkTos: true).Messages
					 .ToBlockingEnumerable()) {
			switch (message) {
				case StreamMessage.NotFound:
					notFound = true;
					break;
				case StreamMessage.LastStreamPosition(var position):
					lastEventNumber = position.ToInt64();
					break;
				case StreamMessage.Event(var resolvedEvent):
					events.Add(ToRecordedEventRD(resolvedEvent));
					break;
			}
		}

		if (notFound) {
			return new StreamNotFoundSlice(stream);
		}

		if (events.Count == 0 && lastEventNumber < 0) {
			var last = TryGetLastEventNumber(stream);
			if (last is null) {
				return new StreamNotFoundSlice(stream);
			}

			lastEventNumber = last.Value;
		} else if (lastEventNumber < 0) {
			lastEventNumber = events.Count > 0 ? events[0].EventNumber : -1;
		}

		// Backward: NextEventNumber is the next lower revision to read; End (-1) once revision 0 is read.
		var nextEventNumber = events.Count > 0 ? events[^1].EventNumber - 1 : start - count;
		var isEndOfStream = events.Count > 0 && events[^1].EventNumber == 0;

		return new StreamEventsSlice(stream, start, ReadDirection.Backward, events.ToArray(), nextEventNumber,
			lastEventNumber, isEndOfStream);
	}

	// Last event number of a stream, or null when the stream does not exist. Used to give an empty
	// (end-of-stream) read correct slice metadata and to distinguish it from a missing stream.
	private long? TryGetLastEventNumber(string stream) {
		foreach (var message in _client.ReadStreamAsync(Direction.Backwards, stream, StreamPosition.End, 1,
						 resolveLinkTos: false).Messages.ToBlockingEnumerable()) {
			switch (message) {
				case StreamMessage.NotFound:
					return null;
				case StreamMessage.Event(var resolvedEvent):
					return resolvedEvent.Event.EventNumber.ToInt64();
			}
		}

		return null;
	}

	public IDisposable SubscribeToStream(string stream, Action<RecordedEventRD> eventAppeared,
		Action<SubscriptionDropReasonRD, Exception>? subscriptionDropped = null,
		UserCredentialsRD? credentials = null) {
		var cts = new CancellationTokenSource();
		var established = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
		_ = Task.Run(async () => {
			try {
				// resolveLinkTos:true so subscriptions to $ce-/$et- projection streams deliver the resolved
				// source events (what read models consume), not raw link records.
				await foreach (var message in _client.SubscribeToStream(stream, FromStream.End, resolveLinkTos: true, cancellationToken: cts.Token)
								   .Messages.WithCancellation(cts.Token)) {
					established.TrySetResult();
					if (message is not StreamMessage.Event(var resolvedEvent)) {
						continue;
					}

					try {
						eventAppeared(ToRecordedEventRD(resolvedEvent));
					} catch (Exception ex) {
						logger.LogTrace(ex, "An error occurred in the eventAppeared callback");
						subscriptionDropped?.Invoke(SubscriptionDropReasonRD.SubscribingError, ex);
						break;
					}
				}
			} catch (OperationCanceledException ex) {
				established.TrySetResult();
				subscriptionDropped?.Invoke(SubscriptionDropReasonRD.UserInitiated, ex);
			} catch (Exception ex) {
				established.TrySetException(ex);
				logger.LogTrace(ex, "An error occurred in subscription callback");
				subscriptionDropped?.Invoke(SubscriptionDropReasonRD.ServerError, ex);
			}
		}, cts.Token);
		if (AwaitEstablished(established.Task, EstablishTimeout) == EstablishOutcome.TimedOut) {
			// Establishment never completed: stop the pump and fail loud rather than hand back a subscription
			// that looks healthy but will silently miss every event appended before it establishes.
			cts.Cancel();
			throw new TimeoutException(
				$"Subscription was not established within {EstablishTimeout.TotalSeconds:0} seconds.");
		}

		return TrackSubscription(cts);
	}

	public IDisposable SubscribeToStreamFrom(string stream, long? lastCheckpoint, CatchUpSubscriptionSettings settings,
		Action<RecordedEventRD> eventAppeared, Action<Unit>? liveProcessingStarted = null,
		Action<SubscriptionDropReasonRD, Exception>? subscriptionDropped = null,
		UserCredentialsRD? credentials = null) {
		var cts = new CancellationTokenSource();
		var established = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
		_ = Task.Run(async () => {
			try {
				await foreach (var message in _client.SubscribeToStream(stream,
									   lastCheckpoint.HasValue
										   ? FromStream.After(new StreamPosition((ulong)lastCheckpoint))
										   : FromStream.Start,
									   resolveLinkTos: true, // resolve $ce-/$et- links to source events for read models
									   cancellationToken: cts.Token)
								   .Messages.WithCancellation(cts.Token)) {
					established.TrySetResult();
					switch (message) {
						case StreamMessage.CaughtUp:
							liveProcessingStarted?.Invoke(Unit.Default);
							continue;
						case StreamMessage.Event(var resolvedEvent):
							try {
								eventAppeared(ToRecordedEventRD(resolvedEvent));
								continue;
							} catch (Exception ex) {
								logger.LogTrace(ex, "An error occurred in the eventAppeared callback");
								subscriptionDropped?.Invoke(SubscriptionDropReasonRD.SubscribingError, ex);
								// return, not break: break binds to the switch, so the await foreach would keep
								// pumping after the drop — repeated drop callbacks and, if the caller resubscribes,
								// double delivery into a consumer that believes this subscription is dead.
								return;
							}
					}
				}
			} catch (OperationCanceledException ex) {
				established.TrySetResult();
				subscriptionDropped?.Invoke(SubscriptionDropReasonRD.UserInitiated, ex);
			} catch (Exception ex) {
				established.TrySetException(ex);
				logger.LogTrace(ex, "An error occurred in subscription callback");
				subscriptionDropped?.Invoke(SubscriptionDropReasonRD.ServerError, ex);
			}
		}, cts.Token);
		if (AwaitEstablished(established.Task, EstablishTimeout) == EstablishOutcome.TimedOut) {
			// Establishment never completed: stop the pump and fail loud rather than hand back a subscription
			// that looks healthy but will silently miss every event appended before it establishes.
			cts.Cancel();
			throw new TimeoutException(
				$"Subscription was not established within {EstablishTimeout.TotalSeconds:0} seconds.");
		}

		return TrackSubscription(cts);
	}

	public IDisposable SubscribeToAll(Action<RecordedEventRD> eventAppeared,
		Action<SubscriptionDropReasonRD, Exception>? subscriptionDropped = null, UserCredentialsRD? credentials = null,
		bool resolveLinkTos = true) {
		var cts = new CancellationTokenSource();
		var established = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
		_ = Task.Run(async () => {
			try {
				await foreach (var message in _client
								   .SubscribeToAll(FromAll.End, resolveLinkTos: false, ExcludeSystemEventsOptions(),
									   cancellationToken: cts.Token)
								   .Messages.WithCancellation(cts.Token)) {
					established.TrySetResult();
					if (message is not StreamMessage.Event(var resolvedEvent))
						continue;
					try {
						eventAppeared(ToRecordedEventRD(resolvedEvent));
					} catch (Exception ex) {
						logger.LogTrace(ex, "An error occurred in the eventAppeared callback");
						subscriptionDropped?.Invoke(SubscriptionDropReasonRD.SubscribingError, ex);
						break;
					}
				}
			} catch (OperationCanceledException ex) {
				established.TrySetResult();
				subscriptionDropped?.Invoke(SubscriptionDropReasonRD.UserInitiated, ex);
			} catch (Exception ex) {
				established.TrySetException(ex);
				logger.LogTrace(ex, "An error occurred in subscription callback");
				subscriptionDropped?.Invoke(SubscriptionDropReasonRD.ServerError, ex);
			}
		}, cts.Token);
		if (AwaitEstablished(established.Task, EstablishTimeout) == EstablishOutcome.TimedOut) {
			// Establishment never completed: stop the pump and fail loud rather than hand back a subscription
			// that looks healthy but will silently miss every event appended before it establishes.
			cts.Cancel();
			throw new TimeoutException(
				$"Subscription was not established within {EstablishTimeout.TotalSeconds:0} seconds.");
		}

		return TrackSubscription(cts);
	}

	public IDisposable SubscribeToAllFrom(PositionRD from, Action<RecordedEventRD> eventAppeared,
		CatchUpSubscriptionSettings? settings = null,
		Action? liveProcessingStarted = null, Action<SubscriptionDropReasonRD, Exception>? subscriptionDropped = null,
		UserCredentialsRD? credentials = null,
		bool resolveLinkTos = true) {
		var cts = new CancellationTokenSource();
		var established = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
		_ = Task.Run(async () => {
			try {
				await foreach (var message in _client
								   .SubscribeToAll(FromAll.After(ToPosition(from)), resolveLinkTos: false,
									   ExcludeSystemEventsOptions(), cancellationToken: cts.Token)
								   .Messages.WithCancellation(cts.Token)) {
					established.TrySetResult();
					switch (message) {
						case StreamMessage.CaughtUp:
							liveProcessingStarted?.Invoke();
							continue;
						case StreamMessage.Event(var resolvedEvent):
							try {
								eventAppeared(ToRecordedEventRD(resolvedEvent));
								continue;
							} catch (Exception ex) {
								logger.LogTrace(ex, "An error occurred in the eventAppeared callback");
								subscriptionDropped?.Invoke(SubscriptionDropReasonRD.SubscribingError, ex);
								// return, not break: break binds to the switch, so the await foreach would keep
								// pumping after the drop — repeated drop callbacks and, if the caller resubscribes,
								// double delivery into a consumer that believes this subscription is dead.
								return;
							}
					}
				}
			} catch (OperationCanceledException ex) {
				established.TrySetResult();
				subscriptionDropped?.Invoke(SubscriptionDropReasonRD.UserInitiated, ex);
			} catch (Exception ex) {
				established.TrySetException(ex);
				logger.LogTrace(ex, "An error occurred in subscription callback");
				subscriptionDropped?.Invoke(SubscriptionDropReasonRD.ServerError, ex);
			}
		}, cts.Token);
		if (AwaitEstablished(established.Task, EstablishTimeout) == EstablishOutcome.TimedOut) {
			// Establishment never completed: stop the pump and fail loud rather than hand back a subscription
			// that looks healthy but will silently miss every event appended before it establishes.
			cts.Cancel();
			throw new TimeoutException(
				$"Subscription was not established within {EstablishTimeout.TotalSeconds:0} seconds.");
		}

		return TrackSubscription(cts);
	}

	// #12: catch-up $all subscription with a server-side filter. Maps the backend-neutral StreamStoreEventFilter
	// to a KurrentDB IEventFilter so only matching events cross the wire, and surfaces server checkpoints so a
	// position-tracking caller can resume without re-scanning a filtered gap. Otherwise identical to
	// SubscribeToAllFrom (same establishment / drop / stop-on-throw contract).
	public IDisposable SubscribeToAllFiltered(PositionRD from, Action<RecordedEventRD> eventAppeared,
		StreamStoreEventFilter? filter, Action? liveProcessingStarted = null,
		Action<PositionRD>? checkpointReached = null,
		Action<SubscriptionDropReasonRD, Exception>? subscriptionDropped = null, bool resolveLinkTos = false) {
		var cts = new CancellationTokenSource();
		var established = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
		// A null filter is the unfiltered opt-out: no SubscriptionFilterOptions => the raw $all.
		var filterOptions = filter is null ? null : new SubscriptionFilterOptions(ToClientFilter(filter));
		_ = Task.Run(async () => {
			try {
				await foreach (var message in _client
								   .SubscribeToAll(FromAll.After(ToPosition(from)), resolveLinkTos,
									   filterOptions, cancellationToken: cts.Token)
								   .Messages.WithCancellation(cts.Token)) {
					established.TrySetResult();
					switch (message) {
						case StreamMessage.CaughtUp:
							liveProcessingStarted?.Invoke();
							continue;
						case StreamMessage.AllStreamCheckpointReached(var position):
							checkpointReached?.Invoke(FromPosition(position));
							continue;
						case StreamMessage.Event(var resolvedEvent):
							try {
								eventAppeared(ToRecordedEventRD(resolvedEvent));
								continue;
							} catch (Exception ex) {
								logger.LogTrace(ex, "An error occurred in the eventAppeared callback");
								subscriptionDropped?.Invoke(SubscriptionDropReasonRD.SubscribingError, ex);
								return;
							}
					}
				}
			} catch (OperationCanceledException ex) {
				established.TrySetResult();
				subscriptionDropped?.Invoke(SubscriptionDropReasonRD.UserInitiated, ex);
			} catch (Exception ex) {
				established.TrySetException(ex);
				logger.LogTrace(ex, "An error occurred in subscription callback");
				subscriptionDropped?.Invoke(SubscriptionDropReasonRD.ServerError, ex);
			}
		}, cts.Token);
		if (AwaitEstablished(established.Task, EstablishTimeout) == EstablishOutcome.TimedOut) {
			cts.Cancel();
			throw new TimeoutException(
				$"Subscription was not established within {EstablishTimeout.TotalSeconds:0} seconds.");
		}

		return TrackSubscription(cts);
	}

	// The default $all view is domain events only: system events and link records ($ce-/$et-/$streams) are
	// excluded on the host, so a read model doesn't pull the copies it would drop client-side (#12 goal 1).
	// resolveLinkTos is moot for this view — a domain-only $all has no link records to resolve — so
	// SubscribeToAll/SubscribeToAllFrom force resolveLinkTos:false. Opt into the raw, unfiltered $all (system
	// events and link copies included) via SubscribeToAllFiltered(filter: null).
	private static SubscriptionFilterOptions ExcludeSystemEventsOptions() =>
		new(KurrentDB.Client.EventTypeFilter.ExcludeSystemEvents());

	private static IEventFilter ToClientFilter(StreamStoreEventFilter filter) => filter.Kind switch {
		StreamStoreEventFilter.FilterKind.ExcludeSystemEvents => KurrentDB.Client.EventTypeFilter.ExcludeSystemEvents(),
		StreamStoreEventFilter.FilterKind.EventTypePrefix => KurrentDB.Client.EventTypeFilter.Prefix(filter.Prefixes.ToArray()),
		StreamStoreEventFilter.FilterKind.EventTypeRegex => KurrentDB.Client.EventTypeFilter.RegularExpression(filter.Regex!),
		StreamStoreEventFilter.FilterKind.StreamPrefix => StreamFilter.Prefix(filter.Prefixes.ToArray()),
		StreamStoreEventFilter.FilterKind.StreamRegex => StreamFilter.RegularExpression(filter.Regex!),
		_ => throw new ArgumentOutOfRangeException(nameof(filter))
	};

	private static PositionRD FromPosition(Position position) =>
		new((long)position.CommitPosition, (long)position.PreparePosition);

	private static readonly TimeSpan EstablishTimeout = TimeSpan.FromSeconds(30);

	internal enum EstablishOutcome { Established, Faulted, TimedOut }

	// Subscriptions are pumped on a background task; a Subscribe* caller blocks until the subscription is
	// actually established server-side (first message received) so events appended immediately after it
	// returns are not missed. The mock/DataStore establishes synchronously and callers rely on that.
	// TimedOut means establishment did not complete in time — the caller MUST fail loud (cancel the pump and
	// throw) rather than return an un-established subscription that would silently miss events. Faulted means
	// establishment threw; that failure is surfaced separately via subscriptionDropped by the pump's catch.
	internal static EstablishOutcome AwaitEstablished(Task establishedTask, TimeSpan timeout) {
		try {
			return establishedTask.Wait(timeout) ? EstablishOutcome.Established : EstablishOutcome.TimedOut;
		} catch (AggregateException) {
			return EstablishOutcome.Faulted;
		}
	}

	public void DeleteStream(string stream, long expectedVersion, UserCredentialsRD? credentials = null) {
		try {
			_client.DeleteAsync(stream, ToStreamState(expectedVersion))
				.GetAwaiter().GetResult();
		} catch (WrongExpectedVersionException ex) {
			throw new WrongExpectedVersionExceptionRD(stream, (int)ex.ActualStreamState.ToInt64(), (int)expectedVersion,
				ex);
		}
	}

	public void HardDeleteStream(string stream, long expectedVersion, UserCredentialsRD? credentials = null) {
		try {
			_client.TombstoneAsync(stream, ToStreamState(expectedVersion))
				.GetAwaiter().GetResult();
		} catch (WrongExpectedVersionException ex) {
			throw new WrongExpectedVersionExceptionRD(stream, (int)ex.ActualStreamState.ToInt64(), (int)expectedVersion,
				ex);
		}
	}

	private static EventData ToEventData(EventDataRD eventData) =>
		new(Uuid.FromGuid(eventData.EventId), eventData.EventType,
			eventData.Data,
			eventData.Metadata,
			eventData.IsJson ? "application/json" : "application/octet-stream");

	private static RecordedEventRD ToRecordedEventRD(ResolvedEvent resolvedEvent) {
		// CreatedEpoch is contractually milliseconds since the Unix epoch (matching EventStore.ClientAPI and
		// ReactiveDomain.RecordedEvent). Created.Ticks would be 100 ns since year 0001 — wrong unit and origin.
		var createdEpoch = ((DateTimeOffset)resolvedEvent.Event.Created).ToUnixTimeMilliseconds();

		// A delivery via a resolved link ($ce-/$et-/$streams) is a projection-stream copy of a source event,
		// not a distinct fact: $all with resolveLinkTos yields each event once as itself (Link is null) plus
		// once per index link. Tag the copies as ProjectedEvent (mirroring MockStreamStoreConnection) so
		// consumers can drop them; a plain RecordedEvent (Link is null) is the source fact.
		if (resolvedEvent.Link is not null) {
			return new ProjectedEvent(
				resolvedEvent.Link.EventStreamId,             // the projection stream the copy came from
				resolvedEvent.Event.EventNumber.ToInt64(),    // OriginalEventNumber: source stream position
				resolvedEvent.Event.EventStreamId,
				resolvedEvent.Event.EventId.ToGuid(),
				resolvedEvent.OriginalEventNumber.ToInt64(),  // EventNumber: position within the projected stream
				resolvedEvent.Event.EventType,
				resolvedEvent.Event.Data.ToArray(),
				resolvedEvent.Event.Metadata.ToArray(),
				resolvedEvent.Event.ContentType == "application/json",
				resolvedEvent.Event.Created,
				createdEpoch);
		}

		// OriginalEventNumber is the position in the stream actually read (the event's own number when there
		// is no link), which is what StreamReader/subscription position tracking expects.
		return new RecordedEventRD(resolvedEvent.Event.EventStreamId, resolvedEvent.Event.EventId.ToGuid(),
			resolvedEvent.OriginalEventNumber.ToInt64(),
			resolvedEvent.Event.EventType,
			resolvedEvent.Event.Data.ToArray(),
			resolvedEvent.Event.Metadata.ToArray(),
			resolvedEvent.Event.ContentType == "application/json",
			resolvedEvent.Event.Created,
			createdEpoch);
	}

	private static Position ToPosition(PositionRD position) =>
		new((ulong)position.CommitPosition, (ulong)position.PreparePosition);

	private static StreamState ToStreamState(long expectedVersion) {
		ArgumentOutOfRangeException.ThrowIfLessThan(expectedVersion, -3);

		// ReactiveDomain.ExpectedVersion: Any = -2, NoStream = EmptyStream = -1, StreamExists = -4.
		// StreamExists (-4) is rejected by the guard above (ArgumentOutOfRangeException), matching the
		// IStreamStoreConnection contract exercised by can_delete_missing_streams.
		return expectedVersion switch {
			-2 => StreamState.Any,
			-1 => StreamState.NoStream,
			>= 0L => StreamState.StreamRevision((ulong)expectedVersion),
			_ => throw new UnreachableException()
		};
	}

	// One subscription's teardown: idempotent and exception-safe (#21). Cancels the pump's CancellationToken
	// and unregisters from the connection. A second Dispose() — e.g. the caller disposing after a connection
	// Close()/Dispose() already tore it down — is a no-op, and a CTS already disposed on another path never
	// surfaces ObjectDisposedException from Cancel()/Dispose().
	private sealed class SubscriptionDisposable(ESDBConnectionWrapper connection, CancellationTokenSource cts)
		: IDisposable {
		private int _disposed;

		public void Dispose() {
			if (Interlocked.Exchange(ref _disposed, 1) != 0) {
				return;
			}
			try {
				cts.Cancel();
			} catch (ObjectDisposedException) {
				// CTS already disposed on another teardown path — cancellation is moot.
			}
			try {
				cts.Dispose();
			} catch (ObjectDisposedException) {
				// Already disposed; dispose is idempotent.
			}
			connection.Unregister(this);
		}
	}

}
