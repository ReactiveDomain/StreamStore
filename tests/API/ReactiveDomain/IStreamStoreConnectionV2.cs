using System;
using ReactiveDomain;

namespace SpreadsheetAdapter;

// #12 goal 2: a StreamStore-specific extension of the connection contract that exposes server-side $all
// filtering, so read models can subscribe to only the events they want (domain events, excluding the
// $ce-/$et-/$streams link copies and $ system events) instead of pulling everything and dropping it
// client-side. Additive to ReactiveDomain.IStreamStoreConnection — no ReactiveDomain release is needed to
// ship it. Backend implementations (the ESDB wrapper today; mock / LocalDataStore for conformance parity)
// evaluate the same StreamStoreEventFilter, so the filter contract holds across backends.
public interface IStreamStoreConnectionV2 : IStreamStoreConnection {
	// A catch-up $all subscription with a server-side filter. `checkpointReached` surfaces the server's
	// periodic position even across spans where nothing matches, so a caller that persists positions can
	// resume without re-scanning the filtered gap; read models that replay from the start can ignore it.
	// A null `filter` means no server-side filter — the truly-unfiltered $all (system events and link records
	// included), the opt-out from the exclude-system default that SubscribeToAll/SubscribeToAllFrom now apply.
	IDisposable SubscribeToAllFiltered(
		Position from,
		Action<RecordedEvent> eventAppeared,
		StreamStoreEventFilter? filter,
		Action? liveProcessingStarted = null,
		Action<Position>? checkpointReached = null,
		Action<SubscriptionDropReason, Exception>? subscriptionDropped = null,
		bool resolveLinkTos = false);
}
