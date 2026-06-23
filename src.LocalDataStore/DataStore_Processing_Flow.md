# DataStore Processing Flow Analysis

## Overview
The DataStore implements an event sourcing pattern with automatic projections and stream management. The `$streams` stream is a special system stream that tracks all created streams in the system.

## Key Components

### Core Streams
- **`$All`**: Contains all events from all streams
- **`$streams`**: Contains references to all created streams
- **`$ce-{category}`**: Category projection streams (by first part of stream name before dash)
- **`$et-{eventType}`**: Event type projection streams

### Key Classes
- `DataStore`: Main class implementing `IStreamStoreConnection`
- `IStream`: Interface for stream storage (implemented by `Stream` and `PersistentAllStream`)
- `RecordedEvent`: Base event type for written events
- `ProjectedEvent`: Event type for projections

## Processing Flow Diagrams

### 1. DataStore Initialization Flow

```mermaid
graph TD
    A[DataStore Constructor] --> B[Create _allStream]
    B --> C[Add AllStreamName to _store]
    C --> D[For each event in _allStream]
    D --> E{Event is ProjectedEvent?}
    E -->|Yes| F[streamId = pe.ProjectedStream]
    E -->|No| G[streamId = e.EventStreamId]
    F --> H{Stream exists in _store?}
    G --> H
    H -->|No| I[Create new Stream and add to _store]
    H -->|Yes| J[Continue]
    I --> K[Add event to stream]
    J --> K
    K --> L{More events?}
    L -->|Yes| D
    L -->|No| M[GetOrCreateStream '$streams']
    M --> N[Setup event handlers]
```

### 2. GetOrCreateStream Flow

```mermaid
graph TD
    A[GetOrCreateStream called] --> B[Lock _store]
    B --> C{Stream exists?}
    C -->|Yes| D[Return existing stream]
    C -->|No| E[Create new Stream]
    E --> F[Add to _store]
    F --> G[Get $streams stream]
    G --> H[Create stream reference RecordedEvent]
    H --> I[Add reference to $streams]
    I --> J[Add reference to _allStream]
    J --> K[Return stream]
    D --> K
```

### 3. AppendToStream Flow

```mermaid
graph TD
    A[AppendToStream called] --> B[Validation checks]
    B --> C[Get or create event stream]
    C --> D[For each EventData]
    D --> E[Create RecordedEvent]
    E --> F[Add to _allStream with lock]
    F --> G[Notify EventCommitted]
    G --> H[Add to eventStream]
    H --> I[Create EventWritten message]
    I --> J[WriteToByCategoryProjection]
    J --> K[WriteToByEventProjection]
    K --> L[Notify EventWritten to subscribers]
    L --> M{More events?}
    M -->|Yes| D
    M -->|No| N[Return WriteResult]
```

### 4. Category Projection Flow

```mermaid
graph TD
    A[WriteToByCategoryProjection] --> B{Event is ProjectedEvent?}
    B -->|Yes| C[Return - skip projection]
    B -->|No| D[Extract category from stream name]
    D --> E[Generate $ce-{category} name]
    E --> F[GetOrCreateStream for category]
    F --> G[Create ProjectedEvent]
    G --> H[Add to _allStream with lock]
    H --> I[Notify EventCommitted]
    I --> J[Add to category stream]
    J --> K[Notify EventWritten to subscribers]
```

### 5. Event Type Projection Flow

```mermaid
graph TD
    A[WriteToByEventProjection] --> B{Event is ProjectedEvent?}
    B -->|Yes| C[Return - skip projection]
    B -->|No| D[Extract event type]
    D --> E[Generate $et-{eventType} name]
    E --> F[GetOrCreateStream for event type]
    F --> G[Create ProjectedEvent]
    G --> H[Add to _allStream with lock]
    H --> I[Notify EventCommitted]
    I --> J[Add to event type stream]
    J --> K[Notify EventWritten to subscribers]
```

## Current Implementation Details

### DataStore Constructor
1. Creates `_allStream` (persistent or in-memory based on `persistentStorePath`)
2. Initializes `_store` dictionary with `AllStreamName` -> `_allStream`
3. **Stream Restoration**: Iterates through all events in `_allStream`:
   - Determines stream ID from event (uses `ProjectedStream` for `ProjectedEvent`, `EventStreamId` for others)
   - Creates streams if they don't exist and adds them to `_store`
   - Adds each event to its corresponding stream
4. Calls `GetOrCreateStream("$streams")` to ensure `$streams` exists
5. Sets up event handlers and message bus

### GetOrCreateStream Logic
- **Simple approach**: Checks if stream exists, creates if not
- **$streams Reference**: For every new stream created, adds a `RecordedEvent` reference to the `$streams` stream
- **Reference Format**: `RecordedEvent` with event type `"$@"` and stream name as data
- **Persistence**: Adds the reference to both the `$streams` stream and `_allStream`

### AppendToStream Logic
1. **Validation**: Checks connection, disposal, stream name format, and expected version
2. **Event Processing**: For each `EventData`:
   - Creates `RecordedEvent` with current timestamp
   - Adds to `_allStream` (with lock) and notifies `EventCommitted`
   - Adds to target stream
   - Creates `EventWritten` message
   - **Synchronous Projections**: Calls both projection methods directly
   - Notifies subscribers via queued handler

### Projection Logic
- **Guard Clause**: Both projections skip if `@event.ProjectedEvent` is true
- **Stream Creation**: Uses `GetOrCreateStream` to ensure projection streams exist
- **ProjectedEvent Creation**: Creates `ProjectedEvent` linking to original event
- **Persistence**: Adds to both projection stream and `_allStream`
- **Notification**: Notifies both `EventCommitted` and `EventWritten` to subscribers

## Event Flow Summary

### For a New Written Event:
1. `AppendToStream` creates `RecordedEvent` and adds to target stream and `_allStream`
2. Category projection creates `ProjectedEvent` in `$ce-{category}` stream and `_allStream`
3. Event type projection creates `ProjectedEvent` in `$et-{eventType}` stream and `_allStream`
4. If projection streams are new, `GetOrCreateStream` adds their references to `$streams`
5. All subscribers are notified of all events via the queued handler

### For Stream References in $streams:
- Created as `RecordedEvent` (not `ProjectedEvent`)
- Added to both `$streams` and `_allStream`
- Contain stream name as UTF-8 encoded data
- Use event type `"$@"` (legacy format)

## Key Characteristics

### Synchronous Processing
- Projections are processed synchronously during `AppendToStream`
- Ensures all related streams are updated before method returns
- Maintains consistency within the write operation

### Thread Safety
- Uses locking around `_store` dictionary access
- Uses locking around `_allStream` modifications
- Ensures consistent state during concurrent operations

### Event Notification
- Uses queued handler for asynchronous subscriber notification
- Separates write processing from subscriber notification
- Maintains event ordering through the queue

### Stream Management
- All streams are tracked in the `$streams` system stream
- Stream references are persisted to support restoration
- System streams (starting with `$`) are protected from direct writes
