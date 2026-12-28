using System.Runtime.CompilerServices;
using Grpc.Core;

// ReSharper disable once CheckNamespace
namespace ReactiveDomain.StreamStore.Grpc;

public static class RpcExceptions {
	public static Exception Timeout(string message) => new RpcException(new Status(StatusCode.Aborted, $"Operation timed out: {message}"));

	public static RpcException ServerNotReady() =>
		new(new Status(StatusCode.Unavailable, "Server Is Not Ready"));

	public static RpcException ServerBusy() =>
		new(new Status(StatusCode.Unavailable, "Server Is Too Busy"));

	public static Exception NoLeaderInfo() =>
		new RpcException(new Status(StatusCode.Unknown, "No leader info available in response"));

	public static RpcException LeaderInfo(string host, int port) =>
		new(new Status(StatusCode.NotFound, $"Leader info available"), new Metadata {
			{Constants.Exceptions.ExceptionKey, Constants.Exceptions.NotLeader},
			{Constants.Exceptions.LeaderEndpointHost, host},
			{Constants.Exceptions.LeaderEndpointPort, port.ToString()},
		});

	public static RpcException StreamNotFound(string streamName) =>
		new(new Status(StatusCode.NotFound, $"Event stream '{streamName}' is not found."), new Metadata {
			{Constants.Exceptions.ExceptionKey, Constants.Exceptions.StreamNotFound},
			{Constants.Exceptions.StreamName, streamName}
		});

	public static RpcException NoStream(string streamName) =>
		new(new Status(StatusCode.NotFound, $"Event stream '{streamName}' was not created."));


	public static RpcException UnknownError<T>(T result) where T : unmanaged =>
		UnknownError(typeof(T), result);

	public static RpcException UnknownError(Type resultType, object result) =>
		new(new Status(StatusCode.Unknown, $"Unexpected {resultType.Name}: {result}"));

	public static RpcException UnknownError(string message) =>
		new(new Status(StatusCode.Unknown, message));

	public static RpcException AccessDenied() =>
		new(new Status(StatusCode.PermissionDenied, "Access Denied"), new Metadata {
			{Constants.Exceptions.ExceptionKey, Constants.Exceptions.AccessDenied}
		});

	public static RpcException InvalidTransaction() =>
		new(new Status(StatusCode.InvalidArgument, "Invalid Transaction"), new Metadata {
			{Constants.Exceptions.ExceptionKey, Constants.Exceptions.InvalidTransaction}
		});

	public static RpcException StreamDeleted(string streamName) =>
		new(new Status(StatusCode.FailedPrecondition, $"Event stream '{streamName}' is deleted."),
			new Metadata {
				{Constants.Exceptions.ExceptionKey, Constants.Exceptions.StreamDeleted},
				{Constants.Exceptions.StreamName, streamName}
			});

	public static RpcException ScavengeNotFound(string scavengeId) =>
		new(new Status(StatusCode.NotFound, "Scavenge id was invalid."),
			new Metadata {
				{Constants.Exceptions.ExceptionKey, Constants.Exceptions.ScavengeNotFound},
				{Constants.Exceptions.ScavengeId, scavengeId}
			});

	public static RpcException RedactionLockFailed() =>
		new(
			new Status(
				StatusCode.FailedPrecondition,
				$"Failed to acquire lock for redaction."
			),
			new Metadata {
				{Constants.Exceptions.ExceptionKey, Constants.Exceptions.RedactionLockFailed}
			});

	public static RpcException RedactionGetEventPositionFailed(string reason) =>
		new(
			new Status(
				StatusCode.Unknown,
				$"Failed to get event position: '{reason}'"
			),
			new Metadata {
				{Constants.Exceptions.ExceptionKey, Constants.Exceptions.RedactionGetEventPositionFailed},
				{Constants.Exceptions.Reason, reason}
			});

	public static RpcException RedactionSwitchChunkFailed(string reason) =>
		new(
			new Status(
				StatusCode.FailedPrecondition,
				$"Failed to switch chunk during redaction: '{reason}'"
			),
			new Metadata {
				{Constants.Exceptions.ExceptionKey, Constants.Exceptions.RedactionSwitchChunkFailed},
				{Constants.Exceptions.Reason, reason}
			});

	public static RpcException WrongExpectedVersion(
		string operation,
		string streamName,
		long expectedVersion,
		long? actualVersion = null) =>
		new(
			new Status(
				StatusCode.FailedPrecondition,
				$"{operation} failed due to WrongExpectedVersion. Stream: {streamName}, Expected version: {expectedVersion}, Actual version: {actualVersion}"),
			new Metadata {
				{Constants.Exceptions.ExceptionKey, Constants.Exceptions.WrongExpectedVersion},
				{Constants.Exceptions.StreamName, streamName},
				{Constants.Exceptions.ExpectedVersion, expectedVersion.ToString()},
				{Constants.Exceptions.ActualVersion, actualVersion?.ToString() ?? string.Empty}
			});

	// A write the store rejected for a reason that is NOT an expected-version / idempotency conflict — a CHECK or
	// NOT NULL violation, a foreign key, the position primary key, or any other provider fault. Deliberately not
	// WrongExpectedVersion: the client cannot resolve this by reloading and retrying, so it must not be told to.
	public static RpcException WriteRejected(string operation, string streamName, string reason) =>
		new(
			new Status(
				StatusCode.FailedPrecondition,
				$"{operation} failed. The store rejected the write. Stream: {streamName}, Reason: {reason}"),
			new Metadata {
				{Constants.Exceptions.StreamName, streamName}
			});

	// The writer has no usable connection — the store is unreachable, or another instance holds the writer lock.
	// Nothing was written, so unlike WriteRejected the same request can be retried as it is.
	public static RpcException WriterUnavailable(string partition, string reason) =>
		new(new Status(StatusCode.Unavailable,
			$"The writer for partition '{partition}' is unavailable. Reason: {reason}"));

	// The connection failed during the write, so it may or may not have been committed. Retrying an append with the same
	// event ids never writes them twice, but if the first attempt was stored, a retry that pins a revision or NoStream is
	// answered with WrongExpectedVersion.
	public static RpcException WriterConnectionLost(string partition, string reason) =>
		new(new Status(StatusCode.Unavailable,
			$"The writer for partition '{partition}' lost its connection, so the write may not have been stored. Reason: {reason}"));

	public static RpcException MaxAppendEventSizeExceeded(string eventId, int proposedEventSize, int maxAppendEventSize) =>
		new(
			new Status(StatusCode.InvalidArgument, $"Event with Id: {eventId}, Size: {proposedEventSize}, exceeds Maximum Append Event Size of {maxAppendEventSize}."),
			new Metadata {
				{Constants.Exceptions.ExceptionKey, Constants.Exceptions.MaximumAppendEventSizeExceeded},
				{Constants.Exceptions.MaximumAppendEventSize, maxAppendEventSize.ToString()},
				{Constants.Exceptions.EventId, eventId},
				{Constants.Exceptions.ProposedAppendEventSize, proposedEventSize.ToString()}
			});

	public static RpcException MaxAppendSizeExceeded(int maxAppendSize) =>
		new(
			new Status(StatusCode.InvalidArgument, $"Maximum Append Size of {maxAppendSize} Exceeded."),
			new Metadata {
				{Constants.Exceptions.ExceptionKey, Constants.Exceptions.MaximumAppendSizeExceeded},
				{Constants.Exceptions.MaximumAppendSize, maxAppendSize.ToString()}
			});

	public static RpcException RequiredMetadataPropertyMissing(string missingMetadataProperty) =>
		new(
			new Status(StatusCode.InvalidArgument, $"Required Metadata Property '{missingMetadataProperty}' is missing"),
			new Metadata {
				{Constants.Exceptions.ExceptionKey, Constants.Exceptions.MissingRequiredMetadataProperty},
				{Constants.Exceptions.RequiredMetadataProperties, string.Join(",", Constants.Metadata.RequiredMetadata)}
			});

	public static Exception PersistentSubscriptionFailed(string streamName, string groupName, string reason)
		=> new RpcException(
			new Status(
				StatusCode.Internal,
				$"Subscription group {groupName} on stream {streamName} failed: '{reason}'"), new Metadata {
				{Constants.Exceptions.ExceptionKey, Constants.Exceptions.PersistentSubscriptionFailed},
				{Constants.Exceptions.StreamName, streamName},
				{Constants.Exceptions.GroupName, groupName},
				{Constants.Exceptions.Reason, reason}
			});

	public static Exception PersistentSubscriptionDoesNotExist(string streamName, string groupName)
		=> new RpcException(
			new Status(
				StatusCode.NotFound,
				$"Subscription group {groupName} on stream {streamName} does not exist."), new Metadata {
				{Constants.Exceptions.ExceptionKey, Constants.Exceptions.PersistentSubscriptionDoesNotExist},
				{Constants.Exceptions.StreamName, streamName},
				{Constants.Exceptions.GroupName, groupName}
			});

	public static Exception PersistentSubscriptionExists(string streamName, string groupName)
		=> new RpcException(
			new Status(
				StatusCode.AlreadyExists,
				$"Subscription group {groupName} on stream {streamName} exists."), new Metadata {
				{Constants.Exceptions.ExceptionKey, Constants.Exceptions.PersistentSubscriptionExists},
				{Constants.Exceptions.StreamName, streamName},
				{Constants.Exceptions.GroupName, groupName}
			});

	public static Exception PersistentSubscriptionMaximumSubscribersReached(string streamName, string groupName)
		=> new RpcException(
			new Status(
				StatusCode.FailedPrecondition,
				$"Maximum subscriptions reached for subscription group {groupName} on stream {streamName}."),
			new Metadata {
				{Constants.Exceptions.ExceptionKey, Constants.Exceptions.MaximumSubscribersReached},
				{Constants.Exceptions.StreamName, streamName},
				{Constants.Exceptions.GroupName, groupName}
			});

	public static Exception PersistentSubscriptionDropped(string streamName, string groupName)
		=> new RpcException(
			new Status(
				StatusCode.Cancelled,
				$"Subscription group {groupName} on stream {streamName} was dropped."), new Metadata {
				{Constants.Exceptions.ExceptionKey, Constants.Exceptions.PersistentSubscriptionDropped},
				{Constants.Exceptions.StreamName, streamName},
				{Constants.Exceptions.GroupName, groupName}
			});

	public static Exception LoginNotFound(string loginName) =>
		new RpcException(new Status(StatusCode.NotFound, $"User '{loginName}' is not found."), new Metadata {
			{Constants.Exceptions.ExceptionKey, Constants.Exceptions.UserNotFound},
			{Constants.Exceptions.LoginName, loginName}
		});

	public static Exception LoginConflict(string loginName) =>
		new RpcException(new Status(StatusCode.FailedPrecondition, "Conflict."), new Metadata {
			{Constants.Exceptions.ExceptionKey, Constants.Exceptions.UserConflict},
			{Constants.Exceptions.LoginName, loginName}
		});

	public static Exception LoginTryAgain(string loginName) =>
		new RpcException(new Status(StatusCode.DeadlineExceeded, "Try again."), new Metadata {
			{Constants.Exceptions.ExceptionKey, Constants.Exceptions.UserConflict},
			{Constants.Exceptions.LoginName, loginName}
		});

	public static RpcException InvalidArgument<T>(T argument) =>
		new(new Status(StatusCode.InvalidArgument, $"'{argument}' is not a valid {typeof(T)}"));

	public static RpcException RequiredArgument<T>(string name, T argument) =>
		new(new Status(StatusCode.InvalidArgument, $" `{name}` is a required argument of type {typeof(T)}"));

	public static RpcException InvalidCombination<T>(T combination) where T : ITuple
		=> new(new Status(StatusCode.InvalidArgument, $"The combination of {combination} is invalid."));

	public static RpcException InvalidPositionException() =>
		new(new Status(StatusCode.InvalidArgument, $"Trying to read from an invalid position."));

	// A required metadata property (type / content-type) longer than the storage column that holds it. Rejected at
	// the append edge so the client gets a clear InvalidArgument naming the property, rather than a storage-layer
	// fault at commit time — or, on PostgreSQL before the explicit varchar cast was removed, a silent truncation.
	public static RpcException MetadataPropertyTooLong(string metadataProperty, int length, int maxLength) =>
		new(new Status(StatusCode.InvalidArgument,
			$"Metadata property '{metadataProperty}' has length {length}, exceeding the maximum of {maxLength}."));

	// A user-authored $> link payload that is not in the '<revision>@<stream>' form.
	public static RpcException MalformedLinkPayload(string payload) =>
		new(new Status(StatusCode.InvalidArgument,
			$"Malformed $> link payload '{payload}'. Expected '<revision>@<stream>'."));

	// A user-authored $> link whose target is not a live, readable event at append time: it does not exist, its
	// stream is soft-/hard-deleted, or it is already trimmed away by $tb/$maxCount. StreamStore validates and
	// rejects such links at creation (a deliberate divergence from KurrentDB, which writes links permissively).
	public static RpcException DanglingLink(string payload) =>
		new(new Status(StatusCode.InvalidArgument,
			$"Dangling $> link: target event '{payload}' does not exist."));

	// A client tried to Delete/Tombstone a metadata stream ($$<stream>) directly. Metadata streams are managed
	// through their owning stream's lifecycle (soft/hard delete of the stream), not deleted on their own.
	public static RpcException CannotDeleteMetastream(string streamName) =>
		new(new Status(StatusCode.InvalidArgument,
			$"Cannot delete metadata stream '{streamName}' directly; delete its owning stream instead."));

	// A client tried to Delete/Tombstone a $-prefixed system stream ($ce-/$et-/$streams/...). System streams are
	// server-managed indexes exempt from lifecycle state (see GetStreamReadState); allowing deletion would leave
	// reads, link resolution and the index writers disagreeing about their visibility.
	public static RpcException CannotDeleteSystemStream(string streamName) =>
		new(new Status(StatusCode.FailedPrecondition,
			$"Cannot delete system stream '{streamName}'."));

	// A write to a $$<stream> metastream whose event data is not a JSON object. The newest metastream event's
	// data IS the stream's current metadata, so any other payload would poison metadata parsing and the
	// lifecycle transitions that carry it forward.
	public static RpcException InvalidMetastreamData(string streamName) =>
		new(new Status(StatusCode.InvalidArgument,
			$"Metadata stream '{streamName}' only accepts events whose data is a JSON object (or empty)."));

	public static RpcException UnknownPartitionPrefix(string prefix, string streamName) =>
		new(new Status(StatusCode.FailedPrecondition,
			$"Stream '{streamName}' has partition prefix '{prefix}' which is not a configured schema. " +
			"Add it to the Postgres schema allow-list or remove the prefix."));
}
