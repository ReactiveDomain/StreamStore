namespace PowerModels.Persistence;

// Copyright (c) Event Store Ltd and/or licensed to Event Store Ltd under one or more agreements.
// Event Store Ltd licenses this file to you under the Event Store License v2 (see LICENSE.md).

public static class Constants {
	public static class Exceptions {
		public const string ExceptionKey = "exception";

		public const string AccessDenied = "access-denied";
		public const string InvalidTransaction = "invalid-transaction";
		public const string StreamDeleted = "stream-deleted";
		public const string WrongExpectedVersion = "wrong-expected-version";
		public const string StreamNotFound = "stream-not-found";
		public const string MaximumAppendSizeExceeded = "maximum-append-size-exceeded";
		public const string MaximumAppendEventSizeExceeded = "maximum-append-event-size-exceeded";
		public const string MissingRequiredMetadataProperty = "missing-required-metadata-property";
		public const string NotLeader = "not-leader";

		public const string PersistentSubscriptionFailed = "persistent-subscription-failed";
		public const string PersistentSubscriptionDoesNotExist = "persistent-subscription-does-not-exist";
		public const string PersistentSubscriptionExists = "persistent-subscription-exists";
		public const string MaximumSubscribersReached = "maximum-subscribers-reached";
		public const string PersistentSubscriptionDropped = "persistent-subscription-dropped";

		public const string UserNotFound = "user-not-found";
		public const string UserConflict = "user-conflict";

		public const string ScavengeNotFound = "scavenge-not-found";

		public const string RedactionLockFailed = "redaction-lock-failed";
		public const string RedactionGetEventPositionFailed = "redaction-get-event-position-failed";
		public const string RedactionSwitchChunkFailed = "redaction-switch-chunk-failed";

		public const string ExpectedVersion = "expected-version";
		public const string ActualVersion = "actual-version";
		public const string StreamName = "stream-name";
		public const string GroupName = "group-name";
		public const string Reason = "reason";
		public const string MaximumAppendSize = "maximum-append-size";
		public const string MaximumAppendEventSize = "maximum-append-event-size";
		public const string ProposedAppendEventSize = "proposed-append-event-size";
		public const string RequiredMetadataProperties = "required-metadata-properties";
		public const string ScavengeId = "scavenge-id";
		public const string LeaderEndpointHost = "leader-endpoint-host";
		public const string LeaderEndpointPort = "leader-endpoint-port";
		public const string EventId = "event-id";

		public const string LoginName = "login-name";
	}

	public static class EventTypes {
		// Reserved type ESDB uses for link events (e.g. $et-/$ce- index entries pointing at a source event).
		public const string LinkTo = "$>";

		// Marker record written when a stream is hard-deleted (tombstoned).
		public const string StreamDeleted = "$streamDeleted";

		// Event type for the JSON metadata record written to a stream's metastream ($$<stream>).
		public const string StreamMetadata = "$metadata";
	}

	public static class Streams {
		// Prefix identifying a metastream. The metadata for "foo" lives in stream "$$foo".
		public const string MetastreamPrefix = "$$";

		// TruncateBefore sentinel marking a soft-deleted stream (EventNumber.DeletedStream in ESDB).
		// A stream is soft-deleted iff its latest metadata's $tb equals this value.
		public const long DeletedStreamTruncateBefore = long.MaxValue;
	}

	public static class MetadataKeys {
		public const string MaxAge = "$maxAge";
		public const string MaxCount = "$maxCount";
		public const string TruncateBefore = "$tb";
		public const string CacheControl = "$cacheControl";
		public const string Acl = "$acl";
	}

	public static class Metadata {
		public const string Type = "type";
		public const string Created = "created";
		public const string ContentType = "content-type";
		public static readonly string[] RequiredMetadata = [Type, ContentType];

		public static class ContentTypes {
			public const string ApplicationJson = "application/json";
			public const string ApplicationOctetStream = "application/octet-stream";
		}
	}

	public static class Headers {
		public const string Authorization = "authorization";
		public const string BasicScheme = "Basic";

		public const string ConnectionName = "connection-name";
		public const string RequiresLeader = "requires-leader";
	}
}
