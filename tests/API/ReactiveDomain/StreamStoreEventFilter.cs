using System;
using System.Collections.Generic;

namespace SpreadsheetAdapter;

// Backend-neutral description of a server-side $all filter (#12). Each backend maps it to its own filter
// mechanism — the ESDB wrapper to KurrentDB.Client's IEventFilter, the in-memory backends to a predicate —
// so the same filter means the same thing on SQLite, Postgres, KurrentDB, the mock and LocalDataStore.
public sealed class StreamStoreEventFilter {
	public enum FilterKind { ExcludeSystemEvents, EventTypePrefix, EventTypeRegex, StreamPrefix, StreamRegex }

	public FilterKind Kind { get; }
	public IReadOnlyList<string> Prefixes { get; }
	public string? Regex { get; }

	private StreamStoreEventFilter(FilterKind kind, IReadOnlyList<string> prefixes, string? regex) {
		Kind = kind;
		Prefixes = prefixes;
		Regex = regex;
	}

	// Every event whose type does not start with '$' — i.e. domain events only, no link records
	// ($>) and no system events ($metadata, …). This is the read-model default (goal 1).
	public static StreamStoreEventFilter ExcludeSystemEvents() =>
		new(FilterKind.ExcludeSystemEvents, Array.Empty<string>(), null);

	public static StreamStoreEventFilter EventTypePrefix(params string[] prefixes) =>
		new(FilterKind.EventTypePrefix, prefixes, null);

	public static StreamStoreEventFilter EventTypeRegex(string regex) =>
		new(FilterKind.EventTypeRegex, Array.Empty<string>(), regex);

	public static StreamStoreEventFilter StreamPrefix(params string[] prefixes) =>
		new(FilterKind.StreamPrefix, prefixes, null);

	public static StreamStoreEventFilter StreamRegex(string regex) =>
		new(FilterKind.StreamRegex, Array.Empty<string>(), regex);
}
