using System.Text.RegularExpressions;
using Google.Protobuf;
using Grpc.Core;
using ReactiveDomain.StreamStore.Streams;

// ReSharper disable once CheckNamespace
namespace ReactiveDomain.StreamStore.Grpc;

// Header-scoped partitioning.
//
// The partition is selected per request by the `streamstore-partition` gRPC header (see PartitionInterceptor), NOT by
// parsing the stream name. Absent header → the default `public` schema. Inside a partition, names are stored
// prefix-free: the partition prefix is stripped on the way in (NormalizeForStorage) and re-added on the way out
// (DenormalizeForClient), so a shard is a clean, self-contained StreamStore while clients still see their prefixed
// names. Two hosting shapes share these semantics:
//   - Postgres: one Streams spans schemas; a header naming a valid new partition auto-creates its schema on first
//     use (EnsurePartition). Inert when the header is absent.
//   - Multi-database (SQLite): MultiDbStreams routes the header to a whole per-id Streams constructed with
//     `fixedPartition` = the id, so every request in that instance is in that partition and the single database
//     stores prefix-free names — identical wire behavior to a Postgres schema shard.
partial class Streams {
	internal const string PublicSchema = "public";

	private static readonly Regex SchemaIdentifierPattern = new("^[a-z][a-z0-9_]*$", RegexOptions.Compiled);

	// Optional prefixes pre-provisioned at startup (STREAMSTORE_PG_SCHEMAS). Not a gate this phase — any valid
	// partition is auto-created on first header use; the configured allow-list returns in a later phase.
	private readonly HashSet<string> _schemaPrefixes = [];

	// Set when this instance IS one partition (a multi-database host's per-id database): every request resolves to
	// this partition regardless of headers — routing already happened a level up — and the default writer follows it.
	private readonly string? _fixedPartition;

	private string DefaultSchema => _fixedPartition ?? PublicSchema;

	private static string ValidateSchemaPrefix(string prefix) => ValidatePartitionIdentifier(prefix);

	internal static string ValidatePartitionIdentifier(string name) {
		var normalized = name.Trim().ToLowerInvariant();
		if (!SchemaIdentifierPattern.IsMatch(normalized)
		    || normalized == PublicSchema
		    || normalized.StartsWith("pg_", StringComparison.Ordinal)) {
			throw RpcExceptions.InvalidArgument($"partition '{name}'");
		}

		return normalized;
	}

	// Resolves the partition for a request: the fixed partition when this instance is one database of a multi-database
	// host, the header for a partitioned engine (public when absent), public otherwise. Throws InvalidArgument for a
	// malformed identifier.
	private string ResolvePartition(ServerCallContext context) {
		if (_fixedPartition is not null) {
			return _fixedPartition;
		}

		if (!_engine.SupportsPartitions) {
			return PublicSchema;
		}

		var value = context.RequestHeaders.GetValue(PartitionHeaders.Partition);
		return string.IsNullOrWhiteSpace(value) ? PublicSchema : ValidatePartitionIdentifier(value);
	}

	// Strips a leading `{partition}.` that sits right after any system marker so the name stored inside the schema is
	// prefix-free. `$et-…`, `$all`, and names that don't carry the prefix pass through unchanged.
	internal static string NormalizeForStorage(string name, string partition) {
		if (partition == PublicSchema) {
			return name;
		}

		var prefix = partition + ".";
		if (name.StartsWith("$$", StringComparison.Ordinal)) {
			return "$$" + NormalizeForStorage(name[2..], partition);
		}

		if (name.StartsWith("$ce-", StringComparison.Ordinal)) {
			return "$ce-" + StripLeading(name[4..], prefix);
		}

		if (name.StartsWith('$')) {
			return name;
		}

		return StripLeading(name, prefix);
	}

	// Inverse of NormalizeForStorage: re-adds `{partition}.` after any marker so the client sees the name it sent.
	internal static string DenormalizeForClient(string name, string partition) {
		if (partition == PublicSchema) {
			return name;
		}

		var prefix = partition + ".";
		if (name.StartsWith("$$", StringComparison.Ordinal)) {
			return "$$" + DenormalizeForClient(name[2..], partition);
		}

		if (name.StartsWith("$ce-", StringComparison.Ordinal)) {
			return "$ce-" + AddLeading(name[4..], prefix);
		}

		if (name.StartsWith('$')) {
			return name;
		}

		return AddLeading(name, prefix);
	}

	private static string StripLeading(string value, string prefix) =>
		value.StartsWith(prefix, StringComparison.Ordinal) ? value[prefix.Length..] : value;

	private static string AddLeading(string value, string prefix) =>
		value.StartsWith(prefix, StringComparison.Ordinal) ? value : prefix + value;

	// Converts a wire stream name to its in-schema (prefix-stripped) form for storage and lookup.
	private static StreamName NormalizeRequestStream(StreamIdentifier streamIdentifier, string partition) =>
		StreamName.Create(ByteString.CopyFromUtf8(
			NormalizeForStorage(streamIdentifier.StreamName.ToStringUtf8(), partition)));

	// A link event's wire payload ("rev@target") must carry the client (prefixed) target name like every other name
	// on the wire. System-emitted links ($ce/$et/$streams) store the in-partition target; user-authored links keep
	// whatever the client wrote. AddLeading is idempotent, so already-prefixed user payloads pass through unchanged.
	private static byte[] DenormalizeLinkData(byte[] data, string partition) {
		if (partition == PublicSchema) {
			return data;
		}

		var payload = System.Text.Encoding.UTF8.GetString(data);
		var at = payload.IndexOf('@');
		if (at <= 0) {
			return data;
		}

		return System.Text.Encoding.UTF8.GetBytes(
			payload[..(at + 1)] + DenormalizeForClient(payload[(at + 1)..], partition));
	}

	// Stream-name filters are expressed in client (prefixed) names like every other stream name on the wire, but the
	// SQL matches stored (prefix-free) names — so filter terms are normalized like stream names. Prefixes go through
	// NormalizeForStorage; a regex has a literal leading `{partition}.` (optionally ^-anchored, optionally with the
	// dot regex-escaped) stripped. Terms that don't carry the prefix pass through and match stored names directly.
	internal static string NormalizeRegexFilter(string regex, string partition) {
		if (partition == PublicSchema) {
			return regex;
		}

		var anchored = regex.StartsWith('^');
		var body = anchored ? regex[1..] : regex;
		foreach (var prefix in (ReadOnlySpan<string>)[partition + @"\.", partition + "."]) {
			if (body.StartsWith(prefix, StringComparison.Ordinal)) {
				body = body[prefix.Length..];
				break;
			}
		}

		return anchored ? "^" + body : body;
	}
}
