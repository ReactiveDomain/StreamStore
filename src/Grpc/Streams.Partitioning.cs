using System.Text.RegularExpressions;
using Google.Protobuf;
using Grpc.Core;
using ReactiveDomain.StreamStore.Streams;

// ReSharper disable once CheckNamespace
namespace ReactiveDomain.StreamStore.Grpc;

// Header-scoped schema partitioning for the Postgres backend.
//
// The partition is selected per request by the `streamstore-partition` gRPC header (see PartitionInterceptor), NOT by
// parsing the stream name. Absent header → the default `public` schema. A header naming a valid new partition
// auto-creates its schema on first use (EnsurePartition). Inside a partition schema, names are stored prefix-free:
// the partition prefix is stripped on the way in (NormalizeForStorage) and re-added on the way out
// (DenormalizeForClient), so a shard is a clean, self-contained StreamStore while clients still see their prefixed
// names. The whole feature is Postgres-only and inert when the header is absent.
partial class Streams {
	internal const string PublicSchema = "public";

	private static readonly Regex SchemaIdentifierPattern = new("^[a-z][a-z0-9_]*$", RegexOptions.Compiled);

	// Optional prefixes pre-provisioned at startup (STREAMSTORE_PG_SCHEMAS). Not a gate this phase — any valid
	// partition is auto-created on first header use; the configured allow-list returns in a later phase.
	private readonly HashSet<string> _schemaPrefixes = [];

	private static string ValidateSchemaPrefix(string prefix) => ValidatePartitionIdentifier(prefix);

	private static string ValidatePartitionIdentifier(string name) {
		var normalized = name.Trim().ToLowerInvariant();
		if (!SchemaIdentifierPattern.IsMatch(normalized)
		    || normalized == PublicSchema
		    || normalized.StartsWith("pg_", StringComparison.Ordinal)) {
			throw RpcExceptions.InvalidArgument($"partition '{name}'");
		}

		return normalized;
	}

	// Resolves the partition for a request from its header. Postgres-only; public when absent. Throws InvalidArgument
	// for a malformed identifier.
	private string ResolvePartition(ServerCallContext context) {
		if (_backend != StorageBackend.Postgres) {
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
}
