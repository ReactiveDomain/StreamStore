using System.Collections.Concurrent;
using Grpc.Core;
using ReactiveDomain.StreamStore.Streams;

// ReSharper disable once CheckNamespace
namespace ReactiveDomain.StreamStore.Grpc;

/// <summary>
/// Host-level multiplexer serving many self-contained databases behind one gRPC endpoint: the
/// <c>streamstore-partition</c> header selects the database, an unknown id is provisioned on first use, and an
/// absent header routes to the default database — so a single-database client is served unchanged. Each id maps to
/// its own <see cref="Streams"/> built with that id as its fixed partition, which gives the wire the exact name
/// semantics of a Postgres schema shard (prefix-free storage, prefixed client names) while every database keeps its
/// own file, <c>$all</c>, position sequence, writer, and subscriptions.
/// </summary>
public sealed class MultiDbStreams : ReactiveDomain.StreamStore.Streams.Streams.StreamsBase, IDisposable {
	private readonly Func<string, Streams> _createDatabase;
	private readonly string _reservedId;
	private readonly Streams _default;
	private readonly ConcurrentDictionary<string, Streams> _databases = new();
	private readonly object _provisionLock = new();

	/// <param name="createDefault">Builds the default database (absent header).</param>
	/// <param name="createDatabase">Builds the database for a validated id.</param>
	/// <param name="reservedId">The default database's name; ids that would collide with it are rejected.</param>
	/// <param name="preProvision">Ids provisioned eagerly at startup instead of on first use.</param>
	public MultiDbStreams(Func<Streams> createDefault, Func<string, Streams> createDatabase, string reservedId,
		IReadOnlyList<string>? preProvision = null) {
		_createDatabase = createDatabase;
		_reservedId = reservedId;
		_default = createDefault();

		foreach (var id in preProvision ?? []) {
			EnsureDatabase(ValidateDatabaseId(id));
		}
	}

	public Streams DefaultDatabase => _default;

	/// <summary>The database for an id, provisioned on first use. Test/administration entry point.</summary>
	public Streams GetDatabase(string id) => EnsureDatabase(ValidateDatabaseId(id));

	public bool HealthCheck() => _default.HealthCheck();

	private string ValidateDatabaseId(string id) {
		var normalized = Streams.ValidatePartitionIdentifier(id);
		if (normalized == _reservedId) {
			throw RpcExceptions.InvalidArgument($"partition '{id}' is reserved for the default database");
		}

		return normalized;
	}

	private Streams Resolve(ServerCallContext context) {
		var value = context.RequestHeaders.GetValue(PartitionHeaders.Partition);
		return string.IsNullOrWhiteSpace(value) ? _default : EnsureDatabase(ValidateDatabaseId(value));
	}

	// Idempotent provisioning, mirroring Streams.EnsurePartition: concurrent first-touches of the same new id race
	// into a single creation; ids never share engines, so creations of different ids never contend on the store.
	private Streams EnsureDatabase(string id) {
		if (_databases.TryGetValue(id, out var existing)) {
			return existing;
		}

		lock (_provisionLock) {
			if (_databases.TryGetValue(id, out existing)) {
				return existing;
			}

			var database = _createDatabase(id);
			_databases[id] = database;
			return database;
		}
	}

	public override Task Read(ReadReq request, IServerStreamWriter<ReadResp> responseStream,
		ServerCallContext context) =>
		Resolve(context).Read(request, responseStream, context);

	public override async Task<AppendResp> Append(IAsyncStreamReader<AppendReq> requestStream,
		ServerCallContext context) {
		Streams database;
		try {
			database = Resolve(context);
		} catch (RpcException) {
			// Rejecting the call while the client is still sending races the status, and the client can see
			// Cancelled instead: read the request to its end first, as Streams.Append does.
			while (await requestStream.MoveNext()) { }

			throw;
		}

		return await database.Append(requestStream, context);
	}

	public override Task<DeleteResp> Delete(DeleteReq request, ServerCallContext context) =>
		Resolve(context).Delete(request, context);

	public override Task<TombstoneResp> Tombstone(TombstoneReq request, ServerCallContext context) =>
		Resolve(context).Tombstone(request, context);

	public void Dispose() {
		foreach (var database in _databases.Values) {
			database.Dispose();
		}

		_default.Dispose();
	}
}
