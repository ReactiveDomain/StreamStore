using System;
using System.Threading;
using System.Threading.Tasks;
using Microsoft.Extensions.Logging.Abstractions;
using ReactiveDomain.StreamStore.Testing;
using ReactiveDomain;
using ReactiveDomain.Foundation;
using ReactiveDomain.Messaging;
using ReactiveDomain.Testing;
using SpreadsheetAdapter;
using Xunit;

namespace ReactiveDomain.StreamStore.Tests;

// Postgres-only end-to-end coverage of header-scoped partitioning through the *real* ReactiveDomain stack: a
// partition-bound ESDBConnectionWrapper + PrefixedCamelCaseStreamNameBuilder (prefix == partition) against the
// shared gRPC host (partition schema auto-created on first use). Exercises the surfaces the per-schema-writer
// rework most affects: repository round-trip, per-writer subscription wakeups, category-link resolution
// (prefix reconstruction), expected-version enforcement, and cross-partition isolation.
[Collection(WebDbCollection.Name)]
public class postgres_partition_round_trip {
	private const string Prefix = "rdtenant";

	private readonly IEventSerializer _serializer = new JsonMessageSerializer();
	private readonly IStreamNameBuilder _namer = new PrefixedCamelCaseStreamNameBuilder(Prefix);

	private static IStreamStoreConnection Connect(int port, string? partition) {
		var connection = new ESDBConnectionWrapper("rd-partition",
			new Uri($"esdb://localhost:{port}/?tlsVerifyCert=false"), bearerToken: null,
			NullLogger.Instance, partition);

		// The shared host's HTTP/2 channel cold-starts on first use; poll until a read round-trips.
		for (var attempt = 1; ; attempt++) {
			try {
				connection.ReadStreamForward("warmup-probe", 0, 1);
				break;
			} catch when (attempt < 50) {
				Thread.Sleep(100);
			}
		}

		return connection;
	}

	private static async Task<int> PortAsync() => (await PostgresSharedGrpcHost.EnsureStartedAsync()).Port;

	private void Append(IStreamStoreConnection conn, string stream, int messageNumber) =>
		conn.AppendToStream(stream, ExpectedVersion.Any, null,
			_serializer.Serialize(new PartitionTestEvent(messageNumber)));

	public class PartitionTestEvent(int number) : IMessage {
		public Guid MsgId { get; private set; } = Guid.NewGuid();
		public int Number { get; } = number;
	}

	[Fact]
	public async Task repository_saves_and_loads_an_aggregate_through_a_partition() {
		using var tenant = Connect(await PortAsync(), Prefix);
		var repo = new StreamStoreRepository(_namer, tenant, new JsonMessageSerializer());

		var aggregate = new TestWoftamAggregate(Guid.NewGuid());
		aggregate.ProduceEvents(5);
		repo.Save(aggregate);

		Assert.Equal(5, repo.GetById<TestWoftamAggregate>(aggregate.Id).AppliedEventCount);
	}

	[Fact]
	public async Task aggregate_written_to_a_partition_is_invisible_without_the_header() {
		var port = await PortAsync();
		using var tenant = Connect(port, Prefix);
		using var noHeader = Connect(port, null);

		var tenantRepo = new StreamStoreRepository(_namer, tenant, new JsonMessageSerializer());
		// Same prefixed stream name (rdtenant.…) but a connection with no partition header → routed to `public`.
		var publicRepo = new StreamStoreRepository(_namer, noHeader, new JsonMessageSerializer());

		var aggregate = new TestWoftamAggregate(Guid.NewGuid());
		aggregate.ProduceEvents(3);
		tenantRepo.Save(aggregate);

		Assert.Equal(3, tenantRepo.GetById<TestWoftamAggregate>(aggregate.Id).AppliedEventCount);
		Assert.ThrowsAny<Exception>(() => publicRepo.GetById<TestWoftamAggregate>(aggregate.Id));
	}

	[Fact]
	public async Task subscribe_to_stream_delivers_new_events_in_a_partition() {
		using var conn = Connect(await PortAsync(), Prefix);
		var stream = _namer.GenerateForAggregate(typeof(TestAggregate), Guid.NewGuid());

		long count = 0;
		long lastNumber = -1;
		using var sub = conn.SubscribeToStream(stream,
			evt => {
				Interlocked.Increment(ref count);
				Interlocked.Exchange(ref lastNumber, ((PartitionTestEvent)_serializer.Deserialize(evt)).Number);
			});

		Append(conn, stream, 1);
		AssertEx.IsOrBecomesTrue(() => Interlocked.Read(ref count) == 1);
		AssertEx.IsOrBecomesTrue(() => Interlocked.Read(ref lastNumber) == 1);

		Append(conn, stream, 2);
		AssertEx.IsOrBecomesTrue(() => Interlocked.Read(ref count) == 2);
		AssertEx.IsOrBecomesTrue(() => Interlocked.Read(ref lastNumber) == 2);
	}

	[Fact]
	public async Task subscribe_to_category_resolves_source_events_in_a_partition() {
		using var conn = Connect(await PortAsync(), Prefix);
		var category = _namer.GenerateForCategory(typeof(TestAggregate)); // $ce-rdtenant.testAggregate
		var stream = _namer.GenerateForAggregate(typeof(TestAggregate), Guid.NewGuid());

		long count = 0;
		string? deliveredStream = null;
		using var sub = conn.SubscribeToStream(category,
			evt => {
				Interlocked.Increment(ref count);
				deliveredStream = evt.EventStreamId;
			});

		Append(conn, stream, 7);

		AssertEx.IsOrBecomesTrue(() => Interlocked.Read(ref count) >= 1);
		// The resolved source event's stream id is reconstructed with the partition prefix the client wrote.
		Assert.Equal(stream, deliveredStream);
	}

	[Fact]
	public async Task wrong_expected_version_is_enforced_in_a_partition() {
		using var conn = Connect(await PortAsync(), Prefix);
		var stream = _namer.GenerateForAggregate(typeof(TestAggregate), Guid.NewGuid());

		conn.AppendToStream(stream, ExpectedVersion.NoStream, null,
			_serializer.Serialize(new PartitionTestEvent(0)));

		Assert.Throws<WrongExpectedVersionException>(() =>
			conn.AppendToStream(stream, ExpectedVersion.NoStream, null,
				_serializer.Serialize(new PartitionTestEvent(1))));
	}
}
