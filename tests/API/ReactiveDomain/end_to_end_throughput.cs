using System.Diagnostics;
using ReactiveDomain.StreamStore.Testing;
using ReactiveDomain;
using ReactiveDomain.Foundation;
using ReactiveDomain.Testing;
using Xunit;
using Xunit.Abstractions;
using EventDataRD = ReactiveDomain.EventData;

namespace ReactiveDomain.StreamStore.Tests;

// End-to-end mixed-workload throughput: the full path a client sees — ESDB gRPC client -> Kestrel ->
// Grpc.Streams -> storage -> back. 4 concurrent writers (batches of 65) and 8 concurrent readers run at the
// same time; events are sized at 15x a serialized woftam event; >= 10k events are pushed through. Metric is
// events/sec end to end (write, read, and combined). Backend is the shell's StorageTarget.
// Excluded from normal runs; invoke with --filter "Category=Benchmark".
[Trait("Category", "Benchmark")]
[Collection(WebDbCollection.Name)]
public sealed class end_to_end_throughput {
	private const int Writers = 4;
	private const int Readers = 8;
	private const int BatchSize = 65;
	private const int EventsPerWriter = 2_500; // Writers * EventsPerWriter = 10,000 written end-to-end
	private const int SeedEvents = 1_000; // read-target stream the readers stream back

	private readonly IStreamStoreConnection _conn;
	private readonly ITestOutputHelper _out;
	private readonly string _logFile = Path.Combine(Path.GetTempPath(), "ss-bench-e2e.txt");

	public end_to_end_throughput(ITestOutputHelper output, WebDbConnectionFixture fixture) {
		_out = output;
		_conn = fixture.Connection;
		File.WriteAllText(_logFile, "");
	}

	private void Log(string line) {
		_out.WriteLine(line);
		File.AppendAllText(_logFile, line + Environment.NewLine);
	}

	// Clean single-writer write-throughput sweep across batch sizes, through the full gRPC pipeline (no
	// read contention) — directly comparable to the in-process storage sweep, isolating gRPC overhead.
	[Fact]
	public void write_sweep() {
		var sweepLog = Path.Combine(Path.GetTempPath(), "ss-bench-sweep.txt");
		File.WriteAllText(sweepLog, "");

		void SweepLog(string line) {
			_out.WriteLine(line);
			File.AppendAllText(sweepLog, line + Environment.NewLine);
		}

		var serializer = new JsonMessageSerializer();
		var aggregate = new TestWoftamAggregate(Guid.NewGuid());
		aggregate.ProduceEvents(1);
		var woftamEvent = ((IEventSource)aggregate).TakeEvents().Cast<object>().Last();
		var woftamSize = serializer.Serialize(woftamEvent).Data.Length;
		var payload = new byte[15 * woftamSize];
		Random.Shared.NextBytes(payload);

		EventDataRD[] Batch(int n) {
			var batch = new EventDataRD[n];
			for (var i = 0; i < n; i++) {
				batch[i] = new EventDataRD(Guid.NewGuid(), "BenchEvent", false, payload, Array.Empty<byte>());
			}

			return batch;
		}

		SweepLog($"=== backend: {StorageTarget.Backend} (single writer, through gRPC, {15 * woftamSize} B events) ===");
		foreach (var (batchSize, totalEvents) in new[] { (1, 4_000), (10, 20_000), (50, 50_000), (100, 50_000), (1_000, 50_000) }) {
			var stream = $"sweep-{batchSize}-{Guid.NewGuid():N}";
			var batches = totalEvents / batchSize;
			var sw = Stopwatch.StartNew();
			for (var b = 0; b < batches; b++) {
				_conn.AppendToStream(stream, ExpectedVersion.Any, null, Batch(batchSize));
			}

			sw.Stop();
			var sec = sw.Elapsed.TotalSeconds;
			SweepLog(
				$"WRITE gRPC batch={batchSize,5}: {totalEvents / sec,12:N0} events/s   {batches / sec,9:N0} appends/s   ({totalEvents:N0} in {sec:N2}s)");
		}
	}

	[Fact]
	public async Task mixed_workload() {
		// Event payload = 15x a real serialized woftam event.
		var serializer = new JsonMessageSerializer();
		var aggregate = new TestWoftamAggregate(Guid.NewGuid());
		aggregate.ProduceEvents(1);
		var woftamEvent = ((IEventSource)aggregate).TakeEvents().Cast<object>().Last();
		var woftamSize = serializer.Serialize(woftamEvent).Data.Length;
		var eventSize = 15 * woftamSize;
		var payload = new byte[eventSize];
		Random.Shared.NextBytes(payload);

		EventDataRD[] Batch(int n) {
			var batch = new EventDataRD[n];
			for (var i = 0; i < n; i++) {
				batch[i] = new EventDataRD(Guid.NewGuid(), "BenchEvent", false, payload, Array.Empty<byte>());
			}

			return batch;
		}

		// Seed a stream for the readers.
		var seedStream = $"e2e-seed-{Guid.NewGuid():N}";
		for (var i = 0; i < SeedEvents; i += BatchSize) {
			_conn.AppendToStream(seedStream, ExpectedVersion.Any, null, Batch(BatchSize));
		}

		long readEvents = 0;
		using var stop = new CancellationTokenSource();

		var readers = Enumerable.Range(0, Readers).Select(_ => Task.Run(() => {
			while (!stop.IsCancellationRequested) {
				var slice = _conn.ReadStreamForward(seedStream, 0, SeedEvents);
				Interlocked.Add(ref readEvents, slice.Events.Length);
			}
		})).ToArray();

		var sw = Stopwatch.StartNew();
		var writers = Enumerable.Range(0, Writers).Select(w => Task.Run(() => {
			var stream = $"e2e-w{w}-{Guid.NewGuid():N}";
			for (var n = 0; n < EventsPerWriter; n += BatchSize) {
				_conn.AppendToStream(stream, ExpectedVersion.Any, null, Batch(BatchSize));
			}
		})).ToArray();

		await Task.WhenAll(writers);
		sw.Stop();
		await stop.CancelAsync();
		await Task.WhenAll(readers);

		var s = sw.Elapsed.TotalSeconds;
		// Each writer rounds up to a whole number of batches, so report the actual count written.
		var batchesPerWriter = (EventsPerWriter + BatchSize - 1) / BatchSize;
		long written = (long)Writers * batchesPerWriter * BatchSize;
		var read = Interlocked.Read(ref readEvents);
		Log($"=== backend: {StorageTarget.Backend} ===");
		Log($"woftam event = {woftamSize} B; bench event = 15x = {eventSize} B");
		Log($"{Writers} writers x{BatchSize}-batch + {Readers} readers concurrent, {s:N2}s");
		Log($"WRITE end-to-end: {written / s,12:N0} events/s   ({written:N0} events)");
		Log($"READ  end-to-end: {read / s,12:N0} events/s   ({read:N0} events)");
		Log($"TOTAL end-to-end: {(written + read) / s,12:N0} events/s   ({written + read:N0} events)");
	}
}
