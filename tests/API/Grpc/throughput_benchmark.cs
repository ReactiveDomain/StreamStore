using System.Diagnostics;
using ReactiveDomain.StreamStore.Testing;
using Xunit.Abstractions;

namespace ReactiveDomain.StreamStore;

// Storage-layer throughput for the configured backend (StorageTarget), driven in-process through
// Grpc.Streams so there is no gRPC/Kestrel/network overhead — that cost is identical for both backends,
// so excluding it isolates the SQLite-vs-Postgres comparison. Append is the single-writer write loop;
// reads use the pooled read path. Excluded from normal runs; invoke with --filter "Category=Benchmark".
[Trait("Category", "Benchmark")]
public sealed class throughput_benchmark : IDisposable {
	private const long Any = -2;
	private readonly InProcessStreamsHarness _harness = new();
	private readonly ITestOutputHelper _out;

	// Globally-monotonic event-id allocator. A label is the event id; events share the $et-<type> index
	// stream, so an id reused across streams of the same type collides — every label must be unique.
	private int _label;

	private readonly string _logFile =
		Path.Combine(Path.GetTempPath(), $"ss-bench-{StorageTarget.Backend}.txt");

	public throughput_benchmark(ITestOutputHelper output) {
		_out = output;
		File.WriteAllText(_logFile, "");
	}

	private void Log(string line) {
		_out.WriteLine(line);
		File.AppendAllText(_logFile, line + Environment.NewLine);
	}

	private int[] NextLabels(int n) {
		var end = Interlocked.Add(ref _label, n);
		var labels = new int[n];
		for (var i = 0; i < n; i++) {
			labels[i] = end - n + i;
		}

		return labels;
	}

	[Fact]
	public async Task measure() {
		Log($"=== backend: {StorageTarget.Backend} ===");

		// Warm up (JIT, connection/pool, write loop, schema).
		await _harness.AppendAsync("warmup", Any, NextLabels(200));
		Log("warmup done");

		// ---- WRITE throughput at several batch sizes (events per append = per transaction) ----
		await WriteScenario(batchSize: 1, totalEvents: 1_000);
		await WriteScenario(batchSize: 100, totalEvents: 20_000);
		await WriteScenario(batchSize: 1_000, totalEvents: 50_000);

		// ---- WRITE under concurrent producers (still one write loop; shows queueing, not scaling) ----
		await ConcurrentWriteScenario(producers: 4, batchSize: 100, eventsPerProducer: 10_000);

		// ---- READ throughput: one stream of N events, 1 reader then concurrent readers ----
		const string readStream = "read-bench";
		const int readCount = 50_000;
		await FillStream(readStream, readCount, batchSize: 1_000);
		await ReadScenario(readStream, readCount, readers: 1);
		await ReadScenario(readStream, readCount, readers: 8);
	}

	private async Task WriteScenario(int batchSize, int totalEvents) {
		var stream = $"w-{batchSize}";
		var batches = totalEvents / batchSize;
		var sw = Stopwatch.StartNew();
		for (var b = 0; b < batches; b++) {
			await _harness.AppendAsync(stream, Any, NextLabels(batchSize));
		}

		sw.Stop();
		var s = sw.Elapsed.TotalSeconds;
		Log(
			$"WRITE batch={batchSize,5}: {totalEvents / s,12:N0} events/s   {batches / s,10:N0} appends/s   ({totalEvents:N0} in {s:N2}s)");
	}

	private async Task ConcurrentWriteScenario(int producers, int batchSize, int eventsPerProducer) {
		var total = producers * eventsPerProducer;
		var sw = Stopwatch.StartNew();
		var tasks = Enumerable.Range(0, producers).Select(async p => {
			var stream = $"cw-{p}";
			var batches = eventsPerProducer / batchSize;
			for (var b = 0; b < batches; b++) {
				await _harness.AppendAsync(stream, Any, NextLabels(batchSize));
			}
		});
		await Task.WhenAll(tasks);
		sw.Stop();
		var s = sw.Elapsed.TotalSeconds;
		Log(
			$"WRITE {producers} producers batch={batchSize}: {total / s,12:N0} events/s   ({total:N0} in {s:N2}s)");
	}

	private async Task FillStream(string stream, int count, int batchSize) {
		for (var written = 0; written < count; written += batchSize) {
			var n = Math.Min(batchSize, count - written);
			await _harness.AppendAsync(stream, Any, NextLabels(n));
		}
	}

	private async Task ReadScenario(string stream, int expected, int readers) {
		var sw = Stopwatch.StartNew();
		var tasks = Enumerable.Range(0, readers).Select(async _ => {
			var events = await _harness.ReadStreamAsync(stream);
			return events.Count;
		});
		var counts = await Task.WhenAll(tasks);
		sw.Stop();
		var s = sw.Elapsed.TotalSeconds;
		var totalRead = counts.Sum();
		Log(
			$"READ  {readers} reader(s): {totalRead / s,12:N0} events/s   ({totalRead:N0} rows in {s:N2}s, {expected:N0}/reader)");
	}

	public void Dispose() => _harness.Dispose();
}
