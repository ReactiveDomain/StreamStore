using System.Diagnostics;
using KurrentDB.Client;

// Mixed-workload throughput client for a remote StreamStore gRPC host (the minimal StreamStore.Host).
// Matches the in-repo e2e benchmark: N concurrent writers (batches of B) + M concurrent readers, fixed
// event size, >= the requested events pushed through. Reports write/read/combined events/sec.
//
// Env (all optional):
//   TARGET       esdb connection string (default esdb://localhost:8080?tls=false)
//   BATCH        events per append            (default 65)
//   EVENT_SIZE   bytes per event             (default 1440 = 15x a 96 B woftam event)
//   WRITERS      concurrent writers          (default 4)
//   READERS      concurrent readers          (default 8)
//   PER_WRITER   events per writer           (default 2500 -> 10,000 total)
//   SEED         read-target stream size     (default 1000)

static int Env(string name, int fallback) =>
	int.TryParse(Environment.GetEnvironmentVariable(name), out var v) ? v : fallback;

// IPv4 (127.0.0.1), not localhost: on Docker Desktop/Windows, localhost resolves to ::1 first and can
// hit a stale WSL port-relay after a container teardown/recreate, hanging the gRPC handshake.
var target = Environment.GetEnvironmentVariable("TARGET") ?? "esdb://127.0.0.1:8080?tls=false";
var batch = Env("BATCH", 65);
var eventSize = Env("EVENT_SIZE", 1440);
var writers = Env("WRITERS", 4);
var readers = Env("READERS", 8);
var perWriter = Env("PER_WRITER", 2500);
var seed = Env("SEED", 1000);

var settings = KurrentDBClientSettings.Create(target);
settings.DefaultDeadline = TimeSpan.FromMinutes(2);
await using var client = new KurrentDBClient(settings);

var payload = new byte[eventSize];
Random.Shared.NextBytes(payload);

IEnumerable<EventData> Events(int n) =>
	Enumerable.Range(0, n).Select(_ =>
		new EventData(Uuid.NewUuid(), "BenchEvent", payload, contentType: "application/octet-stream"));

// Seed a stream for the readers.
var seedStream = $"seed-{Guid.NewGuid():N}";
for (var i = 0; i < seed; i += batch) {
	await client.AppendToStreamAsync(seedStream, StreamState.Any, Events(batch));
}

long readEvents = 0;
using var stop = new CancellationTokenSource();

var readerTasks = Enumerable.Range(0, readers).Select(_ => Task.Run(async () => {
	while (!stop.IsCancellationRequested) {
		var n = 0;
		await foreach (var _ in client.ReadStreamAsync(Direction.Forwards, seedStream, StreamPosition.Start, seed)) {
			n++;
		}

		Interlocked.Add(ref readEvents, n);
	}
})).ToArray();

var sw = Stopwatch.StartNew();
var writerTasks = Enumerable.Range(0, writers).Select(w => Task.Run(async () => {
	var stream = $"w{w}-{Guid.NewGuid():N}";
	for (var n = 0; n < perWriter; n += batch) {
		await client.AppendToStreamAsync(stream, StreamState.Any, Events(batch));
	}
})).ToArray();

await Task.WhenAll(writerTasks);
sw.Stop();
await stop.CancelAsync();
await Task.WhenAll(readerTasks);

var s = sw.Elapsed.TotalSeconds;
long written = (long)writers * ((perWriter + batch - 1) / batch) * batch;
var read = Interlocked.Read(ref readEvents);
Console.WriteLine($"target={target}");
Console.WriteLine($"{writers} writers x{batch}-batch + {readers} readers, {eventSize} B events, {s:N2}s");
Console.WriteLine($"WRITE: {written / s,12:N0} events/s   ({written:N0} events)");
Console.WriteLine($"READ : {read / s,12:N0} events/s   ({read:N0} events)");
Console.WriteLine($"TOTAL: {(written + read) / s,12:N0} events/s   ({written + read:N0} events)");
