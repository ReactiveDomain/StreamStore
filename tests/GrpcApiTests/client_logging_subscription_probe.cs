using System.Diagnostics;
using KurrentDB.Client;
using MartinCostello.Logging.XUnit;
using Microsoft.AspNetCore.Builder;
using Microsoft.AspNetCore.Hosting;
using Microsoft.AspNetCore.Hosting.Server;
using Microsoft.AspNetCore.Hosting.Server.Features;
using Microsoft.AspNetCore.Server.Kestrel.Core;
using Microsoft.Extensions.DependencyInjection;
using Microsoft.Extensions.Hosting;
using Microsoft.Extensions.Internal;
using Microsoft.Extensions.Logging;

namespace PowerModels.Persistence;

/// <summary>
/// Diagnostic probe (not a product test). Reproduces the failing live $all subscription using the
/// real packaged KurrentDBClient, but with the client's OWN logging routed to test output, so we
/// can see whether the packaged client receives/surfaces the live events the server sends.
/// </summary>
[Trait("Category", "Diagnostic")]
public class client_logging_subscription_probe : IAsyncDisposable {
	private readonly ITestOutputHelper _output;
	private readonly WebApplication _app;
	private readonly KurrentDBClient _client;

	public client_logging_subscription_probe(ITestOutputHelper output) {
		_output = output;

		var builder = WebApplication.CreateBuilder();
		builder.Logging.ClearProviders();
		builder.Logging.AddXUnit(output).SetMinimumLevel(LogLevel.Trace)
			.AddFilter("Microsoft", LogLevel.Warning)
			.AddFilter("Grpc", LogLevel.Warning);
		builder.WebHost.ConfigureKestrel(kestrel => kestrel.ListenAnyIP(0, listen => {
			listen.UseHttps();
			listen.Protocols = HttpProtocols.Http2;
		}));
		builder.Services.AddGrpc();
		builder.Services.AddSingleton(sp => new Grpc.Streams(new FileInfo(Path.GetTempFileName()),
			new SystemClock(), sp.GetRequiredService<ILogger<Grpc.Streams>>()));

		_app = builder.Build();
		_app.MapGrpcService<Grpc.Streams>();
		_app.Start();

		var bound = _app.Services.GetRequiredService<IServer>()
			.Features.Get<IServerAddressesFeature>()!
			.Addresses.First();
		var port = new Uri(bound).Port;

		var settings = KurrentDBClientSettings.Create($"esdb://localhost:{port}/?tlsVerifyCert=false");
		settings.DefaultDeadline = Debugger.IsAttached ? null : TimeSpan.FromSeconds(30);
		settings.LoggerFactory = LoggerFactory.Create(b => b
			.AddXUnit(output)
			.SetMinimumLevel(LogLevel.Trace));

		_client = new KurrentDBClient(settings);
	}

	[Fact]
	public async Task packaged_client_live_stream_subscription_from_end() {
		var stream = $"stream-{Guid.NewGuid():N}";
		var appeared = new TaskCompletionSource<ulong>();

		await _client.AppendToStreamAsync(stream, StreamState.NoStream,
			new[] { new EventData(Uuid.NewUuid(), "test-type", "{\"x\":1}"u8.ToArray()) });

		using var subscription = await _client.SubscribeToStreamAsync(stream, FromStream.End,
			(_, e, _) => {
				_output.WriteLine($"stream eventAppeared: {e.OriginalStreamId}@{e.OriginalEventNumber}");
				appeared.TrySetResult(e.OriginalEventNumber);
				return Task.CompletedTask;
			},
			false,
			(_, reason, ex) => _output.WriteLine($"DROPPED: {reason} {ex}"));

		_output.WriteLine("stream subscription confirmed; appending new event");

		await _client.AppendToStreamAsync(stream, StreamState.StreamRevision(0),
			new[] { new EventData(Uuid.NewUuid(), "test-type", "{\"x\":2}"u8.ToArray()) });

		var completed = await Task.WhenAny(appeared.Task, Task.Delay(TimeSpan.FromSeconds(5)));
		_output.WriteLine($"RESULT: stream delivered={(completed == appeared.Task ? (await appeared.Task).ToString() : "NONE")}");
		Assert.True(completed == appeared.Task, "stream live event not surfaced");
	}

	[Fact]
	public async Task packaged_client_live_subscription_with_all_metadata_given() {
		// Replicates the failing fixture's Given(): set $all ACL metadata before subscribing.
		await _client.SetStreamMetadataAsync(SystemStreams.AllStream, StreamState.NoStream,
			new StreamMetadata(acl: new StreamAcl(SystemRoles.All)),
			userCredentials: new UserCredentials("admin", "changeit"));

		await RunLiveSubscription();
	}

	[Fact]
	public Task packaged_client_live_subscription() => RunLiveSubscription();

	private async Task RunLiveSubscription() {
		var appeared = new List<string>();
		var gate = new TaskCompletionSource<bool>();

		using var subscription = await _client.SubscribeToAllAsync(FromAll.End,
			(_, e, _) => {
				if (!SystemStreams.IsSystemStream(e.OriginalStreamId)) {
					appeared.Add(e.OriginalStreamId);
					_output.WriteLine($"eventAppeared: {e.OriginalStreamId} @ {e.OriginalEvent.Position}");
					if (appeared.Count >= 3) {
						gate.TrySetResult(true);
					}
				}

				return Task.CompletedTask;
			},
			false,
			(_, reason, ex) => _output.WriteLine($"DROPPED: {reason} {ex}"));

		_output.WriteLine("subscription confirmed; appending 3 events");

		for (var i = 0; i < 3; i++) {
			await _client.AppendToStreamAsync($"stream-live-{i}", StreamState.NoStream,
				new[] {
					new EventData(Uuid.NewUuid(), "test-type",
						"{\"x\":1}"u8.ToArray())
				});
		}

		_output.WriteLine("appended; waiting up to 5s for delivery");

		var completed = await Task.WhenAny(gate.Task, Task.Delay(TimeSpan.FromSeconds(5)));

		_output.WriteLine("--- one-shot ReadAll(Forwards, Start) after appends ---");
		var readAllCount = 0;
		await foreach (var e in _client.ReadAllAsync(Direction.Forwards, Position.Start)) {
			readAllCount++;
			_output.WriteLine($"readall: {e.OriginalStreamId} @ {e.OriginalEvent.Position}");
		}

		_output.WriteLine($"--- one-shot ReadAll returned {readAllCount} events ---");

		_output.WriteLine($"RESULT: delivered={appeared.Count} streams=[{string.Join(", ", appeared)}]");
		Assert.True(completed == gate.Task, $"only {appeared.Count}/3 live events surfaced by packaged client");
	}

	public async ValueTask DisposeAsync() {
		await _client.DisposeAsync();
		await _app.DisposeAsync();
	}
}
