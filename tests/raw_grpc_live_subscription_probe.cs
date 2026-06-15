using System.Net.Security;
using System.Threading.Channels;
using Google.Protobuf;
using Grpc.Core;
using Grpc.Net.Client;
using Microsoft.AspNetCore.Builder;
using Microsoft.AspNetCore.Hosting;
using Microsoft.AspNetCore.Hosting.Server;
using Microsoft.AspNetCore.Hosting.Server.Features;
using Microsoft.AspNetCore.Server.Kestrel.Core;
using Microsoft.Extensions.DependencyInjection;
using Microsoft.Extensions.Hosting;
using Microsoft.Extensions.Internal;
using Microsoft.Extensions.Logging;
using PowerModels.Persistence.Streams;

namespace PowerModels.Persistence;

/// <summary>
/// Diagnostic probe (not a product test). Hosts the real <c>Streams</c> gRPC service on a real
/// Kestrel HTTP/2 server and consumes it with a BARE low-level gRPC client (no KurrentDBClient,
/// no position tracking/filtering). It subscribes to $all from End, appends an event after the
/// subscription is caught up, and checks whether a <c>ReadResp.Event</c> actually reaches the wire.
///
/// This isolates "does the live event reach the client over gRPC?" from "does KurrentDBClient
/// decide to surface it?".
/// </summary>
[Trait("Category", "Diagnostic")]
public class raw_grpc_live_subscription_probe {
	private readonly ITestOutputHelper _output;

	public raw_grpc_live_subscription_probe(ITestOutputHelper output) => _output = output;

	private const string ServiceName = "event_store.client.streams.Streams";

	private static readonly Method<ReadReq, ReadResp> ReadMethod = new(
		MethodType.ServerStreaming, ServiceName, "Read",
		Marshallers.Create(m => m.ToByteArray(), ReadReq.Parser.ParseFrom),
		Marshallers.Create(m => m.ToByteArray(), ReadResp.Parser.ParseFrom));

	private static readonly Method<AppendReq, AppendResp> AppendMethod = new(
		MethodType.ClientStreaming, ServiceName, "Append",
		Marshallers.Create(m => m.ToByteArray(), AppendReq.Parser.ParseFrom),
		Marshallers.Create(m => m.ToByteArray(), AppendResp.Parser.ParseFrom));

	[Fact]
	public async Task live_event_appended_after_subscribe_reaches_the_wire() {
		await using var server = await TestGrpcServer.Start();

		using var handler = new SocketsHttpHandler {
			SslOptions = new SslClientAuthenticationOptions {
				RemoteCertificateValidationCallback = (_, _, _, _) => true
			}
		};
		using var channel = GrpcChannel.ForAddress(server.Address, new GrpcChannelOptions { HttpHandler = handler });
		var invoker = channel.CreateCallInvoker();

		using var cts = new CancellationTokenSource(TimeSpan.FromSeconds(15));

		var subscribeReq = new ReadReq {
			Options = new ReadReq.Types.Options {
				All = new ReadReq.Types.Options.Types.AllOptions { End = new Empty() },
				Subscription = new ReadReq.Types.Options.Types.SubscriptionOptions(),
				ReadDirection = ReadReq.Types.Options.Types.ReadDirection.Forwards,
				NoFilter = new Empty(),
				UuidOption = new ReadReq.Types.Options.Types.UUIDOption { Structured = new Empty() }
			}
		};

		using var call = invoker.AsyncServerStreamingCall(ReadMethod, null,
			new CallOptions(cancellationToken: cts.Token), subscribeReq);

		// Pump the server-stream into a channel.
		var responses = Channel.CreateUnbounded<ReadResp>();
		var pump = Task.Run(async () => {
			try {
				await foreach (var resp in call.ResponseStream.ReadAllAsync(cts.Token)) {
					responses.Writer.TryWrite(resp);
				}
			} catch (Exception ex) {
				responses.Writer.TryComplete(ex);
				return;
			}

			responses.Writer.TryComplete();
		});

		var caughtUp = await WaitFor(responses, r => r.ContentCase == ReadResp.ContentOneofCase.CaughtUp,
			TimeSpan.FromSeconds(8));

		if (!caughtUp) {
			// Surface any wire/RPC failure that completed the stream early.
			try {
				await responses.Reader.Completion;
			} catch (Exception ex) {
				throw new Exception("Read server-stream faulted before CaughtUp", ex);
			}
		}

		Assert.True(caughtUp, "subscription never reported CaughtUp over the wire");

		// Append a live event via the raw client.
		await AppendOneEvent(invoker, "stream-live-1");

		var (sawEvent, evt) = await CaptureFirst(responses, r => r.ContentCase == ReadResp.ContentOneofCase.Event,
			TimeSpan.FromSeconds(5));

		await cts.CancelAsync();
		await SwallowCancellation(pump);

		Assert.True(sawEvent, "live event appended after subscribe did NOT reach the wire");

		var readEvent = evt!.Event;
		var recorded = readEvent.Event;
		_output.WriteLine($"WIRE EVENT: outer.CommitPosition={readEvent.CommitPosition} " +
		                  $"positionCase={readEvent.PositionCase} " +
		                  $"recorded.CommitPosition={recorded.CommitPosition} " +
		                  $"recorded.PreparePosition={recorded.PreparePosition} " +
		                  $"recorded.StreamRevision={recorded.StreamRevision} " +
		                  $"stream={recorded.StreamIdentifier.StreamName.ToStringUtf8()}");
	}

	private async Task AppendOneEvent(CallInvoker invoker, string stream) {
		using var append = invoker.AsyncClientStreamingCall(AppendMethod, null, new CallOptions());

		await append.RequestStream.WriteAsync(new AppendReq {
			Options = new AppendReq.Types.Options {
				StreamIdentifier = new StreamIdentifier { StreamName = ByteString.CopyFromUtf8(stream) },
				NoStream = new Empty()
			}
		});

		await append.RequestStream.WriteAsync(new AppendReq {
			ProposedMessage = new AppendReq.Types.ProposedMessage {
				Id = new UUID {
					Structured = new UUID.Types.Structured { MostSignificantBits = 1, LeastSignificantBits = 2 }
				},
				Data = ByteString.CopyFromUtf8("{\"x\":1}"),
				CustomMetadata = ByteString.Empty,
				Metadata = {
					{ Constants.Metadata.Type, "test-type" },
					{ Constants.Metadata.ContentType, "application/json" }
				}
			}
		});

		await append.RequestStream.CompleteAsync();
		_ = await append.ResponseAsync;
	}

	private static async Task<bool> WaitFor(Channel<ReadResp> channel, Func<ReadResp, bool> predicate,
		TimeSpan timeout) {
		var (found, _) = await CaptureFirst(channel, predicate, timeout);
		return found;
	}

	private static async Task<(bool found, ReadResp? item)> CaptureFirst(Channel<ReadResp> channel,
		Func<ReadResp, bool> predicate, TimeSpan timeout) {
		using var cts = new CancellationTokenSource(timeout);
		try {
			while (await channel.Reader.WaitToReadAsync(cts.Token)) {
				while (channel.Reader.TryRead(out var item)) {
					if (predicate(item)) {
						return (true, item);
					}
				}
			}
		} catch (OperationCanceledException) {
			// timed out
		} catch (Exception) {
			// stream faulted/completed
		}

		return (false, null);
	}

	private static async Task SwallowCancellation(Task task) {
		try {
			await task;
		} catch (Exception) {
			// diagnostic teardown
		}
	}

	private sealed class TestGrpcServer : IAsyncDisposable {
		private readonly WebApplication _app;
		public string Address { get; }

		private TestGrpcServer(WebApplication app, string address) {
			_app = app;
			Address = address;
		}

		public static async Task<TestGrpcServer> Start() {
			var builder = WebApplication.CreateBuilder();
			builder.Logging.ClearProviders();
			builder.WebHost.ConfigureKestrel(kestrel => kestrel.ListenAnyIP(0, listen => {
				listen.UseHttps();
				listen.Protocols = HttpProtocols.Http2;
			}));
			builder.Services.AddGrpc();
			builder.Services.AddSingleton(sp => new Grpc.Streams(new FileInfo(Path.GetTempFileName()),
				new SystemClock(), sp.GetRequiredService<ILogger<Grpc.Streams>>()));

			var app = builder.Build();
			app.MapGrpcService<Grpc.Streams>();
			await app.StartAsync();

			var bound = app.Services.GetRequiredService<IServer>()
				.Features.Get<IServerAddressesFeature>()!
				.Addresses.First();

			// Kestrel binds 0.0.0.0/[::]; connect via localhost.
			var port = new Uri(bound).Port;
			return new TestGrpcServer(app, $"https://localhost:{port}");
		}

		public async ValueTask DisposeAsync() => await _app.DisposeAsync();
	}
}
