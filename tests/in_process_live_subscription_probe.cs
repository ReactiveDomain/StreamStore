using System.Threading.Channels;
using Google.Protobuf;
using Grpc.Core;
using Microsoft.Extensions.Internal;
using Microsoft.Extensions.Logging.Abstractions;
using PowerModels.Persistence.Streams;

namespace PowerModels.Persistence;

/// <summary>
/// Diagnostic probe (not a product test). Drives the <c>Streams</c> gRPC service IN-PROCESS,
/// bypassing Kestrel/HTTP2/KurrentDBClient, to determine whether the live-subscription bug
/// lives in the server subscription logic (wake/loop) or in the gRPC transport layer.
///
/// Scenario: subscribe to $all from End, then append an event AFTER the subscription is
/// caught up, and check whether that event is pushed to the subscription's response stream.
/// </summary>
[Trait("Category", "Diagnostic")]
public class in_process_live_subscription_probe : IDisposable {
	private readonly FileInfo _file = new(Path.GetTempFileName());
	private readonly Grpc.Streams _streams;

	public in_process_live_subscription_probe() =>
		_streams = new Grpc.Streams(_file, new SystemClock(), NullLogger<Grpc.Streams>.Instance);

	[Fact]
	public async Task live_event_appended_after_subscribe_is_delivered() {
		var writer = new RecordingServerStreamWriter<ReadResp>();
		using var subscriptionCts = new CancellationTokenSource();
		var readCtx = new FakeServerCallContext(subscriptionCts.Token);

		var subscribeReq = new ReadReq {
			Options = new ReadReq.Types.Options {
				All = new ReadReq.Types.Options.Types.AllOptions { End = new Empty() },
				Subscription = new ReadReq.Types.Options.Types.SubscriptionOptions(),
				ReadDirection = ReadReq.Types.Options.Types.ReadDirection.Forwards,
				NoFilter = new Empty(),
				UuidOption = new ReadReq.Types.Options.Types.UUIDOption { Structured = new Empty() }
			}
		};

		// Start the subscription server-stream in the background.
		var readTask = _streams.Read(subscribeReq, writer, readCtx);

		// Wait until the subscription has caught up (i.e., it is now parked waiting for live events).
		var caughtUp = await WaitFor(writer.Items, r => r.ContentCase == ReadResp.ContentOneofCase.CaughtUp,
			TimeSpan.FromSeconds(5));

		// Surface any server-side failure that prevented catch-up.
		if (!caughtUp && readTask.IsFaulted) {
			throw new Exception("Read (subscription) faulted during catch-up", readTask.Exception);
		}

		Assert.True(caughtUp,
			$"subscription never reported CaughtUp. readTask status={readTask.Status}. " +
			$"received: [{string.Join(", ", DrainSeen(writer.Items))}]");

		// Append an event AFTER the subscription is established/caught up.
		await AppendOneEvent("stream-live-1");

		// Did the subscription deliver the live event?
		var delivered = await WaitFor(writer.Items, r => r.ContentCase == ReadResp.ContentOneofCase.Event,
			TimeSpan.FromSeconds(3));

		subscriptionCts.Cancel();
		await SwallowCancellation(readTask);

		Assert.True(delivered, "live event appended after subscribe was NOT delivered to the subscription");
	}

	private async Task AppendOneEvent(string stream) {
		var messages = new[] {
			new AppendReq {
				Options = new AppendReq.Types.Options {
					StreamIdentifier = new StreamIdentifier { StreamName = ByteString.CopyFromUtf8(stream) },
					NoStream = new Empty()
				}
			},
			new AppendReq {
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
			}
		};

		await _streams.Append(new ListAsyncStreamReader<AppendReq>(messages),
			new FakeServerCallContext(CancellationToken.None));
	}

	private static async Task<bool> WaitFor(Channel<ReadResp> channel, Func<ReadResp, bool> predicate,
		TimeSpan timeout) {
		using var cts = new CancellationTokenSource(timeout);
		try {
			while (await channel.Reader.WaitToReadAsync(cts.Token)) {
				while (channel.Reader.TryRead(out var item)) {
					if (predicate(item)) {
						return true;
					}
				}
			}
		} catch (OperationCanceledException) {
			// timed out
		}

		return false;
	}

	private static IEnumerable<string> DrainSeen(Channel<ReadResp> channel) {
		var seen = new List<string>();
		while (channel.Reader.TryRead(out var item)) {
			seen.Add(item.ContentCase.ToString());
		}

		return seen;
	}

	private static async Task SwallowCancellation(Task task) {
		try {
			await task;
		} catch (OperationCanceledException) {
			// expected on subscription cancellation
		} catch (Exception) {
			// diagnostic test; ignore teardown errors
		}
	}

	public void Dispose() {
		_streams.Dispose();
		SqliteConnectionPoolCleanup();
		try { _file.Delete(); } catch { /* best effort */ }
		try { File.Delete(_file.FullName + "-wal"); } catch { /* best effort */ }
		try { File.Delete(_file.FullName + "-shm"); } catch { /* best effort */ }
	}

	private static void SqliteConnectionPoolCleanup() => Microsoft.Data.Sqlite.SqliteConnection.ClearAllPools();
}

file sealed class ListAsyncStreamReader<T>(IEnumerable<T> items) : IAsyncStreamReader<T> {
	private readonly IEnumerator<T> _enumerator = items.GetEnumerator();
	public T Current => _enumerator.Current;
	public Task<bool> MoveNext(CancellationToken cancellationToken) => Task.FromResult(_enumerator.MoveNext());
}

file sealed class RecordingServerStreamWriter<T> : IServerStreamWriter<T> {
	public Channel<T> Items { get; } = Channel.CreateUnbounded<T>();
	public WriteOptions? WriteOptions { get; set; }

	public Task WriteAsync(T message) {
		Items.Writer.TryWrite(message);
		return Task.CompletedTask;
	}

	public Task WriteAsync(T message, CancellationToken cancellationToken) {
		cancellationToken.ThrowIfCancellationRequested();
		Items.Writer.TryWrite(message);
		return Task.CompletedTask;
	}
}

file sealed class FakeServerCallContext(CancellationToken cancellationToken) : ServerCallContext {
	protected override string MethodCore => string.Empty;
	protected override string HostCore => string.Empty;
	protected override string PeerCore => string.Empty;
	protected override DateTime DeadlineCore => DateTime.MaxValue;
	protected override Metadata RequestHeadersCore { get; } = new();
	protected override CancellationToken CancellationTokenCore => cancellationToken;
	protected override Metadata ResponseTrailersCore { get; } = new();
	protected override Status StatusCore { get; set; }
	protected override WriteOptions? WriteOptionsCore { get; set; }
	protected override AuthContext AuthContextCore { get; } = new(string.Empty, new());

	protected override ContextPropagationToken CreatePropagationTokenCore(ContextPropagationOptions? options) =>
		throw new NotSupportedException();

	protected override Task WriteResponseHeadersAsyncCore(Metadata responseHeaders) => Task.CompletedTask;
}
