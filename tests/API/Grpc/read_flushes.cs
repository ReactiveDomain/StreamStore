using Google.Protobuf;
using Grpc.Core;
using KurrentDB.Client;
using ReactiveDomain.StreamStore.Streams;

namespace ReactiveDomain.StreamStore;

public class read_flushes : IDisposable {
	private const string Stream = "flushed";
	private readonly InProcessStreamsHarness _harness = new();

	[Theory]
	[InlineData(ReadReq.Types.Options.Types.ReadDirection.Forwards)]
	[InlineData(ReadReq.Types.Options.Types.ReadDirection.Backwards)]
	public async Task small_events_are_flushed_in_groups(ReadReq.Types.Options.Types.ReadDirection direction) {
		await Append(events: 100, size: 10);

		var writer = new FlushRecordingWriter();
		await Read(writer, options => {
			options.Count = 100;
			options.ReadDirection = direction;
		});

		Assert.True(writer.Events >= 100, $"only {writer.Events} events were read");
		Assert.InRange(writer.Flushes, 3, 4);
		Assert.InRange(writer.MostUnflushedResponses, 2, 32);
	}

	[Fact]
	public async Task large_events_are_flushed_before_a_group_is_full() {
		const int size = 40 * 1024;
		await Append(events: 20, size);

		var writer = new FlushRecordingWriter();
		await Read(writer, options => options.Count = 20);

		Assert.Equal(20, writer.Events);
		Assert.InRange(writer.MostUnflushedBytes, 1, 64 * 1024);
	}

	[Fact]
	public async Task every_event_of_a_filtered_read_is_flushed() {
		await Append(events: 40, size: 10);

		var writer = new FlushRecordingWriter();
		await Read(writer, options => {
			options.All = new() { Start = new() };
			options.Count = 1000;
			options.Filter = new() { EventType = new() { Prefix = { "test-event" } }, Max = 32 };
		});

		Assert.Equal(40, writer.Events);
		Assert.Equal(0, writer.MostUnflushedResponses);
	}

	[Fact]
	public async Task every_event_of_a_subscription_is_flushed() {
		await Append(events: 40, size: 10);
		using var stop = new CancellationTokenSource(TimeSpan.FromSeconds(30));

		var writer = new FlushRecordingWriter(stopAfterEvents: 40, stop);
		try {
			await Read(writer, options => options.Subscription = new(), stop.Token);
		} catch (OperationCanceledException) { }

		Assert.Equal(40, writer.Events);
		Assert.Equal(0, writer.MostUnflushedResponses);
	}

	private async Task Append(int events, int size) {
		var requests = new List<AppendReq> {
			new() { Options = new() { StreamIdentifier = Identifier(), NoStream = new() } }
		};
		requests.AddRange(Enumerable.Range(1, events).Select(id => new AppendReq {
			ProposedMessage = new() {
				Id = new() { Structured = new() { MostSignificantBits = id, LeastSignificantBits = id } },
				Data = ByteString.CopyFrom(new byte[size]),
				Metadata = {
					{ Constants.Metadata.Type, "test-event" },
					{ Constants.Metadata.ContentType, Constants.Metadata.ContentTypes.ApplicationOctetStream }
				}
			}
		}));

		var response = await _harness.Streams.Append(new ListAsyncStreamReader<AppendReq>(requests),
			new FakeServerCallContext(CancellationToken.None));
		Assert.Equal(AppendResp.ResultOneofCase.Success, response.ResultCase);
	}

	private Task Read(FlushRecordingWriter writer, Action<ReadReq.Types.Options> configure,
		CancellationToken ct = default) {
		var options = new ReadReq.Types.Options {
			Stream = new() { StreamIdentifier = Identifier(), Start = new() },
			NoFilter = new(),
			UuidOption = new() { Structured = new() }
		};
		configure(options);
		if (options.ReadDirection == ReadReq.Types.Options.Types.ReadDirection.Backwards) {
			options.Stream.End = new();
		}

		return _harness.Streams.Read(new ReadReq { Options = options }, writer, new FakeServerCallContext(ct));
	}

	private static StreamIdentifier Identifier() => new() { StreamName = ByteString.CopyFromUtf8(Stream) };

	public void Dispose() => _harness.Dispose();

	private sealed class FlushRecordingWriter(int stopAfterEvents = int.MaxValue, CancellationTokenSource? stop = null)
		: IServerStreamWriter<ReadResp> {
		private int _unflushedResponses;
		private int _unflushedBytes;

		public WriteOptions? WriteOptions { get; set; }
		public int Events { get; private set; }
		public int Flushes { get; private set; }
		public int MostUnflushedResponses { get; private set; }
		public int MostUnflushedBytes { get; private set; }

		public Task WriteAsync(ReadResp message) {
			if (message.ContentCase == ReadResp.ContentOneofCase.Event) {
				Events++;
			}

			if (WriteOptions?.Flags.HasFlag(WriteFlags.BufferHint) == true) {
				MostUnflushedResponses = Math.Max(MostUnflushedResponses, ++_unflushedResponses);
				MostUnflushedBytes = Math.Max(MostUnflushedBytes, _unflushedBytes += message.CalculateSize());
			} else {
				Flushes++;
				_unflushedResponses = 0;
				_unflushedBytes = 0;
			}

			if (Events >= stopAfterEvents) {
				stop?.Cancel();
			}

			return Task.CompletedTask;
		}

		public Task WriteAsync(ReadResp message, CancellationToken cancellationToken) => WriteAsync(message);
	}
}
