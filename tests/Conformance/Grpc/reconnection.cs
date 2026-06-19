using Grpc.Core;
using KurrentDB.Client;

namespace PowerModels.Persistence;

// This test stops and restarts its server, then requires the client to detect the drop,
// resubscribe, and redeliver all events within tight (10s) windows. Under the full parallel
// suite those windows get starved by CPU contention, making it flaky. Placing it in a
// non-parallel collection runs it on its own so the timing budget is reliable.
[CollectionDefinition("Sequential", DisableParallelization = true)]
public class SequentialCollection { }

#pragma warning disable CS8981 // The type name only contains lower-cased ascii characters. Such names may become reserved for the language.
[Trait("Category", "PrivateServer")]
[Collection("Sequential")]
public class reconnection : IClassFixture<reconnection.Fixture> {
#pragma warning restore CS8981 // The type name only contains lower-cased ascii characters. Such names may become reserved for the language.
	private readonly Fixture _fixture;

	public reconnection(Fixture fixture) {
		_fixture = fixture;
	}

	[Fact]
	public async Task when_the_connection_is_lost() {
		var streamName = _fixture.GetStreamName();
		var eventCount = 512;
		var tcs = new TaskCompletionSource<object?>();
		var signal = new TaskCompletionSource<object?>();
		var events = new List<ResolvedEvent>();
		var resubscribe = new TaskCompletionSource<StreamSubscription>();

		using var _ = await _fixture.Client.SubscribeToStreamAsync(streamName, FromStream.Start,
				EventAppeared, subscriptionDropped: SubscriptionDropped)
			.WithTimeout();

		await _fixture.Client
			.AppendToStreamAsync(streamName, StreamState.NoStream, _fixture.CreateTestEvents(eventCount))
			.WithTimeout(); // ensure we get backpressure

		await _fixture.TestServer.StopAsync();
		await Task.Delay(TimeSpan.FromSeconds(2));

		await _fixture.TestServer.StartAsync().WithTimeout();
		signal.SetResult(null);

		await resubscribe.Task.WithTimeout(TimeSpan.FromSeconds(10));

		await tcs.Task.WithTimeout(TimeSpan.FromSeconds(10));

		async Task EventAppeared(StreamSubscription s, ResolvedEvent e, CancellationToken ct) {
			await signal.Task;
			events.Add(e);
			if (events.Count == eventCount) {
				tcs.TrySetResult(null);
			}
		}

		void SubscriptionDropped(StreamSubscription s, SubscriptionDroppedReason reason, Exception? ex) {
			if (reason == SubscriptionDroppedReason.Disposed) {
				return;
			}

			if (ex is not RpcException {
				Status: {
					StatusCode: StatusCode.Unavailable
				}
			}) {
				tcs.TrySetException(ex!);
			} else {
				Resubscribe();

				void Resubscribe() {
					var task = _fixture.Client.SubscribeToStreamAsync(streamName,
						FromStream.After(events[^1].OriginalEventNumber),
						EventAppeared, subscriptionDropped: SubscriptionDropped);
					task.ContinueWith(_ => resubscribe.SetResult(_.Result),
						TaskContinuationOptions.OnlyOnRanToCompletion);
					task.ContinueWith(_ => {
						var ex = _.Exception!.GetBaseException();

						if (ex is RpcException {
							StatusCode: StatusCode.DeadlineExceeded
						}) {
							Task.Delay(200).ContinueWith(_ => Resubscribe());
						} else {
							resubscribe.SetException(_.Exception!.GetBaseException());
						}
					},
						TaskContinuationOptions.OnlyOnFaulted);
				}
			}
		}
	}

	public class Fixture : KurrentDBClientFixture {
		protected override bool RequiresPrivateTestServer => true;

		protected override Task Given() => Task.CompletedTask;

		protected override Task When() => Task.CompletedTask;

		protected override void ConfigureSettings(KurrentDBClientSettings settings) {
			settings.ConnectivitySettings.DiscoveryInterval = TimeSpan.FromMilliseconds(100);
			settings.ConnectivitySettings.GossipTimeout = TimeSpan.FromMilliseconds(100);
		}
	}
}
