using Grpc.Core;

namespace ReactiveDomain.StreamStore.Grpc;

// Ending a client-streaming call while the client is still sending races its remaining data: the client can see
// Cancelled instead of the real status, or never finish its write, and Kestrel answers data for a call it has closed by
// dropping the connection, with every other call on it. So a rejection waits for the end of the request, within limits:
// a client may be keeping the request open until it hears back.
internal static class RequestDrain {
	private static readonly TimeSpan QuietLimit = TimeSpan.FromSeconds(5);
	private static readonly TimeSpan TotalLimit = TimeSpan.FromSeconds(30);

	// Handlers nest, and the limits are for the call.
	private static readonly object Drained = new();

	public static async Task<TResponse> RejectAfterRequest<TRequest, TResponse>(IAsyncStreamReader<TRequest> requestStream,
		ServerCallContext context, Func<Task<TResponse>> handle) {
		try {
			return await handle();
		} catch {
			if (context.UserState.TryAdd(Drained, Drained)) {
				await Drain(requestStream, context);
			}

			throw;
		}
	}

	private static async Task Drain<TRequest>(IAsyncStreamReader<TRequest> requestStream, ServerCallContext context) {
		using var total = CancellationTokenSource.CreateLinkedTokenSource(context.CancellationToken);
		total.CancelAfter(TotalLimit);
		using var quiet = CancellationTokenSource.CreateLinkedTokenSource(total.Token);

		try {
			do {
				quiet.CancelAfter(QuietLimit);
			} while (await requestStream.MoveNext(quiet.Token));

			return;
		} catch (Exception) {
			// The request stream cannot get past a message it will not read, such as one over gRPC's receive limit.
		}

		try {
			var body = context.GetHttpContext().Request.BodyReader;
			while (true) {
				quiet.CancelAfter(QuietLimit);
				var read = await body.ReadAsync(quiet.Token);
				body.AdvanceTo(read.Buffer.End);
				if (read.IsCompleted || read.IsCanceled) {
					return;
				}
			}
		} catch (Exception) {
			// The client has gone, a limit or its deadline has passed, or the call did not come over HTTP: nothing is left
			// to wait for, and the rejection is what the caller needs to see.
		}
	}
}
