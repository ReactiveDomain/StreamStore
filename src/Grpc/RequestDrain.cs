using Grpc.Core;

namespace ReactiveDomain.StreamStore.Grpc;

// Ending a client-streaming call while the client is still sending races its remaining data: the client can see
// Cancelled instead of the real status, or never finish its write, and Kestrel answers data for a call it has closed by
// dropping the connection, with every other call on it. So a rejection waits for the end of the request.
internal static class RequestDrain {
	public static async Task<TResponse> RejectAfterRequest<TRequest, TResponse>(IAsyncStreamReader<TRequest> requestStream,
		ServerCallContext context, Func<Task<TResponse>> handle) {
		try {
			return await handle();
		} catch {
			await Drain(requestStream, context);
			throw;
		}
	}

	private static async Task Drain<TRequest>(IAsyncStreamReader<TRequest> requestStream, ServerCallContext context) {
		try {
			while (await requestStream.MoveNext(context.CancellationToken)) { }

			return;
		} catch (Exception) {
			// The request stream cannot get past a message it will not read, such as one over gRPC's receive limit.
		}

		try {
			var body = context.GetHttpContext().Request.BodyReader;
			while (true) {
				var read = await body.ReadAsync(context.CancellationToken);
				body.AdvanceTo(read.Buffer.End);
				if (read.IsCompleted || read.IsCanceled) {
					return;
				}
			}
		} catch (Exception) {
			// The client has gone, its deadline has passed, or the call did not come over HTTP: nothing is left to wait
			// for, and the rejection is what the caller needs to see.
		}
	}
}
