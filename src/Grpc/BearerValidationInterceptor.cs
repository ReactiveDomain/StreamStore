using Grpc.Core;
using Grpc.Core.Interceptors;

// ReSharper disable once CheckNamespace
namespace ReactiveDomain.StreamStore.Grpc;

/// <summary>
/// Server interceptor that requires an <c>authorization: Bearer &lt;token&gt;</c> header matching a configured
/// token on every call, rejecting anything else with <see cref="StatusCode.Unauthenticated"/>. Install via
/// <c>AddGrpc(o =&gt; o.Interceptors.Add&lt;BearerValidationInterceptor&gt;(token))</c>.
/// </summary>
/// <remarks>
/// Phase 1 of the host's auth story (#19): a shared-secret gate, switched on only when the host is configured
/// with a token — otherwise the interceptor is simply not installed and the host runs open, exactly as today,
/// but now that openness is explicit rather than implicit. It deliberately does NOT define a real token format
/// (issuer/signing key) or check partition claims against the <c>streamstore-partition</c> header; that is
/// phase 2, gated on the hosted zero-trust design, and would replace the equality check below.
/// </remarks>
public sealed class BearerValidationInterceptor(string expectedToken) : Interceptor {
	private readonly string _expectedHeader = "Bearer " + expectedToken;

	private void Validate(ServerCallContext context) {
		var header = context.RequestHeaders.GetValue(Constants.Headers.Authorization);
		if (header is null || !header.Equals(_expectedHeader, StringComparison.Ordinal)) {
			throw new RpcException(new Status(StatusCode.Unauthenticated, "Missing or invalid bearer token."));
		}
	}

	public override Task<TResponse> UnaryServerHandler<TRequest, TResponse>(TRequest request,
		ServerCallContext context, UnaryServerMethod<TRequest, TResponse> continuation) {
		Validate(context);
		return continuation(request, context);
	}

	public override Task<TResponse> ClientStreamingServerHandler<TRequest, TResponse>(
		IAsyncStreamReader<TRequest> requestStream, ServerCallContext context,
		ClientStreamingServerMethod<TRequest, TResponse> continuation) {
		Validate(context);
		return continuation(requestStream, context);
	}

	public override Task ServerStreamingServerHandler<TRequest, TResponse>(TRequest request,
		IServerStreamWriter<TResponse> responseStream, ServerCallContext context,
		ServerStreamingServerMethod<TRequest, TResponse> continuation) {
		Validate(context);
		return continuation(request, responseStream, context);
	}

	public override Task DuplexStreamingServerHandler<TRequest, TResponse>(IAsyncStreamReader<TRequest> requestStream,
		IServerStreamWriter<TResponse> responseStream, ServerCallContext context,
		DuplexStreamingServerMethod<TRequest, TResponse> continuation) {
		Validate(context);
		return continuation(requestStream, responseStream, context);
	}
}
