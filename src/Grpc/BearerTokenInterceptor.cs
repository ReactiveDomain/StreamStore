using Grpc.Core;
using Grpc.Core.Interceptors;

// ReSharper disable once CheckNamespace
namespace ReactiveDomain.StreamStore.Grpc;

/// <summary>
/// Client interceptor that stamps every call on a connection with an <c>authorization: Bearer &lt;token&gt;</c>
/// header. Install via <c>KurrentDBClientSettings.Interceptors</c> (one connection = one token), mirroring
/// <see cref="PartitionInterceptor"/>.
/// </summary>
/// <remarks>
/// The token MUST ride a connection-wide interceptor rather than per-call KurrentDB <c>UserCredentials</c>:
/// per-call credentials travel as gRPC call credentials, which the .NET client silently drops on insecure
/// (h2c / <c>tls=false</c>) channels. Every StreamStore host deployment — the SQLite container, the loopback
/// sidecar, in-proc CI hosts — is exactly such a channel, so a per-call token would never reach the wire and
/// no error would surface. Stamping the header here guarantees it is sent on every call regardless of TLS.
/// </remarks>
public sealed class BearerTokenInterceptor(string token) : Interceptor {
	private readonly string _headerValue = "Bearer " + token;

	private void AddAuthorization<TRequest, TResponse>(ref ClientInterceptorContext<TRequest, TResponse> context)
		where TRequest : class where TResponse : class {
		var headers = context.Options.Headers ?? new Metadata();
		if (headers.Get(Constants.Headers.Authorization) is null) {
			headers.Add(Constants.Headers.Authorization, _headerValue);
		}

		context = new ClientInterceptorContext<TRequest, TResponse>(
			context.Method, context.Host, context.Options.WithHeaders(headers));
	}

	public override TResponse BlockingUnaryCall<TRequest, TResponse>(TRequest request,
		ClientInterceptorContext<TRequest, TResponse> context,
		BlockingUnaryCallContinuation<TRequest, TResponse> continuation) {
		AddAuthorization(ref context);
		return continuation(request, context);
	}

	public override AsyncUnaryCall<TResponse> AsyncUnaryCall<TRequest, TResponse>(TRequest request,
		ClientInterceptorContext<TRequest, TResponse> context,
		AsyncUnaryCallContinuation<TRequest, TResponse> continuation) {
		AddAuthorization(ref context);
		return continuation(request, context);
	}

	public override AsyncClientStreamingCall<TRequest, TResponse> AsyncClientStreamingCall<TRequest, TResponse>(
		ClientInterceptorContext<TRequest, TResponse> context,
		AsyncClientStreamingCallContinuation<TRequest, TResponse> continuation) {
		AddAuthorization(ref context);
		return continuation(context);
	}

	public override AsyncServerStreamingCall<TResponse> AsyncServerStreamingCall<TRequest, TResponse>(TRequest request,
		ClientInterceptorContext<TRequest, TResponse> context,
		AsyncServerStreamingCallContinuation<TRequest, TResponse> continuation) {
		AddAuthorization(ref context);
		return continuation(request, context);
	}

	public override AsyncDuplexStreamingCall<TRequest, TResponse> AsyncDuplexStreamingCall<TRequest, TResponse>(
		ClientInterceptorContext<TRequest, TResponse> context,
		AsyncDuplexStreamingCallContinuation<TRequest, TResponse> continuation) {
		AddAuthorization(ref context);
		return continuation(context);
	}
}
