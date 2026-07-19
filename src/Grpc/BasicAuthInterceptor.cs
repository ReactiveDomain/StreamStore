using System.Text;
using Grpc.Core;
using Grpc.Core.Interceptors;

// ReSharper disable once CheckNamespace
namespace ReactiveDomain.StreamStore.Grpc;

/// <summary>
/// Client interceptor that stamps every call on a connection with an
/// <c>authorization: Basic base64(username:password)</c> header. Install via
/// <c>KurrentDBClientSettings.Interceptors</c> (one connection = one identity), mirroring
/// <see cref="BearerTokenInterceptor"/>. This is the credential scheme real KurrentDB nodes accept — and the
/// only one on the free tier (#13).
/// </summary>
/// <remarks>
/// As with the bearer interceptor, the header is stamped connection-wide rather than passed as per-call
/// KurrentDB <c>UserCredentials</c>: per-call credentials travel as gRPC call credentials, which the .NET
/// client drops on insecure channels, so a wire-verified header is the robust mechanism regardless of TLS.
/// The credentials live only in the composed header value here; they are never logged or placed in a
/// connection string.
/// </remarks>
public sealed class BasicAuthInterceptor : Interceptor {
	private readonly string _headerValue;

	public BasicAuthInterceptor(string username, string password) {
		var encoded = Convert.ToBase64String(Encoding.UTF8.GetBytes($"{username}:{password}"));
		_headerValue = $"{Constants.Headers.BasicScheme} {encoded}";
	}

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
