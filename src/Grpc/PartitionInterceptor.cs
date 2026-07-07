using Grpc.Core;
using Grpc.Core.Interceptors;

// ReSharper disable once CheckNamespace
namespace ReactiveDomain.StreamStore.Grpc;

/// <summary>
/// gRPC metadata header that selects the Postgres partition (schema) for a request. Absent → the default
/// <c>public</c> schema. Set once per connection by <see cref="PartitionInterceptor"/>; read server-side from
/// <see cref="ServerCallContext.RequestHeaders"/>.
/// </summary>
public static class PartitionHeaders {
	public const string Partition = "streamstore-partition";
}

/// <summary>
/// Client interceptor that stamps every call on a connection with a fixed partition header. One connection = one
/// partition; install via <c>KurrentDBClientSettings.Interceptors</c>. (Per-call custom headers are not exposed by
/// the client, so the binding is connection-wide.)
/// </summary>
public sealed class PartitionInterceptor(string partition) : Interceptor {
	private void AddPartition<TRequest, TResponse>(ref ClientInterceptorContext<TRequest, TResponse> context)
		where TRequest : class where TResponse : class {
		var headers = context.Options.Headers ?? new Metadata();
		if (headers.Get(PartitionHeaders.Partition) is null) {
			headers.Add(PartitionHeaders.Partition, partition);
		}

		context = new ClientInterceptorContext<TRequest, TResponse>(
			context.Method, context.Host, context.Options.WithHeaders(headers));
	}

	public override TResponse BlockingUnaryCall<TRequest, TResponse>(TRequest request,
		ClientInterceptorContext<TRequest, TResponse> context,
		BlockingUnaryCallContinuation<TRequest, TResponse> continuation) {
		AddPartition(ref context);
		return continuation(request, context);
	}

	public override AsyncUnaryCall<TResponse> AsyncUnaryCall<TRequest, TResponse>(TRequest request,
		ClientInterceptorContext<TRequest, TResponse> context,
		AsyncUnaryCallContinuation<TRequest, TResponse> continuation) {
		AddPartition(ref context);
		return continuation(request, context);
	}

	public override AsyncClientStreamingCall<TRequest, TResponse> AsyncClientStreamingCall<TRequest, TResponse>(
		ClientInterceptorContext<TRequest, TResponse> context,
		AsyncClientStreamingCallContinuation<TRequest, TResponse> continuation) {
		AddPartition(ref context);
		return continuation(context);
	}

	public override AsyncServerStreamingCall<TResponse> AsyncServerStreamingCall<TRequest, TResponse>(TRequest request,
		ClientInterceptorContext<TRequest, TResponse> context,
		AsyncServerStreamingCallContinuation<TRequest, TResponse> continuation) {
		AddPartition(ref context);
		return continuation(request, context);
	}

	public override AsyncDuplexStreamingCall<TRequest, TResponse> AsyncDuplexStreamingCall<TRequest, TResponse>(
		ClientInterceptorContext<TRequest, TResponse> context,
		AsyncDuplexStreamingCallContinuation<TRequest, TResponse> continuation) {
		AddPartition(ref context);
		return continuation(context);
	}
}
