using System;
using Grpc.Core;
using Grpc.Core.Interceptors;
using ReactiveDomain.StreamStore;
using ReactiveDomain.StreamStore.Grpc;
using Xunit;

namespace ReactiveDomain.StreamStore.Tests;

// #18: the bearer token must ride a connection-wide client interceptor (not per-call UserCredentials, which
// the .NET gRPC client drops on insecure/h2c channels). These pin the interceptor's behavior directly: it
// stamps `authorization: Bearer <token>` on every call, and does not clobber a header a caller already set.
// (global::Grpc.Core.Metadata is fully qualified throughout: ReactiveDomain also defines a Metadata type.)
public class BearerTokenInterceptorTests {
	private static Method<string, string> UnaryMethod() =>
		new(MethodType.Unary, "svc", "m",
			Marshallers.Create(_ => Array.Empty<byte>(), _ => string.Empty),
			Marshallers.Create(_ => Array.Empty<byte>(), _ => string.Empty));

	[Fact]
	public void stamps_authorization_bearer_header_on_calls() {
		var interceptor = new BearerTokenInterceptor("secret-token");
		global::Grpc.Core.Metadata captured = null;
		var context = new ClientInterceptorContext<string, string>(UnaryMethod(), host: null, new CallOptions());

		interceptor.BlockingUnaryCall("request", context, (req, ctx) => {
			captured = ctx.Options.Headers;
			return "response";
		});

		Assert.NotNull(captured);
		var auth = captured.Get(Constants.Headers.Authorization);
		Assert.NotNull(auth);
		Assert.Equal("Bearer secret-token", auth.Value);
	}

	[Fact]
	public void does_not_overwrite_an_existing_authorization_header() {
		var interceptor = new BearerTokenInterceptor("new-token");
		var preset = new global::Grpc.Core.Metadata { { Constants.Headers.Authorization, "Bearer preset" } };
		global::Grpc.Core.Metadata captured = null;
		var context = new ClientInterceptorContext<string, string>(UnaryMethod(), host: null,
			new CallOptions(headers: preset));

		interceptor.BlockingUnaryCall("request", context, (req, ctx) => {
			captured = ctx.Options.Headers;
			return "response";
		});

		var auth = captured.Get(Constants.Headers.Authorization);
		Assert.Equal("Bearer preset", auth.Value);
	}
}
