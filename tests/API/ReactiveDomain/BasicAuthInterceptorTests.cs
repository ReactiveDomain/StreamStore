using System;
using System.Text;
using Grpc.Core;
using Grpc.Core.Interceptors;
using ReactiveDomain.StreamStore;
using ReactiveDomain.StreamStore.Grpc;
using Xunit;

namespace ReactiveDomain.StreamStore.Tests;

// #13: real KurrentDB nodes authenticate with HTTP basic auth. The credentials must ride a connection-wide
// interceptor (not per-call UserCredentials the gRPC client can drop), stamping the exact
// `authorization: Basic base64(username:password)` header on the wire. (Grpc.Core.Metadata is fully
// qualified: ReactiveDomain also defines a Metadata type.)
public class BasicAuthInterceptorTests {
	private static Method<string, string> UnaryMethod() =>
		new(MethodType.Unary, "svc", "m",
			Marshallers.Create(_ => Array.Empty<byte>(), _ => string.Empty),
			Marshallers.Create(_ => Array.Empty<byte>(), _ => string.Empty));

	[Fact]
	public void stamps_basic_base64_authorization_header() {
		var interceptor = new BasicAuthInterceptor("admin", "changeit");
		global::Grpc.Core.Metadata captured = null;
		var context = new ClientInterceptorContext<string, string>(UnaryMethod(), host: null, new CallOptions());

		interceptor.BlockingUnaryCall("request", context, (req, ctx) => {
			captured = ctx.Options.Headers;
			return "response";
		});

		var expected = "Basic " + Convert.ToBase64String(Encoding.UTF8.GetBytes("admin:changeit"));
		var auth = captured.Get(Constants.Headers.Authorization);
		Assert.NotNull(auth);
		Assert.Equal(expected, auth.Value);
	}

	[Fact]
	public void does_not_overwrite_an_existing_authorization_header() {
		var interceptor = new BasicAuthInterceptor("admin", "changeit");
		var preset = new global::Grpc.Core.Metadata { { Constants.Headers.Authorization, "Basic preset" } };
		global::Grpc.Core.Metadata captured = null;
		var context = new ClientInterceptorContext<string, string>(UnaryMethod(), host: null,
			new CallOptions(headers: preset));

		interceptor.BlockingUnaryCall("request", context, (req, ctx) => {
			captured = ctx.Options.Headers;
			return "response";
		});

		Assert.Equal("Basic preset", captured.Get(Constants.Headers.Authorization).Value);
	}
}
