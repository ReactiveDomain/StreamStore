namespace ReactiveDomain.StreamStore;

// Pure (no-DB) tests for the in-schema name normalization that backs header-scoped partitioning: the partition
// prefix is stripped on the way into a schema and re-added on the way out.
public class partition_name_normalization {
	[Theory]
	[InlineData("tenanta.order-abc", "order-abc")]
	[InlineData("$ce-tenanta.order", "$ce-order")]
	[InlineData("$$tenanta.order-abc", "$$order-abc")]
	[InlineData("$$$ce-tenanta.order", "$$$ce-order")]
	// No partition prefix to strip → pass through unchanged.
	[InlineData("$et-Type", "$et-Type")]
	[InlineData("$all", "$all")]
	[InlineData("widget-abc", "widget-abc")]
	public void normalize_strips_the_partition_prefix(string wire, string stored) {
		Assert.Equal(stored, Grpc.Streams.NormalizeForStorage(wire, "tenanta"));
	}

	[Theory]
	[InlineData("order-abc", "tenanta.order-abc")]
	[InlineData("$ce-order", "$ce-tenanta.order")]
	[InlineData("$$order-abc", "$$tenanta.order-abc")]
	[InlineData("$et-Type", "$et-Type")]
	[InlineData("$all", "$all")]
	public void denormalize_re_adds_the_partition_prefix(string stored, string wire) {
		Assert.Equal(wire, Grpc.Streams.DenormalizeForClient(stored, "tenanta"));
	}

	[Theory]
	[InlineData("tenanta.order-96370d8277ae4ccab626091775ed01bb")]
	[InlineData("$ce-tenanta.order")]
	[InlineData("$$tenanta.order-abc")]
	public void prefixed_names_round_trip(string wire) {
		var stored = Grpc.Streams.NormalizeForStorage(wire, "tenanta");
		Assert.Equal(wire, Grpc.Streams.DenormalizeForClient(stored, "tenanta"));
	}

	[Theory]
	[InlineData("tenanta.order-abc")]
	[InlineData("$ce-tenanta.order")]
	[InlineData("$et-Type")]
	[InlineData("$all")]
	public void public_partition_is_a_no_op(string name) {
		Assert.Equal(name, Grpc.Streams.NormalizeForStorage(name, "public"));
		Assert.Equal(name, Grpc.Streams.DenormalizeForClient(name, "public"));
	}
}
