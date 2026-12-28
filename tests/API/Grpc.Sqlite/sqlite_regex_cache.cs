using ReactiveDomain.StreamStore.Storage;

namespace ReactiveDomain.StreamStore;

public class sqlite_regex_cache {
	[Fact]
	public void keeps_every_live_pattern_compiled_up_to_its_capacity() {
		var cache = new SqliteStorageEngine.RegexLruCache(20);
		var patterns = Enumerable.Range(0, 20).Select(i => $"^tenant{i}").ToList();
		var compiled = patterns.Select(cache.Get).ToList();

		// Interleaved, as concurrent filters are evaluated.
		Assert.Equal(compiled, patterns.Select(cache.Get));

		cache.Get("^one-more");
		Assert.Same(compiled[1], cache.Get(patterns[1]));
		Assert.NotSame(compiled[0], cache.Get(patterns[0])); // the coldest made room
	}
}
