using KurrentDB.Client;

namespace ReactiveDomain.StreamStore;

// Exercises the materialized-visibility self-join that resolves $ce-/$et- links in a single query. These links
// are written synchronously by StreamStore and carry a link_target_position pointer; resolution joins the target
// event and filters by the source stream's materialized floor (deleted/max_count/truncate_before). The behaviour
// is StreamStore-specific (KurrentDB's projections are asynchronous and its trim semantics differ), so the
// external target is skipped.
[Trait("Category", "Network")]
public class category_and_event_type_reads_respect_source_visibility : ESDBClientFixture {
	protected override Task Given() => Task.CompletedTask;
	protected override Task When() => Task.CompletedTask;

	private static string UniqueType() => $"vis-{Guid.NewGuid():N}";

	[Fact]
	public async Task event_type_read_resolves_links_to_their_source_events() {
		if (UsesExternalTarget) {
			return;
		}

		var type = UniqueType();
		var stream = $"{GetStreamName()}-{Guid.NewGuid():N}";
		var events = CreateTestEvents(3, type: type).ToArray();
		await Client.AppendToStreamAsync(stream, StreamState.Any, events);

		var resolved = await Client.ReadStreamAsync(Direction.Forwards, $"$et-{type}", StreamPosition.Start, 100,
			resolveLinkTos: true, userCredentials: TestCredentials.Root).ToArrayAsync();

		Assert.Equal(3, resolved.Length);
		Assert.All(resolved, e => Assert.NotNull(e.Event));
		Assert.All(resolved, e => Assert.True(e.IsResolved));
		Assert.All(resolved, e => Assert.Equal(stream, e.Event.EventStreamId));
		Assert.Equal(events.Select(e => e.EventId), resolved.Select(e => e.Event.EventId));
	}

	[Fact]
	public async Task max_count_on_source_hides_trimmed_events_from_event_type_read() {
		if (UsesExternalTarget) {
			return;
		}

		var type = UniqueType();
		var stream = $"{GetStreamName()}-{Guid.NewGuid():N}";

		await Client.SetStreamMetadataAsync(stream, StreamState.NoStream, new StreamMetadata(maxCount: 2));
		var events = CreateTestEvents(5, type: type).ToArray();
		await Client.AppendToStreamAsync(stream, StreamState.NoStream, events);

		var resolved = await Client.ReadStreamAsync(Direction.Forwards, $"$et-{type}", StreamPosition.Start, 100,
			resolveLinkTos: true, userCredentials: TestCredentials.Root).ToArrayAsync();

		// Every link is present (the $et stream itself is untrimmed), but only the last two source events remain
		// visible under max_count=2, so only those resolve to a target.
		Assert.Equal(5, resolved.Length);
		var visible = resolved.Where(e => e.Event != null).ToArray();
		Assert.Equal(2, visible.Length);
		Assert.Equal(events.Skip(3).Select(e => e.EventId), visible.Select(e => e.Event.EventId));
	}

	[Fact]
	public async Task truncate_before_on_source_hides_events_from_category_read() {
		if (UsesExternalTarget) {
			return;
		}

		var type = UniqueType();
		var categorySuffix = Guid.NewGuid().ToString("N")[..12];
		// LastIndexOf('-') keys the category, so "<name>.<method>-things-<suffix>" → "$ce-<name>.<method>-things".
		var stream = $"{GetStreamName()}-things-{categorySuffix}";
		var category = $"{GetStreamName()}-things";

		var events = CreateTestEvents(4, type: type).ToArray();
		await Client.AppendToStreamAsync(stream, StreamState.NoStream, events);
		await Client.SetStreamMetadataAsync(stream, StreamState.Any, new StreamMetadata(truncateBefore: 2));

		var resolved = await Client.ReadStreamAsync(Direction.Forwards, $"$ce-{category}", StreamPosition.Start, 100,
			resolveLinkTos: true, userCredentials: TestCredentials.Root).ToArrayAsync();

		Assert.Equal(4, resolved.Length);
		var visible = resolved.Where(e => e.Event != null).ToArray();
		Assert.Equal(2, visible.Length);
		Assert.Equal(events.Skip(2).Select(e => e.EventId), visible.Select(e => e.Event.EventId));
	}

	[Fact]
	public async Task tombstoned_source_is_hidden_from_event_type_read() {
		if (UsesExternalTarget) {
			return;
		}

		var type = UniqueType();
		var stream = $"{GetStreamName()}-{Guid.NewGuid():N}";
		await Client.AppendToStreamAsync(stream, StreamState.Any, CreateTestEvents(3, type: type));

		await Client.TombstoneAsync(stream, StreamState.Any);

		var resolved = await Client.ReadStreamAsync(Direction.Forwards, $"$et-{type}", StreamPosition.Start, 100,
			resolveLinkTos: true, userCredentials: TestCredentials.Root).ToArrayAsync();

		Assert.Equal(3, resolved.Length);
		Assert.All(resolved, e => Assert.Null(e.Event));
		Assert.All(resolved, e => Assert.False(e.IsResolved));
	}

	[Fact]
	public async Task soft_deleted_source_is_hidden_from_event_type_read() {
		if (UsesExternalTarget) {
			return;
		}

		var type = UniqueType();
		var stream = $"{GetStreamName()}-{Guid.NewGuid():N}";
		await Client.AppendToStreamAsync(stream, StreamState.Any, CreateTestEvents(3, type: type));

		await Client.DeleteAsync(stream, StreamState.Any);

		var resolved = await Client.ReadStreamAsync(Direction.Forwards, $"$et-{type}", StreamPosition.Start, 100,
			resolveLinkTos: true, userCredentials: TestCredentials.Root).ToArrayAsync();

		// The links survive the soft delete, but the source events sit below the truncate-before sentinel, so none
		// resolve.
		Assert.Equal(3, resolved.Length);
		Assert.All(resolved, e => Assert.Null(e.Event));
		Assert.All(resolved, e => Assert.False(e.IsResolved));
	}

	[Fact]
	public async Task max_count_on_system_source_does_not_trim_event_type_read() {
		if (UsesExternalTarget) {
			return;
		}

		// $-prefixed streams are exempt from $maxCount/$tb trimming on direct reads (GetReadVisibility), so link
		// resolution must not trim them either — otherwise the projection and a direct read disagree.
		var type = UniqueType();
		var stream = $"$vissys-{Guid.NewGuid():N}";

		await Client.SetStreamMetadataAsync(stream, StreamState.NoStream, new StreamMetadata(maxCount: 1),
			userCredentials: TestCredentials.Root);
		var events = CreateTestEvents(3, type: type).ToArray();
		await Client.AppendToStreamAsync(stream, StreamState.NoStream, events,
			userCredentials: TestCredentials.Root);

		var resolved = await Client.ReadStreamAsync(Direction.Forwards, $"$et-{type}", StreamPosition.Start, 100,
			resolveLinkTos: true, userCredentials: TestCredentials.Root).ToArrayAsync();

		Assert.Equal(3, resolved.Length);
		Assert.All(resolved, e => Assert.NotNull(e.Event));
	}

	[Fact]
	public async Task soft_deleted_source_is_hidden_from_category_read() {
		if (UsesExternalTarget) {
			return;
		}

		var type = UniqueType();
		var categorySuffix = Guid.NewGuid().ToString("N")[..12];
		var stream = $"{GetStreamName()}-things-{categorySuffix}";
		var category = $"{GetStreamName()}-things";

		await Client.AppendToStreamAsync(stream, StreamState.Any, CreateTestEvents(3, type: type));

		await Client.DeleteAsync(stream, StreamState.Any);

		var resolved = await Client.ReadStreamAsync(Direction.Forwards, $"$ce-{category}", StreamPosition.Start, 100,
			resolveLinkTos: true, userCredentials: TestCredentials.Root).ToArrayAsync();

		Assert.Equal(3, resolved.Length);
		Assert.All(resolved, e => Assert.Null(e.Event));
		Assert.All(resolved, e => Assert.False(e.IsResolved));
	}
}
