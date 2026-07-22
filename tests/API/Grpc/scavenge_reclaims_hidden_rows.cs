using System.Linq;
using System.Threading;
using System.Threading.Tasks;
using Xunit;

namespace ReactiveDomain.StreamStore;

// #11 phase 1: scavenge reclaims rows that are already invisible to reads — events below a stream's
// visibility floor ($tb / $maxCount) and every event of a deleted stream, plus the $ce-/$et- links those
// orphan — and NOTHING else. The safety invariant is that visible reads are byte-identical before and after.
public class scavenge_reclaims_hidden_rows {
	[Fact]
	public async Task reclaims_below_floor_and_deleted_stream_rows_without_changing_reads() {
		using var harness = new InProcessStreamsHarness();

		// keep: 5 events (versions 0..4), then $tb = 3 hides versions 0,1,2 — the tail (labels 4,5) stays visible.
		await harness.AppendAsync("keep", -1, 1, 2, 3, 4, 5);
		await harness.SetTruncateBeforeAsync("keep", 3);

		// drop: 4 events, then soft-deleted — every event becomes invisible.
		await harness.AppendAsync("drop", -1, 10, 11, 12, 13);
		await harness.DeleteAsync("drop", -2 /* Any */);

		var keepBefore = (await harness.ReadStreamAsync("keep")).Select(e => e.IdMsb).ToArray();
		var rowsBefore = harness.CountMessages();

		var report = await harness.Streams.ScavengeAsync(CancellationToken.None);

		var keepAfter = (await harness.ReadStreamAsync("keep")).Select(e => e.IdMsb).ToArray();
		var rowsAfter = harness.CountMessages();

		// The invariant: the visible tail is unchanged (labels 4 and 5, in order).
		Assert.Equal(new long[] { 4, 5 }, keepBefore);
		Assert.Equal(keepBefore, keepAfter);

		// 3 below-floor keep events + 4 deleted-stream drop events = 7 reclaimed user events; their orphaned
		// index links go too. Exact link count is an index-structure detail — assert the invariants, not a
		// magic number: rows dropped by exactly events + links, and something was reclaimed.
		Assert.Equal(7, report.EventsReclaimed);
		Assert.True(report.LinkRowsReclaimed > 0,
			$"expected the reclaimed events' orphaned index links to be swept, got {report.LinkRowsReclaimed}");
		Assert.Equal(rowsBefore - rowsAfter, report.EventsReclaimed + report.LinkRowsReclaimed);
		Assert.True(rowsAfter < rowsBefore);

		// A second pass is a no-op: everything reclaimable is already gone.
		var second = await harness.Streams.ScavengeAsync(CancellationToken.None);
		Assert.Equal(0, second.EventsReclaimed);
		Assert.Equal(0, second.LinkRowsReclaimed);
		Assert.Equal(rowsAfter, harness.CountMessages());
	}
}
