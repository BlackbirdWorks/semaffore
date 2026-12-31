//! The published counts of the segments of one flag set, in one value that a test compares.

use semaffore_core::{Bindings, Segments, connection_counts};

/// What the metrics of the relay tell of `segments`, all connections together.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct SegmentStats {
    /// `semaffore.segment.round_trips`.
    pub round_trips: u64,
    /// `semaffore.segment.commands` of `smismember`.
    pub members_commands: u64,
    /// `semaffore.segment.commands` of `exists`.
    pub exists_commands: u64,
    /// `semaffore.segment.cache_hits`.
    pub lru_hits: u64,
    /// `semaffore.segment.lookups` without the hits.
    pub lru_misses: u64,
    /// `semaffore.segment.snapshot.loads`.
    pub snapshot_loads: u64,
    /// `semaffore.segment.metadata.reads`.
    pub meta_reads: u64,
    /// `semaffore.segment.cache.entries`.
    pub entries: u64,
    /// `semaffore.segment.snapshot.sets`.
    pub snapshot_sets: usize,
    /// `semaffore.segment.inline.lists`.
    pub member_lists: u64,
}

/// The counts that are published for `segments`.
///
/// ```
/// use std::sync::Arc;
/// use semaffore_core::{Segments, SystemTicker};
///
/// let segments = Segments::new(Arc::new(SystemTicker::start()), 256);
/// assert_eq!(semaffore_testhelpers::segment_stats(&segments).round_trips, 0);
/// ```
#[must_use]
pub fn segment_stats(segments: &Segments) -> SegmentStats {
    let mut bindings = Bindings::default();
    bindings.add(segments);
    let entries = bindings
        .lookups()
        .iter()
        .map(|lookup| u64::try_from(lookup.entries).unwrap_or(u64::MAX))
        .fold(0, u64::saturating_add);
    let mut found = SegmentStats {
        round_trips: 0,
        members_commands: 0,
        exists_commands: 0,
        lru_hits: 0,
        lru_misses: 0,
        snapshot_loads: 0,
        meta_reads: 0,
        entries,
        snapshot_sets: bindings.snapshot_sets(),
        member_lists: bindings.member_lists(),
    };
    for one in connection_counts([segments]).into_values() {
        let calls = one.calls;
        found.round_trips = found.round_trips.saturating_add(calls.round_trips);
        found.members_commands = found
            .members_commands
            .saturating_add(calls.members_commands);
        found.exists_commands = found.exists_commands.saturating_add(calls.exists_commands);
        found.snapshot_loads = found.snapshot_loads.saturating_add(calls.snapshot_loads);
        found.meta_reads = found.meta_reads.saturating_add(calls.meta_reads);
        found.lru_hits = found.lru_hits.saturating_add(one.cache_hits);
        let missed = one.lookups.saturating_sub(one.cache_hits);
        found.lru_misses = found.lru_misses.saturating_add(missed);
    }
    found
}
