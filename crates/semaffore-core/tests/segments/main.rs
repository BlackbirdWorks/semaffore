//! Tests for segments, breakers, and lookups.

#![cfg(test)]

mod bindings;
mod breaker;
mod breaker_override;
mod call_bound;
mod check_reads;
mod coalescing;
mod conflicts;
mod conn_states;
mod connection_health;
mod definitions;
mod detached_lookup;
mod file_id;
mod follow;
mod golden_segments;
mod hold;
mod inflight;
mod init_error;
mod keys;
mod lookup_cap;
mod lookup_cap_lines;
mod lookup_outcome;
mod members;
mod new_adapter;
mod normalize_id;
mod pass_lines;
mod prefetch;
mod pretag;
mod probe_plan;
mod refused_schedule;
mod schedule;
mod sdk_meta;
mod segment_lines;
mod segments;
mod setup;
mod spans;
mod store_check;
mod store_error;
mod system_ticker;
mod watch;

/// A snapshot segment of the set `set` on `connection`, with no version.
fn snapshot(connection: &str) -> semaffore_core::SnapshotSpec {
    semaffore_core::SnapshotSpec {
        connection: connection.to_owned(),
        key: "set".to_owned(),
        missing: semaffore_config::MissingKey::NotMember,
        on_error: semaffore_config::SegmentOnError::NotMember,
        normalize: semaffore_core::Normalize::None,
        version: semaffore_core::SnapshotVersion::Always,
        meta_key: None,
        interval: std::time::Duration::from_secs(5),
    }
}
