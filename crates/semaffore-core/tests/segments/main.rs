//! Tests for segments, breakers, and lookups.

#![cfg(test)]

mod breaker;
mod breaker_override;
mod call_bound;
mod check_reads;
mod coalescing;
mod conflicts;
mod connection_health;
mod definitions;
mod detached_lookup;
mod golden_segments;
mod hold;
mod inflight;
mod keys;
mod lookup_cap;
mod lookup_cap_lines;
mod members;
mod new_adapter;
mod normalize_id;
mod prefetch;
mod pretag;
mod refused_schedule;
mod schedule;
mod segment_lines;
mod segments;
mod store_check;
