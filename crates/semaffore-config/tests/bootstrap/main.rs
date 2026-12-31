//! Tests for `Bootstrap` configuration.

#![cfg(test)]

#[path = "../../../../fuzz/shared/marker.rs"]
pub mod marker;
#[path = "../../../../fuzz/shared/secrets.rs"]
pub mod secrets;

mod bootstrap_coverage;
mod bootstrap_golden;
mod breaker_settings;
mod client_block;
mod concurrency_settings;
mod credentials;
mod enrichment_numbers;
mod exporter_bounds;
mod fixtures;
mod fuzz_bootstrap;
mod items;
mod listener_connections;
mod listener_tls;
mod names;
mod retry_mode;
mod secret_marker;
mod secret_names;
mod segment_breaker;
mod semaphore_tree;
mod sentinel;
mod tracing;
mod unknown_fields;
mod valkey_retry;
