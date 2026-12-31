//! Tests for relay application wiring and startup.

#![cfg(test)]

#[path = "../common/serve.rs"]
pub mod common_serve;
#[path = "../common/from_bootstrap.rs"]
pub mod from_bootstrap;
#[path = "../common/metrics_collector.rs"]
pub mod metrics_collector;
#[path = "../common/refused_s3.rs"]
pub mod refused_s3;
#[path = "../common/run_relay.rs"]
pub mod run_relay;
#[path = "../common/schema.rs"]
pub mod schema;

mod access_log;
mod background_panics;
mod bind_failure;
mod file_limit;
mod flush_span_status;
mod flusher_panic;
mod folder_prefix;
mod lazy_attributes;
mod left_out_files;
#[cfg(target_os = "linux")]
mod listen_backlog;
mod listener_failure;
mod listener_tls;
mod metric_attributes;
mod operator_metrics;
mod otel_ca;
mod otel_spans;
mod places;
mod process;
mod refs;
mod refused_config;
mod repeated_file;
mod rolling_deploy;
mod route_modes;
mod run_error;
mod s3_polls;
mod s3_spans;
mod s3_start_check;
mod secret_names;
mod secret_sweep;
mod segment_normalize;
mod set_names;
mod start_deadline;
mod start_down;
mod start_faults;
mod start_timeout;
mod startup_probes;
mod valkey_down_start;
mod valkey_plaintext;
