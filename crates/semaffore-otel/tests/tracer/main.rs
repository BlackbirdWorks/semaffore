//! Tests for `OtelTracer` and exporter configuration.

#![cfg(test)]

#[path = "../common/mod.rs"]
pub mod common;

mod collector_events;
mod exporter_settings;
mod redirect;
mod span_links_and_metrics;
mod tls;
