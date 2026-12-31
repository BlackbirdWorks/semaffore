//! Tests for `OtelTracer` and exporter configuration.

#![cfg(test)]

#[path = "../common/mod.rs"]
pub mod common;

mod exporter_settings;
mod otel_tracer;
mod redirect;
mod settings;
mod tls;
