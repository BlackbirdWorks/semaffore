//! Tests for live configuration reloading.

#![cfg(test)]

#[path = "../common/from_bootstrap.rs"]
pub mod from_bootstrap;

mod reload_connections;
mod reload_panic;
mod reload_rules;
mod reloader;
