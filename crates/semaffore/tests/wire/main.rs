//! Tests for wiring components from bootstrap configuration.

#![cfg(test)]

#[path = "../common/from_bootstrap.rs"]
pub mod from_bootstrap;
#[path = "../common/refused_exporters.rs"]
pub mod refused_exporters;

mod breaker_wiring;
mod exporter_refused;
mod exporter_retry;
mod items;
mod lookup_cap_wiring;
