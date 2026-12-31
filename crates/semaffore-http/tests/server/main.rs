//! Tests for HTTP server routing and panic catching.

#![cfg(test)]

#[path = "../common/mod.rs"]
pub mod common;

mod panic_catch;
mod paths;
mod probes;
mod store_wait;
