//! Tests for HTTP server routing and panic catching.

#![cfg(test)]

#[path = "../common/mod.rs"]
pub mod common;

mod from_bootstrap;
mod main_service;
mod panic_catch;
mod paths;
mod probes;
mod routers;
mod store_wait;
mod traced;
