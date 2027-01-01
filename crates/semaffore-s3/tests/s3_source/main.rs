//! Tests for `S3Source`.

#![cfg(test)]

#[path = "../common/mod.rs"]
pub mod common;

mod answers;
mod connect;
mod from_connection;
mod held;
mod methods;
mod refusals;
mod retry_after;
mod spans;
mod stats;
