//! Tests for `S3Source`.

#![cfg(test)]

#[path = "../common/mod.rs"]
pub mod common;

mod answers;
mod checksum;
mod credentials;
mod held;
mod refusals;
mod retry_after;
mod spans;
