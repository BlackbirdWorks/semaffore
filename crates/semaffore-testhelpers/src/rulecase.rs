//! Generated rules and contexts for the rules engine, and what must hold for each.
//!
//! One grammar for two runs: the `proptest` rows of `semaffore-rules` feed it random bytes on the stable toolchain,
//! and the fuzz targets (which include these files by path) feed it bytes that coverage guides.

pub mod compiled;
pub mod context;
pub mod differential;
pub mod jsonlogic;
pub mod query;
