//! The HTTP adapter of semaffore: the OFREP routes, the health and probes, key authentication and the axum server.
//! It takes the core's state ([`semaffore_core::state`]); it knows no source and no segment store.
//!
//! Go to Rust map: `internal/relay/handler/ofrep` -> [`ofrep`]; `internal/relay/api` (routes, key authentication,
//! protected responses, probes) -> [`server`], [`auth`]; its `stream_authorizer.go` and `stream_limiter.go` ->
//! [`streams`].

pub mod access;
pub mod auth;
pub mod cleanpath;
pub mod collect;
pub mod config_info;
pub mod configsync;
pub mod cors;
pub mod etag;
pub mod flag_routes;
pub mod listen;
pub mod ofrep;
pub mod otel_info;
pub mod pretag;
pub mod request;
pub mod server;
pub mod spanattr;
pub mod sse;
pub mod streams;
pub mod tls;
pub mod traced;
pub mod ws;
