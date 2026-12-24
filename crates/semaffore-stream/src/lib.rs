//! What the change streams share whatever carries them: the cap on open streams, the shares of one caller and the
//! drain at shutdown. No HTTP type is here.
//!
//! Go to Rust map: `internal/relay/service/stream/limiter.go`, `keys.go`, `jitter.go` -> [`limiter`].

pub mod limiter;
