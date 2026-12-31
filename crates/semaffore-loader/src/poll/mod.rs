//! The poll loop: a pass of the loader, then a wait of the interval with jitter, or a backoff after a failed pass.

mod passes;

pub use passes::{PollSettings, Polling, run_after_connections_refreshable, run_refreshable};
