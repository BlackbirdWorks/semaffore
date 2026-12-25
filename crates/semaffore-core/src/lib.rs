//! The core of semaffore: the ports (small traits) and the application logic that uses only ports. No store client,
//! no HTTP server, no AWS: the adapter crates depend on this one, never the other way round.
//!
//! Ports: [`source::Source`] (flag files), [`segments::Store`] (segment membership), [`segments::Ticker`] and
//! [`poll::Waiter`] (clocks). Logic: [`loader`] (flag sets from sources, atomic swap), [`poll`] (the poll loop),
//! [`segments`] (resolver, LRU, snapshots), [`state`] (the published snapshot, readiness), [`ratelimit`].
//!
//! Go to Rust map: `internal/relay/flagsource` and `flagruntime` -> [`source`], [`loader`], [`poll`], [`state`];
//! `modules/core/segment` and `resolver` -> [`segments`].

pub mod cache;
pub mod calls;
pub mod changes;
pub mod evaluation;
pub mod events;
pub mod flush;
pub mod guard;
pub mod inprocess;
pub mod lanes;
pub mod loader;
pub mod poll;
pub mod pretag;
pub mod ratelimit;
pub mod refresh;
pub mod report;
pub mod round;
pub mod rulefail;
pub mod scheduled;
pub mod secret;
pub mod segments;
pub mod source;
pub mod state;
pub mod supervisor;
pub mod text;
pub mod trace;
pub mod usage;
