//! The loading of the flag sets: the loader and its lanes, the poll loop, the supervisor of the lanes and the checks
//! of the flag sources that clients ask for. It runs above `semaffore-core`, which holds the ports, the published
//! state and what requests read; no request waits on a trait object of this crate. Every module is private: the list
//! below is the whole surface.
//!
//! Go to Rust map: `internal/relay/flagsource` and `flagruntime` -> [`Loader`], [`run_lanes`], [`Polling`];
//! `configsync` -> [`BoundedCheck`].

mod bootstrap;
mod lanes;
mod loader;
mod poll;
mod refresh;
mod round;
mod supervisor;

pub use lanes::{
    Coverage, Gather, Ghost, LaneEntry, LaneKey, LaneOut, Listed, Listing, Missed, RestoredLane,
    Unkept,
};
pub use loader::{FileCopy, Loader, LoaderConfig, PassReport, UnknownFields};
pub use loader::{Finding, Severity};
pub use poll::{PollSettings, Polling, run_after_connections_refreshable, run_refreshable};
pub use refresh::{BoundedCheck, PlaceMap, Places, RefreshError, Refresher, WAIT};
pub use round::{Long, Round};
pub use supervisor::{JOIN_BOUND, Schedule, run_lanes};
