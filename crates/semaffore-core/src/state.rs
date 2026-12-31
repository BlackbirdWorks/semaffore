//! The state a request reads: per flag set its validated flags, its API keys and a content version.
//!
//! The whole state is one immutable [`Snapshot`] behind an `arc_swap::ArcSwap`: a request takes the current snapshot
//! with one atomic load (no lock, no contention with the loader), and the loader publishes a complete new snapshot
//! with one atomic store, so a request never sees half of a load.

mod flag_set;
mod loading;
mod registry;
mod snapshot;
pub(crate) use registry::DEFINED_TWICE;
pub(crate) use snapshot::Followed;
mod status;

pub use flag_set::{FlagEntry, FlagMap, FlagSetState, PUBLIC_NAME, SegmentsHandle};
pub use loading::{
    ConfigCheck, DefaultSet, LaneCount, LoaderStats, ReloadedPlaces, RunningChecks, SetSource,
};
pub use registry::{Publications, Registry};
pub use snapshot::{KeyId, Snapshot};
pub use status::{
    CacheState, Collisions, IgnoredReloads, LineDrops, Readiness, RejectedReloads, START_CUT,
    StartCause, StartPlaces, Status,
};
