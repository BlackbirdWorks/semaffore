//! The background work that keeps the segments of semaffore fresh: the watcher of the versions and the refresh of the
//! held sets of lookup segments. What a request reads, `Segments`, is in `semaffore-core`.
//!
//! Go to Rust map: `segmentruntime` `RunVersions` -> `watch`; the hold rounds of the poll loop -> `holder`.

mod holder;
mod served;
mod watch;

pub use holder::run_holder_traced;
pub use watch::{MetaWatch, run_meta_watch};
