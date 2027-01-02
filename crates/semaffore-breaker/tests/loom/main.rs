//! Model checks of the crate under loom, which runs each model under the interleavings of its threads that loom explores,
//! with no bound on preemptions (`LOOM_MAX_PREEMPTIONS` sets one). They are built with `--cfg loom` alone
//! (`task loom`); `docs/dev/model-checking.md` has the limits.

use arc_swap as _;
#[cfg(not(loom))]
use futures_util as _;
use parking_lot as _;
use rstest as _;
#[cfg(not(loom))]
use semaffore_breaker as _;
use tokio as _;

#[cfg(loom)]
mod breaker;
#[cfg(loom)]
mod recheck;
#[cfg(loom)]
mod recovery;
#[cfg(loom)]
mod stall;
