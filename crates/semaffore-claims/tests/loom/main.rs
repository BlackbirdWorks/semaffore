//! Model checks of the crate under loom, which runs each model under the interleavings of its threads that loom explores,
//! with no bound on preemptions (`LOOM_MAX_PREEMPTIONS` sets one). They are built with `--cfg loom` alone
//! (`task loom`); `docs/dev/model-checking.md` has the limits.

use rstest as _;
#[cfg(not(loom))]
use semaffore_claims as _;

#[cfg(loom)]
mod usage;
