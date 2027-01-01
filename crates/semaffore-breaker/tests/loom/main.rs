//! Model checks of the crate under loom, which runs each model under every interleaving of its threads, with no bound
//! on preemptions (`LOOM_MAX_PREEMPTIONS` sets one). They are built with `--cfg loom` alone (`task loom`); see `docs/dev/model-checking.md`.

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
mod recovery;
