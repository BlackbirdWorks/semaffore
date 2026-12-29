//! The rig that the test files share.

use std::sync::Arc;

use semaffore_core::{Registry, Status};
use semaffore_http::{AppState, Settings};
use semaffore_testhelpers::FixedClock;

/// The state of a router over `registry`: a new status and a clock that stands at the epoch.
#[must_use]
pub fn app_state(registry: Arc<Registry>, settings: Settings) -> AppState {
    AppState {
        registry,
        status: Arc::new(Status::new()),
        clock: Arc::new(FixedClock::epoch()),
        settings: Arc::new(settings),
    }
}
