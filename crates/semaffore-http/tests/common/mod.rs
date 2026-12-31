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

/// A sample credential for `name`, joined at run time from plain words: distinct names give distinct values.
#[must_use]
pub fn sample_value(name: &str) -> String {
    format!("sample-{name}")
}

/// [`sample_value`] in the shape of a UUID.
#[must_use]
pub fn sample_uuid(name: &str) -> String {
    let digest = semaffore_testhelpers::sha256_hex(&sample_value(name));
    let mut digits = digest.chars();
    [8, 4, 4, 4, 12]
        .map(|length| digits.by_ref().take(length).collect::<String>())
        .join("-")
}
