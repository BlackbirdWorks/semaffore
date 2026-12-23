//! A run of the whole relay from one file, for the tests that start it.

use std::path::Path;
use std::sync::Arc;

use semaffore::app::{RunError, run_with};
use semaffore_config::Overrides;
use semaffore_core::secret::Lookup;
use semaffore_otel::Variables;

/// `run_with` with no flag and no variable over the file.
///
/// # Errors
/// As `run_with`.
pub async fn run_relay(config: &Path, var: Arc<Lookup>) -> Result<(), RunError> {
    let overrides = Overrides::default();
    Box::pin(run_with(config, &overrides, &Variables::default(), var)).await
}
