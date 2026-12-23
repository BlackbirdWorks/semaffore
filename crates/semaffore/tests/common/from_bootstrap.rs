//! The wiring of a relay with no tracer, for the tests that build its parts.

use semaffore::wire::{Parts, WireError};
use semaffore_config::Bootstrap;
use semaffore_core::secret::Lookup;

/// The parts of a relay from a bootstrap file, with no tracer.
///
/// # Errors
/// `WireError` for a connection that cannot be built.
pub async fn from_bootstrap(bootstrap: &Bootstrap, var: &Lookup) -> Result<Parts, WireError> {
    Box::pin(semaffore::wire::from_bootstrap(bootstrap, var, None)).await
}
