//! The run of the `semaffore` relay binary.

// the allocator is the binary's choice
use mimalloc as _;

pub mod app;
pub mod check;
pub mod cmdline;
pub mod describe;
pub mod environment;
pub mod logs;
pub mod reload;
pub mod signals;
pub mod streaming;
pub mod unapplied;
/// Making the parts of a relay from a bootstrap file.
///
/// # Examples
///
/// ```
/// use semaffore::wire::from_bootstrap;
/// use semaffore_config::Bootstrap;
///
/// let bootstrap = Bootstrap::from_yaml_with(
///     "
/// version: 2
/// connections:
///   control: {type: file, path: flags}
/// flagSets:
///   sources:
///     - {connection: control, prefix: flagsets/}
/// ",
///     &Default::default(),
/// )?;
/// let runtime = tokio::runtime::Runtime::new()?;
/// let parts = runtime.block_on(from_bootstrap(&bootstrap, &|_| None, None))?;
/// assert!(parts.sources.contains_key("control"));
/// # Ok::<(), Box<dyn std::error::Error>>(())
/// ```
pub mod wire;
