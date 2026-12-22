//! Waiting for what a test cannot be told of, such as a server in a container: ask again until it is so, inside a bound.

use std::time::Duration;

use crate::scaled;

/// Ask `done` now and then every `every` until it answers `true`, for at most [`scaled`] `bound` (a question that hangs
/// ends at the bound too). `false` when the bound passed first.
///
/// ```
/// use std::time::Duration;
///
/// let runtime = tokio::runtime::Builder::new_current_thread()
///     .enable_time()
///     .build()?;
/// let mut asked = 0;
/// let became = runtime.block_on(semaffore_testhelpers::wait_until(
///     Duration::from_millis(1),
///     Duration::from_secs(5),
///     async || {
///         asked += 1;
///         asked == 3
///     },
/// ));
/// assert!(became);
/// # Ok::<(), std::io::Error>(())
/// ```
#[must_use]
pub async fn wait_until(
    every: Duration,
    bound: Duration,
    mut done: impl AsyncFnMut() -> bool,
) -> bool {
    tokio::time::timeout(scaled(bound), async {
        while !done().await {
            tokio::time::sleep(every).await;
        }
    })
    .await
    .is_ok()
}
