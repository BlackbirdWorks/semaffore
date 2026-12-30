//! The one guard against a hang of the tests: `TEST_TIMEOUT`. A test waits on an event or a resource, never on a time of
//! its own, so a slow machine does not turn it red; the guard only ends a test that would never end. It is never what a
//! test asserts. Read here, in the test harness only, never in the relay.

use std::str::FromStr;
use std::sync::mpsc::RecvTimeoutError;
use std::time::Duration;

use semaffore_config::Duration as Written;

/// The guard when `TEST_TIMEOUT` is not set.
const DEFAULT: Duration = Duration::from_mins(5);

/// The guard: `TEST_TIMEOUT`, a duration such as `90s` or `10m`; 5 minutes when it is not set.
///
/// # Panics
///
/// When `TEST_TIMEOUT` is set and is not a positive duration.
///
/// ```
/// assert!(!semaffore_testhelpers::test_timeout().is_zero());
/// ```
#[must_use]
pub fn test_timeout() -> Duration {
    // the one read of the environment below `main`: a test binary has no `main` of ours to hand the value in
    test_timeout_from(|name| {
        std::env::var_os(name).map(|value| value.to_string_lossy().into_owned())
    })
}

/// [`test_timeout`] with `var` giving the value of an environment variable.
///
/// # Panics
///
/// When the value is not a positive duration.
///
/// ```
/// use std::time::Duration;
///
/// let guard = semaffore_testhelpers::test_timeout_from(|_| Some("90s".to_owned()));
/// assert_eq!(guard, Duration::from_secs(90));
/// ```
#[must_use]
pub fn test_timeout_from(var: impl FnOnce(&str) -> Option<String>) -> Duration {
    var("TEST_TIMEOUT").map_or(DEFAULT, |value| {
        let written = Written::from_str(&value);
        let problem = written.as_ref().err().map(ToString::to_string);
        assert!(
            written.is_ok(),
            "TEST_TIMEOUT is {value:?}, not a positive duration such as \"90s\" or \"10m\": {}",
            problem.unwrap_or_default()
        );
        written.map_or(DEFAULT, Written::get)
    })
}

/// What `future` gives, awaited under [`test_timeout`]. The guard is a thread and no timer of tokio, so a paused clock
/// does not run into it.
///
/// # Errors
///
/// [`NoAnswer::TimedOut`], naming `what` was awaited, when the guard is over first.
///
/// ```
/// let runtime = tokio::runtime::Builder::new_current_thread().build()?;
/// let got = runtime.block_on(semaffore_testhelpers::within_test_timeout("a number", async { 7 }))?;
/// assert_eq!(got, 7);
/// # Ok::<(), Box<dyn std::error::Error>>(())
/// ```
pub async fn within_test_timeout<F: Future>(what: &str, future: F) -> Result<F::Output, NoAnswer> {
    guarded(future)
        .await
        .ok_or_else(|| NoAnswer::TimedOut(format!("{what}: nothing within TEST_TIMEOUT")))
}

/// Why work run under a guard gave no answer.
///
/// ```
/// use semaffore_testhelpers::NoAnswer;
///
/// let over = NoAnswer::TimedOut("a number: nothing within TEST_TIMEOUT".to_owned());
/// assert_eq!(over.to_string(), "a number: nothing within TEST_TIMEOUT");
/// ```
#[derive(Debug, thiserror::Error)]
#[non_exhaustive]
pub enum NoAnswer {
    /// The guard was over first; the text says what was waited for.
    #[error("{0}")]
    TimedOut(String),
    /// No thread could be started for the work.
    #[error("no thread for the work")]
    NoThread(#[source] std::io::Error),
}

/// What `future` gives, or `None` when [`test_timeout`] is over first.
async fn guarded<F: Future>(future: F) -> Option<F::Output> {
    let guard = test_timeout();
    let (ended, running) = std::sync::mpsc::channel::<()>();
    let (late, overdue) = tokio::sync::oneshot::channel::<()>();
    std::thread::spawn(move || {
        if running.recv_timeout(guard) == Err(RecvTimeoutError::Timeout) {
            let _ = late.send(());
        }
    });
    let output = tokio::select! {
        output = future => Some(output),
        Ok(()) = overdue => None,
    };
    drop(ended);
    output
}

/// Ask `done` now and then every `every` until it answers `true`, under the one guard [`test_timeout`](crate::test_timeout) (a question that
/// hangs ends at the guard too). `false` when the guard was over first.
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
///     async || {
///         asked += 1;
///         asked == 3
///     },
/// ));
/// assert!(became);
/// # Ok::<(), std::io::Error>(())
/// ```
#[must_use]
pub async fn wait_until(every: Duration, mut done: impl AsyncFnMut() -> bool) -> bool {
    guarded(async {
        while !done().await {
            tokio::time::sleep(every).await;
        }
    })
    .await
    .is_some()
}
