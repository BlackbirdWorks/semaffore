//! Signals to a relay that runs as a child process.

use std::time::{Duration, Instant};

use crate::{scaled, slow_factor};

/// How long a thread of the process may take to park in `epoll_wait`, before [`scaled`].
const BOUND: Duration = Duration::from_secs(20);

/// The id `kill` is given for the process `pid`: the process, except in a sanitized build (`SEMAFFORE_TEST_SLOW`).
/// `None` when no thread of a sanitized process waits in `epoll_wait` within the bound.
///
/// `ThreadSanitizer` holds a signal back until the thread that got it next calls into libc. A thread parked on a futex,
/// as the main thread of the relay is, does not until something else wakes it, so the handler runs late or never. Linux
/// offers a signal sent to a thread id to that thread first, and a thread in `epoll_wait` handles it at once.
///
/// ```
/// let own = std::process::id();
/// if semaffore_testhelpers::slow_factor() == 1 {
///     assert_eq!(semaffore_testhelpers::signal_target(own), Some(own));
/// }
/// ```
#[must_use]
pub fn signal_target(pid: u32) -> Option<u32> {
    if slow_factor() == 1 {
        return Some(pid);
    }
    let began = Instant::now();
    while began.elapsed() < scaled(BOUND) {
        let polling = std::fs::read_dir(format!("/proc/{pid}/task"))
            .ok()?
            .filter_map(Result::ok)
            .find(|task| {
                std::fs::read_to_string(task.path().join("wchan"))
                    .is_ok_and(|wchan| wchan.contains("ep_poll") || wchan.contains("epoll"))
            })
            .and_then(|task| task.file_name().to_str()?.parse().ok());
        if polling.is_some() {
            return polling;
        }
        // a short pause inside a bounded poll of the state of another process
        std::thread::sleep(Duration::from_millis(20));
    }
    None
}
