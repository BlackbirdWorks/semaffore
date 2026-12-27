//! Signals to a relay that runs as a child process.

use std::time::{Duration, Instant};

use crate::test_timeout;

/// The id `kill` is given for the process `pid`: a thread of it that waits in `epoll_wait`. `None` when no thread does
/// within the guard [`test_timeout`].
///
/// `ThreadSanitizer` holds a signal back until the thread that got it next calls into libc. A thread parked on a futex,
/// as the main thread of the relay is, does not until something else wakes it, so the handler runs late or never. Linux
/// offers a signal sent to a thread id to that thread first, and a thread in `epoll_wait` handles it at once. A build
/// without the sanitizer takes the signal the same way. Where there is no `/proc`, the answer is `pid` itself.
///
/// ```no_run
/// let relay = std::process::Command::new("semaffore").spawn()?;
/// let id = semaffore_testhelpers::signal_target(relay.id());
/// # Ok::<(), std::io::Error>(())
/// ```
#[must_use]
pub fn signal_target(pid: u32) -> Option<u32> {
    if !std::path::Path::new("/proc").is_dir() {
        return Some(pid);
    }
    let (began, guard) = (Instant::now(), test_timeout());
    while began.elapsed() < guard {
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
