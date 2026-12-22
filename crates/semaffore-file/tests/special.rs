//! What is not a regular file where a file is expected never makes a read or a save wait (semaphore `filestore`,
//! which opens without blocking and judges what it opened, and `statedir`).

#![cfg(test)]

use std::path::Path;
use std::process::Command;
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, Ordering};
use std::time::Duration;

use semaffore_core::cache::Clock;
use semaffore_core::cache::SnapshotCache as _;
use semaffore_core::source::{Source as _, SourceError};
use semaffore_file::{FileSource, StateDir};

/// A clock that stands still.
struct At(jiff::Timestamp);

impl Clock for At {
    fn now(&self) -> jiff::Timestamp {
        self.0
    }
}

fn state_dir(dir: impl Into<std::path::PathBuf>) -> StateDir {
    StateDir::new(dir, Arc::new(At(jiff::Timestamp::UNIX_EPOCH)))
}

/// The longest a row waits for something that has to happen: a guard against a hang, never a pause.
const GUARD: Duration = Duration::from_secs(20);

/// `work` on a runtime of its own, bounded. A call that hangs in a blocking thread is left behind, not waited for.
fn bounded<T>(name: &str, work: impl Future<Output = T>) -> T {
    let runtime = tokio::runtime::Builder::new_current_thread()
        .enable_all()
        .build()
        .unwrap();
    let done = runtime.block_on(async { tokio::time::timeout(GUARD, work).await });
    runtime.shutdown_background();
    assert!(done.is_ok(), "{name}: it waited past the bound");
    done.unwrap()
}

/// Whether `mkfifo` made one; false when the machine has no such command.
fn fifo(path: &Path) -> bool {
    Command::new("mkfifo")
        .arg(path)
        .status()
        .is_ok_and(|status| status.success())
}

fn socket(path: &Path) -> bool {
    std::os::unix::net::UnixListener::bind(path).is_ok()
}

#[test]
fn a_flag_file_that_is_not_a_regular_file_is_refused_without_waiting() {
    struct Case {
        name: &'static str,
        make: fn(&Path) -> bool,
    }
    let cases = [
        Case {
            name: "a fifo",
            make: fifo,
        },
        Case {
            name: "a directory",
            make: |path| std::fs::create_dir(path).is_ok(),
        },
        Case {
            name: "a socket",
            make: socket,
        },
        Case {
            name: "a link to a device",
            make: |path| std::os::unix::fs::symlink("/dev/zero", path).is_ok(),
        },
    ];
    for case in cases {
        let root = tempfile::tempdir().unwrap();
        if !(case.make)(&root.path().join("a.yaml")) {
            continue;
        }
        let source = FileSource::new(root.path());
        let got = bounded(case.name, source.read("a.yaml"));
        assert_eq!(
            got.map(|o| o.body),
            Err(SourceError::Denied),
            "{}",
            case.name
        );
    }
}

/// A look before the open could be of the file that was there a moment ago: the open itself must not wait.
#[test]
fn a_flag_file_swapped_with_a_fifo_while_it_is_read_never_hangs_the_read() {
    const READS: usize = 2000;
    let root = tempfile::tempdir().unwrap();
    let (path, next) = (root.path().join("a.yaml"), root.path().join("next"));
    std::fs::write(&path, "a").unwrap();
    if !fifo(&root.path().join("pipe")) {
        return;
    }
    let done = Arc::new(AtomicBool::new(false));
    let swapper = std::thread::spawn({
        let (done, pipe) = (Arc::clone(&done), root.path().join("pipe"));
        move || {
            while !done.load(Ordering::Relaxed) {
                // a second name of the one fifo, then a regular file, each renamed over the flag file
                let _ = std::fs::hard_link(&pipe, &next);
                let _ = std::fs::rename(&next, &path);
                let _ = std::fs::write(&next, "a");
                let _ = std::fs::rename(&next, &path);
            }
        }
    });
    let source = FileSource::new(root.path());
    let odd = bounded("swapped", async {
        let mut odd = Vec::new();
        for _ in 0..READS {
            match source.read("a.yaml").await {
                Ok(_) | Err(SourceError::Denied) => {}
                Err(other) => odd.push(other),
            }
        }
        odd
    });
    done.store(true, Ordering::Relaxed);
    swapper.join().unwrap();
    assert_eq!(odd, [], "swapped");
}

#[test]
fn a_cache_path_that_is_not_what_it_should_be_never_holds_a_save() {
    struct Case {
        name: &'static str,
        /// Replace a path of a saved cache directory.
        at: &'static str,
        make: fn(&Path) -> bool,
        saved: bool,
    }
    let dir: fn(&Path) -> bool = |path| std::fs::create_dir(path).is_ok();
    let full: fn(&Path) -> bool =
        |path| std::fs::create_dir(path).is_ok() && std::fs::write(path.join("x"), "").is_ok();
    let case = |name, at, make, saved| Case {
        name,
        at,
        make,
        saved,
    };
    let cases = [
        case("a fifo at LOCK holds the lock", "LOCK", fifo, true),
        case("a directory at LOCK", "LOCK", dir, false),
        case("a socket at LOCK", "LOCK", socket, false),
        case("a fifo at VERSION", "VERSION", fifo, false),
        case("a directory at VERSION", "VERSION", dir, false),
        case(
            "a fifo at snapshot.json is replaced",
            "snapshot.json",
            fifo,
            true,
        ),
        case(
            "an empty directory at snapshot.json is removed",
            "snapshot.json",
            dir,
            true,
        ),
        case(
            "a full directory at snapshot.json stays",
            "snapshot.json",
            full,
            false,
        ),
        case("a fifo at objects", "objects", fifo, false),
    ];
    for case in cases {
        let base = tempfile::tempdir().unwrap();
        let cache = base.path().join("cache");
        let mut first = state_dir(&cache);
        assert!(bounded(case.name, first.save(&[])), "{}: first", case.name);
        drop(first);
        let path = cache.join(case.at);
        if path.is_dir() {
            std::fs::remove_dir_all(&path).unwrap();
        } else {
            std::fs::remove_file(&path).unwrap();
        }
        if !(case.make)(&path) {
            continue;
        }
        let mut state = state_dir(&cache);
        let got = bounded(case.name, async {
            let _ = state.restore().await;
            state.save(&[]).await
        });
        assert_eq!(got, case.saved, "{}", case.name);
    }
}

#[test]
fn a_file_written_while_it_is_read_is_read_again() {
    struct Case {
        name: &'static str,
        written: &'static str,
    }
    let cases = [
        Case {
            name: "a longer content",
            written: "the second content",
        },
        Case {
            name: "a shorter content",
            written: "2",
        },
    ];
    for case in cases {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("f.yaml");
        std::fs::write(&path, "first").unwrap();
        let text = case.written;
        let source = FileSource::new(dir.path()).with_read_hook(Arc::new(move |_: &str| {
            std::fs::write(&path, text).unwrap();
        }));
        let (read, listed) = bounded(case.name, async {
            let read = source.read("f.yaml").await.unwrap();
            (read, source.list("").await.unwrap())
        });
        assert_eq!(read.body, b"first", "{}", case.name);
        let now = listed.first().map(|info| info.version.clone());
        assert_ne!(
            Some(read.version),
            now,
            "{}: the next look reads",
            case.name
        );
    }
}
