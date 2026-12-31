//! What is not a regular file where a file is expected never makes a read or a save wait (semaphore `filestore`,
//! which opens without blocking and judges what it opened, and `statedir`).

#![cfg(test)]

use rstest::rstest;
use semaffore_testhelpers::FixedClock;
use std::path::Path;
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, Ordering};
use std::time::Duration;

use semaffore_core::{SnapshotCache as _, Source as _, SourceError};
use semaffore_file::{FileSource, StateDir};

fn state_dir(dir: impl Into<std::path::PathBuf>) -> StateDir {
    StateDir::new(dir, Arc::new(FixedClock(jiff::Timestamp::UNIX_EPOCH)))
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

/// Whether one was made. No `mkfifo` command: a child of this process holds a copy of every open lock until its exec,
/// and the rows that run at once open and drop the lock of a cache directory.
fn fifo(path: &Path) -> bool {
    use rustix::fs::{CWD, FileType, Mode, mknodat};
    mknodat(CWD, path, FileType::Fifo, Mode::RUSR | Mode::WUSR, 0).is_ok()
}

fn socket(path: &Path) -> bool {
    std::os::unix::net::UnixListener::bind(path).is_ok()
}

/// Makes something at the path; false when the machine can not.
struct Make(fn(&Path) -> bool);

#[rstest]
#[case::a_fifo(Make(fifo))]
#[case::a_directory(Make(|path| std::fs::create_dir(path).is_ok()))]
#[case::a_socket(Make(socket))]
#[case::a_link_to_a_device(Make(|path| std::os::unix::fs::symlink("/dev/zero", path).is_ok()))]
fn a_flag_file_that_is_not_a_regular_file_is_refused_without_waiting(#[case] Make(make): Make) {
    let root = tempfile::tempdir().unwrap();
    if !make(&root.path().join("a.yaml")) {
        return;
    }
    let source = FileSource::new(root.path());
    let got = bounded("read", source.read("a.yaml"));
    assert_eq!(got.map(|o| o.body), Err(SourceError::Denied));
}

/// A look before the open could be of the file that was there a moment ago: the open itself must not wait.
#[rstest]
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

fn directory(path: &Path) -> bool {
    std::fs::create_dir(path).is_ok()
}

fn full_directory(path: &Path) -> bool {
    std::fs::create_dir(path).is_ok() && std::fs::write(path.join("x"), "").is_ok()
}

/// Each row replaces the path `at` of a saved cache directory.
#[rstest]
#[case::a_fifo_at_lock_holds_the_lock("LOCK", Make(fifo), true)]
#[case::a_directory_at_lock("LOCK", Make(directory), false)]
#[case::a_socket_at_lock("LOCK", Make(socket), false)]
#[case::a_fifo_at_version("VERSION", Make(fifo), false)]
#[case::a_directory_at_version("VERSION", Make(directory), false)]
#[case::a_fifo_at_snapshot_json_is_replaced("snapshot.json", Make(fifo), true)]
#[case::an_empty_directory_at_snapshot_json_is_removed("snapshot.json", Make(directory), true)]
#[case::a_full_directory_at_snapshot_json_stays("snapshot.json", Make(full_directory), false)]
#[case::a_fifo_at_objects("objects", Make(fifo), false)]
fn a_cache_path_that_is_not_what_it_should_be_never_holds_a_save(
    #[case] at: &str,
    #[case] Make(make): Make,
    #[case] saved: bool,
) {
    let base = tempfile::tempdir().unwrap();
    let cache = base.path().join("cache");
    let mut first = state_dir(&cache);
    assert!(bounded("first", first.save(&[])), "first");
    drop(first);
    let path = cache.join(at);
    if path.is_dir() {
        std::fs::remove_dir_all(&path).unwrap();
    } else {
        std::fs::remove_file(&path).unwrap();
    }
    if !make(&path) {
        return;
    }
    let mut state = state_dir(&cache);
    let got = bounded("save", async {
        let _ = state.restore().await;
        state.save(&[]).await
    });
    assert_eq!(got, saved);
}
