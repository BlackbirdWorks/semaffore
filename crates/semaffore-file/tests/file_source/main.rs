//! `FileSource`: one table for each public method, then the scenarios.

#![cfg(test)]

mod conformance;
mod refused_folder;

use std::os::unix::fs::{PermissionsExt as _, symlink};
use std::path::{Path, PathBuf};
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, Ordering};

use rstest::rstest;
use semaffore_core::{Source as _, SourceError};
use semaffore_file::FileSource;

fn mode(path: &Path, mode: u32) {
    std::fs::set_permissions(path, std::fs::Permissions::from_mode(mode)).unwrap();
}

fn replace_prefix(base: &Path, make: fn(&Path)) {
    std::fs::rename(base.join("root/sets"), base.join("real")).unwrap();
    make(base);
}

/// `work` on a runtime of its own, bounded. A call that hangs in a blocking thread is left behind, not waited for.
fn bounded<T>(name: &str, work: impl Future<Output = T>) -> T {
    let runtime = tokio::runtime::Builder::new_current_thread()
        .enable_all()
        .build()
        .unwrap();
    let done = runtime.block_on(async {
        tokio::time::timeout(semaffore_testhelpers::test_timeout(), work).await
    });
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

fn link_to(path: &Path, target: &str) -> bool {
    symlink(target, path).is_ok()
}

fn owned(keys: &[&str]) -> Vec<String> {
    keys.iter().map(|k| (*k).to_owned()).collect()
}

/// A root in a directory of its own, with `a.yaml`, `b.yaml` and `control/a.yaml`.
fn tree() -> (tempfile::TempDir, PathBuf) {
    let dir = tempfile::tempdir().unwrap();
    let root = dir.path().join("root");
    std::fs::create_dir_all(root.join("control")).unwrap();
    for key in ["a.yaml", "b.yaml", "control/a.yaml"] {
        std::fs::write(root.join(key), "a").unwrap();
    }
    (dir, root)
}

/// The root is taken as it is given: nothing is looked at before the first call.
#[rstest]
#[case::a_directory("root", Ok(&["a.yaml", "b.yaml", "control/a.yaml"][..]))]
#[case::a_directory_below_the_root("root/control", Ok(&["a.yaml"][..]))]
#[case::a_root_that_is_not_there("gone", Err(SourceError::RootUnavailable))]
#[case::a_root_that_is_a_file("root/a.yaml", Err(SourceError::RootUnavailable))]
#[tokio::test]
async fn new(#[case] root: &str, #[case] want: Result<&[&str], SourceError>) {
    let (dir, _) = tree();
    let source = FileSource::new(dir.path().join(root));
    let got = source.list("").await;
    let got = got.map(|found| found.into_iter().map(|o| o.key).collect::<Vec<_>>());
    assert_eq!(got, want.map(owned));
}

#[rstest]
#[case::a_directory("root", Ok(()))]
#[case::a_root_that_is_not_there("gone", Err(SourceError::RootUnavailable))]
#[case::a_root_that_is_a_file("root/a.yaml", Err(SourceError::RootUnavailable))]
#[tokio::test]
async fn check_root(#[case] root: &str, #[case] want: Result<(), SourceError>) {
    let (dir, _) = tree();
    let source = FileSource::new(dir.path().join(root));
    assert_eq!(source.check_root().await, want);
}

/// A folder is listed without what is below it.
#[rstest]
#[case::the_root("", None, Ok(&["a.yaml", "b.yaml"][..]))]
#[case::after_a_token("", Some("a.yaml"), Ok(&["b.yaml"][..]))]
#[case::a_directory("control/", None, Ok(&["control/a.yaml"][..]))]
#[case::a_folder_that_is_not_there("none/", None, Ok(&[][..]))]
#[case::a_file_in_place_of_a_folder("a.yaml/", None, Ok(&[][..]))]
#[case::a_folder_outside_the_root("../", None, Err(SourceError::BadKey))]
#[tokio::test]
async fn list_folder(
    #[case] folder: &str,
    #[case] token: Option<&str>,
    #[case] want: Result<&[&str], SourceError>,
) {
    let (_dir, root) = tree();
    let page = FileSource::new(root).list_folder(folder, token).await;
    let got = page.map(|page| {
        let keys: Vec<String> = page.entries.into_iter().map(|o| o.key).collect();
        (keys, page.next)
    });
    assert_eq!(got, want.map(|keys| (owned(keys), None)));
}

#[rstest]
#[case::a_file_system(false)]
#[case::a_bucket(true)]
fn lists_folders(#[case] bucket: bool) {
    let source = FileSource::new("root");
    let source = if bucket { source.as_bucket() } else { source };
    assert!(source.lists_folders());
}

/// Whether a mode of 000 keeps the test from reading.
#[derive(Clone, Copy)]
enum Needs {
    Nothing,
    Permissions,
}

/// A change to the directory that holds the root.
struct Change(fn(&Path));

/// A listing fails or is empty as semaphore's `filestore.List`.
#[rstest]
#[case::as_made(Change(|_| {}), Needs::Nothing, Ok(&["sets/a.yaml"][..]))]
#[case::root_missing(Change(|base| std::fs::rename(base.join("root"), base.join("away")).unwrap()),
    Needs::Nothing,
    Err(SourceError::RootUnavailable)
)]
#[case::root_is_a_file(Change(|base| {
        std::fs::rename(base.join("root"), base.join("away")).unwrap();
        std::fs::write(base.join("root"), "").unwrap();
    }),
    Needs::Nothing,
    Err(SourceError::RootUnavailable)
)]
#[case::root_mode_000(Change(|base| mode(&base.join("root"), 0o000)),
    Needs::Permissions,
    Err(SourceError::RootUnavailable)
)]
#[case::root_without_the_read_bit(Change(|base| mode(&base.join("root"), 0o100)),
    Needs::Permissions,
    Err(SourceError::RootUnavailable)
)]
#[case::prefix_without_the_read_bit(Change(|base| mode(&base.join("root/sets"), 0o100)),
    Needs::Permissions,
    Err(SourceError::Denied)
)]
#[case::prefix_removed(Change(|base| std::fs::remove_dir_all(base.join("root/sets")).unwrap()),
    Needs::Nothing,
    Ok(&[][..])
)]
#[case::prefix_is_a_file(Change(|base| {
        replace_prefix(base, |base| {
            std::fs::write(base.join("root/sets"), "").unwrap();
        });
    }),
    Needs::Nothing,
    Ok(&[][..])
)]
#[case::prefix_is_a_looping_link(Change(|base| {
        replace_prefix(base, |base| {
            symlink("sets", base.join("root/sets")).unwrap();
        });
    }),
    Needs::Nothing,
    Err(SourceError::Denied)
)]
#[case::prefix_is_a_relative_link_inside_the_root(Change(|base| {
        std::fs::rename(base.join("root/sets"), base.join("root/real")).unwrap();
        symlink("real", base.join("root/sets")).unwrap();
    }),
    Needs::Nothing,
    Ok(&["sets/a.yaml"][..])
)]
#[case::prefix_is_an_absolute_link(Change(|base| {
        replace_prefix(base, |base| {
            symlink(base.join("real"), base.join("root/sets")).unwrap();
        });
    }),
    Needs::Nothing,
    Err(SourceError::Denied)
)]
#[case::prefix_is_a_link_out_of_the_root(Change(|base| {
        replace_prefix(base, |base| {
            symlink("../real", base.join("root/sets")).unwrap();
        });
    }),
    Needs::Nothing,
    Err(SourceError::Denied)
)]
#[tokio::test]
async fn list(
    #[case] Change(change): Change,
    #[case] needs: Needs,
    #[case] want: Result<&[&str], SourceError>,
) {
    let base = tempfile::tempdir().unwrap();
    std::fs::create_dir_all(base.path().join("root/sets")).unwrap();
    std::fs::write(base.path().join("root/sets/a.yaml"), "a").unwrap();
    change(base.path());
    // root reads any directory: there is nothing to show then
    let probe = base.path().join("probe");
    std::fs::write(&probe, "").unwrap();
    mode(&probe, 0o000);
    let privileged = std::fs::read(&probe).is_ok();
    let got = if matches!(needs, Needs::Permissions) && privileged {
        None
    } else {
        let source = FileSource::new(base.path().join("root"));
        Some(match source.list("sets/").await {
            Ok(found) => Ok(found.into_iter().map(|o| o.key).collect::<Vec<_>>()),
            Err(err) => Err(err),
        })
    };
    for dir in ["root", "root/sets"] {
        let path = base.path().join(dir);
        if path.is_dir() {
            mode(&path, 0o700);
        }
    }
    let want = want.map(|keys| keys.iter().map(|k| (*k).to_owned()).collect::<Vec<_>>());
    if let Some(got) = got {
        assert_eq!(got, want);
    }
}

/// An unreadable directory beside the file does not fail the look for it.
#[rstest]
#[case::a_file_at_the_root("a.yaml", &["a.yaml"])]
#[case::a_file_in_a_directory("control/a.yaml", &["control/a.yaml"])]
#[case::a_file_that_is_not_there("control/b.yaml", &[])]
#[case::a_directory_is_no_file("control", &[])]
#[tokio::test]
async fn head(#[case] key: &str, #[case] want: &[&str]) {
    let dir = tempfile::tempdir().unwrap();
    std::fs::create_dir(dir.path().join("more")).unwrap();
    std::fs::create_dir(dir.path().join("control")).unwrap();
    std::fs::write(dir.path().join("a.yaml"), "a").unwrap();
    std::fs::write(dir.path().join("control/a.yaml"), "a").unwrap();
    std::fs::set_permissions(
        dir.path().join("more"),
        std::fs::Permissions::from_mode(0o000),
    )
    .unwrap();
    // root reads any directory: there is nothing to show then
    if std::fs::read_dir(dir.path().join("more")).is_ok() {
        return;
    }
    let found = FileSource::new(dir.path()).head(key).await.0;
    std::fs::set_permissions(
        dir.path().join("more"),
        std::fs::Permissions::from_mode(0o700),
    )
    .unwrap();
    let found: Vec<String> = found
        .unwrap()
        .into_iter()
        .map(|object| object.key)
        .collect();
    assert_eq!(found, want);
}

/// A link is read only inside the root, and what is not a regular file is refused without waiting.
#[rstest]
#[case::a_relative_link_inside(Make(|path| link_to(path, "in.yaml")), Ok("in"))]
#[case::a_relative_link_out(Make(|path| link_to(path, "../out.yaml")), Err(SourceError::Denied))]
#[case::a_fifo(Make(fifo), Err(SourceError::Denied))]
#[case::a_directory(Make(|path| std::fs::create_dir(path).is_ok()), Err(SourceError::Denied))]
#[case::a_socket(Make(socket), Err(SourceError::Denied))]
#[case::a_link_to_a_device(Make(|path| link_to(path, "/dev/zero")), Err(SourceError::Denied))]
fn read(#[case] Make(make): Make, #[case] want: Result<&str, SourceError>) {
    let base = tempfile::tempdir().unwrap();
    let root = base.path().join("root");
    std::fs::create_dir(&root).unwrap();
    std::fs::write(root.join("in.yaml"), "in").unwrap();
    std::fs::write(base.path().join("out.yaml"), "out").unwrap();
    if !make(&root.join("a.yaml")) {
        return;
    }
    let source = FileSource::new(&root);
    let got = bounded("read", source.read("a.yaml"));
    assert_eq!(got.map(|o| o.body), want.map(|s| s.as_bytes().to_vec()));
}

/// A bucket takes a key literally: a leading empty or `.` segment names nothing and lists nothing. The `file` source of
/// the relay refuses such a key as before.
#[rstest]
#[case::a_dot_segment("./control/a.yaml", "./control/")]
#[case::an_empty_segment("/control/a.yaml", "/control/")]
#[tokio::test]
async fn as_bucket(#[case] key: &str, #[case] prefix: &str) {
    let dir = tempfile::tempdir().unwrap();
    std::fs::create_dir(dir.path().join("control")).unwrap();
    std::fs::write(dir.path().join("control/a.yaml"), "a").unwrap();
    let bucket = FileSource::new(dir.path()).as_bucket();
    let plain = FileSource::new(dir.path());
    assert_eq!(bucket.read(key).await.unwrap_err(), SourceError::NotFound);
    assert_eq!(bucket.head(key).await.0.unwrap(), []);
    assert_eq!(bucket.list(prefix).await.unwrap(), []);
    let page = bucket.list_folder(prefix, None).await.unwrap();
    assert!(page.entries.is_empty() && page.next.is_none());
    assert_eq!(plain.read(key).await.unwrap_err(), SourceError::BadKey);
    assert_eq!(plain.head(key).await.0.unwrap_err(), SourceError::BadKey);
    assert_eq!(plain.list(prefix).await.unwrap_err(), SourceError::BadKey);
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

/// Semaphore `filestore.List` over `os.Root`: a file that goes between the read of the directory and the look at it is
/// no failure of the listing. The files around it are listed, however often it comes and goes.
#[rstest]
#[tokio::test]
async fn a_file_that_vanishes_during_a_listing_does_not_empty_the_source() {
    use std::sync::atomic::{AtomicBool, Ordering};

    let base = tempfile::tempdir().unwrap();
    // enough files that the look at one of them often comes after it has gone
    let coming: Vec<_> = (0..64)
        .map(|i| base.path().join(format!("b{i}.yaml")))
        .collect();
    for name in ["a.yaml", "c.yaml"] {
        std::fs::write(base.path().join(name), "x").unwrap();
    }
    let done = Arc::new(AtomicBool::new(false));
    let churn = std::thread::spawn({
        let done = Arc::clone(&done);
        move || {
            while !done.load(Ordering::Relaxed) {
                for path in &coming {
                    std::fs::write(path, "x").unwrap();
                }
                for path in &coming {
                    std::fs::remove_file(path).unwrap();
                }
            }
        }
    });
    let source = FileSource::new(base.path());
    let mut wrong = None;
    for _ in 0..2000 {
        match source.list("").await {
            Ok(found) => {
                let kept = found
                    .iter()
                    .filter(|o| o.key == "a.yaml" || o.key == "c.yaml");
                if kept.count() != 2 {
                    wrong = Some("a file that stayed is not listed".to_owned());
                }
            }
            Err(err) => wrong = Some(err.to_string()),
        }
        if wrong.is_some() {
            break;
        }
    }
    done.store(true, Ordering::Relaxed);
    churn.join().unwrap();
    assert_eq!(wrong, None);
}
