//! What the file source says about a root, a set prefix and a link (semaphore `filestore`, each row run there): a
//! failure keeps what was read, an empty listing removes it.

#![cfg(test)]

use std::os::unix::fs::{PermissionsExt as _, symlink};
use std::path::Path;

use semaffore_core::cache::SnapshotCache as _;
use semaffore_core::cache::{Clock, ObjectRecord, SetRecord};
use semaffore_core::source::{Source as _, SourceError};
use semaffore_file::{FileSource, StateDir};
use std::sync::Arc;

/// A clock that stands still.
struct At;

impl Clock for At {
    fn now(&self) -> jiff::Timestamp {
        jiff::Timestamp::UNIX_EPOCH
    }
}

fn state_dir(dir: &Path) -> StateDir {
    StateDir::new(dir, Arc::new(At))
}

#[derive(Debug, PartialEq, Eq)]
enum Want {
    Listed(&'static [&'static str]),
    Failed(SourceError),
}

struct Case {
    name: &'static str,
    change: fn(&Path),
    want: Want,
    needs_permissions: bool,
}

fn mode(path: &Path, mode: u32) {
    std::fs::set_permissions(path, std::fs::Permissions::from_mode(mode)).unwrap();
}

fn replace_prefix(base: &Path, make: fn(&Path)) {
    std::fs::rename(base.join("root/sets"), base.join("real")).unwrap();
    make(base);
}

fn cases() -> Vec<Case> {
    let case = |name, change, want| Case {
        name,
        change,
        want,
        needs_permissions: false,
    };
    let denied = |name, change, want| Case {
        needs_permissions: true,
        ..case(name, change, want)
    };
    vec![
        case("as made", |_| {}, Want::Listed(&["sets/a.yaml"])),
        case(
            "root missing",
            |base| std::fs::rename(base.join("root"), base.join("away")).unwrap(),
            Want::Failed(SourceError::RootUnavailable),
        ),
        case(
            "root is a file",
            |base| {
                std::fs::rename(base.join("root"), base.join("away")).unwrap();
                std::fs::write(base.join("root"), "").unwrap();
            },
            Want::Failed(SourceError::RootUnavailable),
        ),
        denied(
            "root mode 000",
            |base| mode(&base.join("root"), 0o000),
            Want::Failed(SourceError::RootUnavailable),
        ),
        denied(
            "root without the read bit",
            |base| mode(&base.join("root"), 0o100),
            Want::Failed(SourceError::RootUnavailable),
        ),
        denied(
            "prefix without the read bit",
            |base| mode(&base.join("root/sets"), 0o100),
            Want::Failed(SourceError::Denied),
        ),
        case(
            "prefix removed",
            |base| std::fs::remove_dir_all(base.join("root/sets")).unwrap(),
            Want::Listed(&[]),
        ),
        case(
            "prefix is a file",
            |base| {
                replace_prefix(base, |base| {
                    std::fs::write(base.join("root/sets"), "").unwrap();
                });
            },
            Want::Listed(&[]),
        ),
        case(
            "prefix is a looping link",
            |base| {
                replace_prefix(base, |base| {
                    symlink("sets", base.join("root/sets")).unwrap();
                });
            },
            Want::Failed(SourceError::Denied),
        ),
        case(
            "prefix is a relative link inside the root",
            |base| {
                std::fs::rename(base.join("root/sets"), base.join("root/real")).unwrap();
                symlink("real", base.join("root/sets")).unwrap();
            },
            Want::Listed(&["sets/a.yaml"]),
        ),
        case(
            "prefix is an absolute link",
            |base| {
                replace_prefix(base, |base| {
                    symlink(base.join("real"), base.join("root/sets")).unwrap();
                });
            },
            Want::Failed(SourceError::Denied),
        ),
        case(
            "prefix is a link out of the root",
            |base| {
                replace_prefix(base, |base| {
                    symlink("../real", base.join("root/sets")).unwrap();
                });
            },
            Want::Failed(SourceError::Denied),
        ),
    ]
}

#[tokio::test]
async fn a_listing_fails_or_is_empty_as_semaphores() {
    for case in cases() {
        let base = tempfile::tempdir().unwrap();
        std::fs::create_dir_all(base.path().join("root/sets")).unwrap();
        std::fs::write(base.path().join("root/sets/a.yaml"), "a").unwrap();
        (case.change)(base.path());
        // root reads any directory: there is nothing to show then
        let probe = base.path().join("probe");
        std::fs::write(&probe, "").unwrap();
        mode(&probe, 0o000);
        let privileged = std::fs::read(&probe).is_ok();
        let got = if case.needs_permissions && privileged {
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
        let want = match case.want {
            Want::Listed(keys) => Ok(keys.iter().map(|k| (*k).to_owned()).collect()),
            Want::Failed(err) => Err(err),
        };
        if let Some(got) = got {
            assert_eq!(got, want, "{}", case.name);
        }
    }
}

#[tokio::test]
async fn a_file_link_is_read_only_inside_the_root() {
    struct Case {
        name: &'static str,
        target: &'static str,
        want: Result<&'static str, SourceError>,
    }
    let cases = [
        Case {
            name: "a relative link inside",
            target: "in.yaml",
            want: Ok("in"),
        },
        Case {
            name: "a relative link out",
            target: "../out.yaml",
            want: Err(SourceError::Denied),
        },
    ];
    for case in cases {
        let base = tempfile::tempdir().unwrap();
        std::fs::create_dir(base.path().join("root")).unwrap();
        std::fs::write(base.path().join("root/in.yaml"), "in").unwrap();
        std::fs::write(base.path().join("out.yaml"), "out").unwrap();
        symlink(case.target, base.path().join("root/a.yaml")).unwrap();
        let source = FileSource::new(base.path().join("root"));
        let got = source.read("a.yaml").await.map(|object| object.body);
        assert_eq!(
            got,
            case.want.map(|s| s.as_bytes().to_vec()),
            "{}",
            case.name
        );
    }
}

#[tokio::test]
async fn a_link_planted_at_objects_is_neither_written_nor_cleared() {
    let base = tempfile::tempdir().unwrap();
    let cache = base.path().join("cache");
    let outside = base.path().join("outside");
    std::fs::create_dir(&outside).unwrap();
    // the name of an object that no snapshot names: a save removes such a file from its own directory
    let other = "0".repeat(64);
    std::fs::write(outside.join(&other), "theirs").unwrap();
    let mut state = state_dir(&cache);
    assert!(state.save(&[]).await, "the first save");
    std::fs::remove_dir(cache.join("objects")).unwrap();
    symlink(&outside, cache.join("objects")).unwrap();
    assert!(!state.save(&[]).await, "the save through the link");
    let left: Vec<String> = std::fs::read_dir(&outside)
        .unwrap()
        .map(|entry| entry.unwrap().file_name().to_string_lossy().into_owned())
        .collect();
    assert_eq!(left, [other]);
}

/// Semaphore `statedir` over `os.Root`: the directory that was locked is the one that is written and cleared, also
/// when a link to another cache directory takes its path.
#[tokio::test]
async fn a_link_that_takes_the_place_of_the_held_directory_is_not_followed() {
    let base = tempfile::tempdir().unwrap();
    let (cache, moved, theirs) = (
        base.path().join("cache"),
        base.path().join("moved"),
        base.path().join("theirs"),
    );
    // another cache directory, with an object that its snapshot does not name
    let other = "0".repeat(64);
    assert!(state_dir(&theirs).save(&[]).await, "their save");
    std::fs::write(theirs.join("objects").join(&other), "theirs").unwrap();
    let mut state = state_dir(&cache);
    assert!(state.save(&[]).await, "the first save");
    std::fs::rename(&cache, &moved).unwrap();
    symlink(&theirs, &cache).unwrap();
    std::fs::remove_file(moved.join("snapshot.json")).unwrap();
    assert!(state.save(&[]).await, "the save after the swap");
    let got = (
        theirs.join("objects").join(&other).exists(),
        moved.join("snapshot.json").exists(),
    );
    assert_eq!(got, (true, true), "theirs is left, ours is written");
}

fn record(key: String, body: usize) -> Arc<SetRecord> {
    Arc::new(SetRecord {
        name: "a".to_owned(),
        connection: "c".to_owned(),
        id: "s-000000000000".to_owned(),
        api_keys: Vec::new(),
        objects: vec![ObjectRecord {
            segments: false,
            connection: "c".to_owned(),
            key,
            body: vec![b'a'; body].into(),
            modified: None,
        }],
        modified: None,
        definition: None,
    })
}

#[tokio::test]
async fn a_copy_that_could_not_be_restored_does_not_replace_the_saved_one() {
    const OVER: usize = (16 << 20) + 1;
    struct Case {
        name: &'static str,
        key: usize,
        body: usize,
    }
    let cases = [
        Case {
            name: "the snapshot is over its bound",
            key: OVER,
            body: 1,
        },
        Case {
            name: "an object is over its bound",
            key: 1,
            body: OVER,
        },
    ];
    for case in cases {
        let base = tempfile::tempdir().unwrap();
        let cache = base.path().join("cache");
        let mut state = state_dir(&cache);
        assert!(state.save(&[]).await, "{}: the first save", case.name);
        let before = std::fs::read(cache.join("snapshot.json")).unwrap();
        let large = record("k".repeat(case.key), case.body);
        assert!(!state.save(&[large]).await, "{}", case.name);
        let after = std::fs::read(cache.join("snapshot.json")).unwrap();
        assert_eq!(after, before, "{}", case.name);
    }
}

/// Semaphore `filestore.List` over `os.Root`: a file that goes between the read of the directory and the look at it is
/// no failure of the listing. The files around it are listed, however often it comes and goes.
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
