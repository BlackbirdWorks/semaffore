//! What the file source says about a root, a set prefix and a link (semaphore `filestore`, each row run there): a
//! failure keeps what was read, an empty listing removes it.

#![cfg(test)]

use std::os::unix::fs::{PermissionsExt as _, symlink};
use std::path::Path;

use semaffore_core::cache::Clock;
use semaffore_core::cache::SnapshotCache as _;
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

fn state_dir(dir: &std::path::Path) -> StateDir {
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
