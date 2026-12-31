//! What the file source says about a root, a set prefix and a link (semaphore `filestore`, each row run there): a
//! failure keeps what was read, an empty listing removes it.

#![cfg(test)]

use rstest::rstest;
use semaffore_testhelpers::FixedClock;
use std::os::unix::fs::{PermissionsExt as _, symlink};
use std::path::Path;

use semaffore_core::{ObjectRecord, SetRecord, SnapshotCache as _, Source as _, SourceError};
use semaffore_file::{FileSource, StateDir};
use std::sync::Arc;

fn state_dir(dir: &Path) -> StateDir {
    StateDir::new(dir, Arc::new(FixedClock(jiff::Timestamp::UNIX_EPOCH)))
}

fn mode(path: &Path, mode: u32) {
    std::fs::set_permissions(path, std::fs::Permissions::from_mode(mode)).unwrap();
}

fn replace_prefix(base: &Path, make: fn(&Path)) {
    std::fs::rename(base.join("root/sets"), base.join("real")).unwrap();
    make(base);
}

/// Whether a mode of 000 keeps the test from reading.
#[derive(Clone, Copy)]
enum Needs {
    Nothing,
    Permissions,
}

/// A change to the directory that holds the root.
struct Change(fn(&Path));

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
async fn a_listing_fails_or_is_empty_as_semaphores(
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

#[rstest]
#[case::a_relative_link_inside("in.yaml", Ok("in"))]
#[case::a_relative_link_out("../out.yaml", Err(SourceError::Denied))]
#[tokio::test]
async fn a_file_link_is_read_only_inside_the_root(
    #[case] target: &str,
    #[case] want: Result<&str, SourceError>,
) {
    let base = tempfile::tempdir().unwrap();
    std::fs::create_dir(base.path().join("root")).unwrap();
    std::fs::write(base.path().join("root/in.yaml"), "in").unwrap();
    std::fs::write(base.path().join("out.yaml"), "out").unwrap();
    symlink(target, base.path().join("root/a.yaml")).unwrap();
    let source = FileSource::new(base.path().join("root"));
    let got = source.read("a.yaml").await.map(|object| object.body);
    assert_eq!(got, want.map(|s| s.as_bytes().to_vec()));
}

#[rstest]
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
#[rstest]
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
        source: None,
    })
}

/// One byte over the bound of 16 MiB.
const OVER: usize = (16 << 20) + 1;

#[rstest]
#[case::the_snapshot_is_over_its_bound(OVER, 1)]
#[case::an_object_is_over_its_bound(1, OVER)]
#[tokio::test]
async fn a_copy_that_could_not_be_restored_does_not_replace_the_saved_one(
    #[case] key: usize,
    #[case] body: usize,
) {
    let base = tempfile::tempdir().unwrap();
    let cache = base.path().join("cache");
    let mut state = state_dir(&cache);
    assert!(state.save(&[]).await, "the first save");
    let before = std::fs::read(cache.join("snapshot.json")).unwrap();
    let large = record("k".repeat(key), body);
    assert!(!state.save(&[large]).await);
    let after = std::fs::read(cache.join("snapshot.json")).unwrap();
    assert_eq!(after, before);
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
