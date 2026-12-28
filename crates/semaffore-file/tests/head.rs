//! Looking for one file asks for that file only (semaphore `filestore.Store.Head`): an unreadable directory beside it
//! does not fail the look, while a listing that walks over it does, as in semaphore.

use std::os::unix::fs::PermissionsExt as _;

use rstest::rstest;
use semaffore_core::{Source as _, SourceError};
use semaffore_file::FileSource;

#[rstest]
#[case::a_file_at_the_root("a.yaml", &["a.yaml"])]
#[case::a_file_in_a_directory("control/a.yaml", &["control/a.yaml"])]
#[case::a_file_that_is_not_there("control/b.yaml", &[])]
#[case::a_directory_is_no_file("control", &[])]
#[tokio::test]
async fn an_unreadable_directory_does_not_fail_the_look_for_one_file(
    #[case] key: &str,
    #[case] want: &[&str],
) {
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

/// A bucket takes a key literally: a leading empty or `.` segment names nothing and lists nothing. The `file` source of
/// the relay refuses such a key as before.
#[rstest]
#[case::a_dot_segment("./control/a.yaml", "./control/")]
#[case::an_empty_segment("/control/a.yaml", "/control/")]
#[tokio::test]
async fn a_leading_empty_or_dot_segment_is_as_in_a_bucket(#[case] key: &str, #[case] prefix: &str) {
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
