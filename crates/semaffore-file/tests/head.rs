//! Looking for one file asks for that file only (semaphore `filestore.Store.Head`): an unreadable directory beside it
//! does not fail the look, while a listing that walks over it does, as in semaphore.

use std::os::unix::fs::PermissionsExt as _;

use semaffore_core::source::Source as _;
use semaffore_file::FileSource;

struct Case {
    name: &'static str,
    key: &'static str,
    want: &'static [&'static str],
}

#[tokio::test]
async fn an_unreadable_directory_does_not_fail_the_look_for_one_file() {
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
    let source = FileSource::new(dir.path());
    let cases = [
        Case {
            name: "a file at the root",
            key: "a.yaml",
            want: &["a.yaml"],
        },
        Case {
            name: "a file in a directory",
            key: "control/a.yaml",
            want: &["control/a.yaml"],
        },
        Case {
            name: "a file that is not there",
            key: "control/b.yaml",
            want: &[],
        },
        Case {
            name: "a directory is no file",
            key: "control",
            want: &[],
        },
    ];
    for case in cases {
        let found: Vec<String> = source
            .head(case.key)
            .await
            .0
            .unwrap()
            .into_iter()
            .map(|object| object.key)
            .collect();
        assert_eq!(found, case.want, "{}", case.name);
    }
    std::fs::set_permissions(
        dir.path().join("more"),
        std::fs::Permissions::from_mode(0o700),
    )
    .unwrap();
}
