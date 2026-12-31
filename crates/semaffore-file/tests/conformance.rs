//! The port rows of `semaffore-testhelpers` against the file source.

#![cfg(test)]

use rstest::rstest;
use semaffore_file::FileSource;
use semaffore_testhelpers::conformance;

#[rstest]
#[tokio::test]
async fn the_file_source_passes_the_source_rows() {
    let root = tempfile::tempdir().unwrap();
    for (key, body) in conformance::SOURCE_OBJECTS {
        let path = root.path().join(key);
        std::fs::create_dir_all(path.parent().unwrap()).unwrap();
        std::fs::write(path, body).unwrap();
    }
    conformance::source(&FileSource::new(root.path().to_str().unwrap())).await;
}
