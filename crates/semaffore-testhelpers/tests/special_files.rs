//! `make_fifo` and `make_socket`.

use std::os::unix::fs::FileTypeExt as _;
use std::path::Path;

use rstest::rstest;
use semaffore_testhelpers::{make_fifo, make_socket};

#[rstest]
#[case::a_fifo(make_fifo, true)]
#[case::a_socket(make_socket, false)]
#[test]
fn made(#[case] make: fn(&Path) -> bool, #[case] fifo: bool) {
    let folder = tempfile::tempdir().unwrap();
    let path = folder.path().join("made");
    assert!(make(&path));
    let kind = std::fs::symlink_metadata(&path).unwrap().file_type();
    assert_eq!((kind.is_fifo(), kind.is_socket()), (fifo, !fifo));
}
