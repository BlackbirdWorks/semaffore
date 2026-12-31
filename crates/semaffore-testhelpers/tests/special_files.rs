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
    let folder = std::env::temp_dir().join(format!("semaffore-made-{}-{fifo}", std::process::id()));
    std::fs::create_dir_all(&folder).unwrap();
    let path = folder.join("made");
    assert!(make(&path));
    let kind = std::fs::symlink_metadata(&path).unwrap().file_type();
    assert_eq!((kind.is_fifo(), kind.is_socket()), (fifo, !fifo));
    std::fs::remove_dir_all(folder).unwrap();
}
