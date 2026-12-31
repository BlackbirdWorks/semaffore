//! `FileId::new`: a segments file by its place and content.

use rstest::rstest;
use semaffore_core::FileId;

// Whether two ids are the same file.
#[rstest]
#[case::the_same(("v", "a.yaml", "x"), true)]
#[case::another_connection(("w", "a.yaml", "x"), false)]
#[case::another_key(("v", "b.yaml", "x"), false)]
#[case::another_content(("v", "a.yaml", "y"), false)]
fn new(#[case] other: (&str, &str, &str), #[case] same: bool) {
    let (connection, key, body) = other;
    let id = FileId::new(connection, key, body.as_bytes());
    assert_eq!(id == FileId::new("v", "a.yaml", b"x"), same);
}
