//! The text helpers.

use rstest::rstest;

#[rstest]
#[case::nothing(&[], "")]
#[case::both_halves(&[0x0a, 0xff], "0aff")]
#[case::zeros_are_kept(&[0, 1], "0001")]
#[case::lower_case(&[0xab, 0xcd, 0xef], "abcdef")]
fn hex(#[case] bytes: &[u8], #[case] want: &str) {
    assert_eq!(semaffore_core::hex(bytes), want);
}

#[rstest]
#[case::utf8(b"ok".as_slice(), Some("ok"))]
#[case::empty(b"".as_slice(), Some(""))]
#[case::the_utf8_mark_stays(b"\xef\xbb\xbfok".as_slice(), Some("\u{feff}ok"))]
#[case::utf16_little(b"\xff\xfeo\0k\0".as_slice(), Some("\u{feff}ok"))]
#[case::utf16_big(b"\xfe\xff\0o\0k".as_slice(), Some("\u{feff}ok"))]
#[case::two_utf8_marks(b"\xef\xbb\xbf\xef\xbb\xbfok".as_slice(), None)]
#[case::two_utf16_marks(b"\xff\xfe\xff\xfeo\0k\0".as_slice(), None)]
#[case::two_utf16_marks_found_by_fuzzing(
    b"\xff\xfe\xff\xfe\0\xbd\xff\xff\x61\0:\0a\0:\0 \0@\0".as_slice(),
    None
)]
#[case::utf16_of_an_odd_length(b"\xff\xfeo".as_slice(), None)]
#[case::utf16_lone_surrogate(b"\xff\xfe\x00\xd8".as_slice(), None)]
#[case::neither(b"o\xffk".as_slice(), None)]
fn document(#[case] body: &[u8], #[case] want: Option<&str>) {
    assert_eq!(semaffore_core::document(body).as_deref(), want);
}
