//! The text helpers.

use proptest::prelude::*;
use rstest::rstest;
use std::fmt::Write as _;

#[rstest]
#[case::nothing(&[], "")]
#[case::both_halves(&[0x0a, 0xff], "0aff")]
#[case::zeros_are_kept(&[0, 1], "0001")]
#[case::lower_case(&[0xab, 0xcd, 0xef], "abcdef")]
fn hex(#[case] bytes: &[u8], #[case] want: &str) {
    assert_eq!(semaffore_core::hex(bytes), want);
}

proptest! {
    #![proptest_config(semaffore_testhelpers::proptest_config!(300))]

    /// Every length around the vector widths: two lower-case digits for each byte.
    #[test]
    fn hex_is_two_digits_for_each_byte(bytes in proptest::collection::vec(any::<u8>(), 0..100)) {
        let mut want = String::new();
        for byte in &bytes {
            write!(want, "{byte:02x}")?;
        }
        prop_assert_eq!(semaffore_core::hex(&bytes), want);
    }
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

/// A text long enough for the vector check, with `bad` written at `at`.
fn long(at: usize, bad: &[u8]) -> Vec<u8> {
    let mut body = "a".repeat(512).into_bytes();
    body.splice(at..at, bad.iter().copied());
    body
}

/// The place of the first byte that is not UTF-8 is the one `std` gives, also behind the vector check.
#[rstest]
#[case::short_text(b"ok".to_vec(), Ok(2))]
#[case::long_text(long(0, b""), Ok(512))]
#[case::long_text_not_ascii(long(300, "é".as_bytes()), Ok(514))]
#[case::short_and_invalid(b"o\xffk".to_vec(), Err(1))]
#[case::invalid_first(long(0, b"\xff"), Err(0))]
#[case::invalid_behind_a_long_start(long(300, b"\xff"), Err(300))]
#[case::cut_sequence_at_the_end(long(512, b"\xc3"), Err(512))]
fn utf8(#[case] body: Vec<u8>, #[case] want: Result<usize, usize>) {
    let got = semaffore_core::utf8(&body)
        .map(str::len)
        .map_err(|error| error.valid_up_to());
    assert_eq!(got, want);
}

#[rstest]
#[case::long_text(long(0, b""), true)]
#[case::invalid_behind_a_long_start(long(300, b"\xff"), false)]
fn long_document(#[case] body: Vec<u8>, #[case] read: bool) {
    assert_eq!(semaffore_core::document(&body).is_some(), read);
}
