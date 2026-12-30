//! A sample of an encoded corpus takes the rows that the same sample of the plain text takes.

use base64::Engine as _;
use base64::engine::general_purpose::STANDARD;
use rstest::rstest;
use semaffore_testhelpers::{spread_encoded_lines, spread_lines};

/// `text` as `base64 -w 76` writes it.
fn encoded(text: &str) -> String {
    STANDARD
        .encode(text)
        .as_bytes()
        .chunks(76)
        .flat_map(|line| line.iter().copied().chain(*b"\n"))
        .map(char::from)
        .collect()
}

#[rstest]
#[case::empty("", 3)]
#[case::one_row("a\n", 3)]
#[case::no_newline_at_the_end("a\nb", 2)]
#[case::empty_rows("a\n\n\nb\n", 6)]
#[case::every_byte("ab\ncd\nef\n", 100)]
#[case::rows_over_several_lines(&format!("{}\n", "x".repeat(200)).repeat(9), 4)]
#[case::a_row_per_line_of_57_bytes(&format!("{}\n", "y".repeat(56)).repeat(9), 9)]
#[case::characters_cut_between_lines(&format!("{}\n", "é".repeat(100)).repeat(7), 5)]
fn spread_encoded_lines_takes_the_rows_of_spread_lines(#[case] text: &str, #[case] rows: usize) {
    let got = spread_encoded_lines(&encoded(text), rows);
    let want = spread_lines(text, rows).into_iter().map(str::to_owned);
    assert_eq!(got, Some(want.collect()));
}
