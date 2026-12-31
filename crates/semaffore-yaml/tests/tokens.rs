//! The scanner tokens of the safe parser, by its public API.

use libyaml_rs as _;
use rstest::rstest;
use semaffore_yaml::TokenKind::{BlockEnd, Other, StreamEnd};
use semaffore_yaml::{Mark, TokenFault, TokenKind, Tokens};
use thiserror as _;

/// `want`: the first token, and the fault that stops the scanner later, if one does.
#[rstest]
#[case::a_text("a", (Other, 0), None)]
#[case::nothing("", (Other, 0), None)]
#[case::a_byte_order_mark_is_not_counted("\u{feff}a", (Other, 0), None)]
#[case::text_that_is_not_yaml_is_refused_later(
    "\"x",
    (Other, 0),
    Some(TokenFault {
        problem: "found unexpected end of stream",
        start: Some(Mark { index: 0, line: 0, column: 0 }),
    })
)]
fn new(#[case] input: &str, #[case] want: (TokenKind, usize), #[case] fault: Option<TokenFault>) {
    let mut tokens = Tokens::new(input.as_bytes()).unwrap();
    let first = tokens.next_token().map(|token| {
        token.map(|token| {
            let Mark { index, .. } = token.start;
            (token.kind, index)
        })
    });
    assert_eq!(first, Ok(Some(want)));
    let later = loop {
        match tokens.next_token() {
            Ok(Some(_)) => {}
            Ok(None) => break None,
            Err(later) => break Some(later),
        }
    };
    assert_eq!(later, fault);
}

// `want`: the kinds, and how it ended: `None` at the end of the stream, else where the faulty token starts
#[rstest]
#[case::a_block_mapping(
    "a: 1",
    &[Other, Other, Other, Other, Other, Other, BlockEnd, StreamEnd],
    "None"
)]
#[case::a_fault_of_the_scanner_the_token_that_may_be_a_key_is_held_back(
    "[] \"x",
    &[Other],
    "Some(Some(3))"
)]
#[case::a_fault_of_the_reader_has_no_place("a\u{1}", &[], "Some(None)")]
fn next_token(#[case] input: &str, #[case] kinds_want: &[TokenKind], #[case] fault_want: &str) {
    let mut tokens = Tokens::new(input.as_bytes()).unwrap();
    let mut kinds = Vec::new();
    let fault = loop {
        match tokens.next_token() {
            Ok(Some(token)) => kinds.push(token.kind),
            Ok(None) => break None,
            Err(fault) => break Some(fault.start.map(|mark| mark.index)),
        }
    };
    let fault = format!("{fault:?}");
    assert_eq!((kinds.as_slice(), fault.as_str()), (kinds_want, fault_want));
    assert!(matches!(tokens.next_token(), Ok(None)));
}
