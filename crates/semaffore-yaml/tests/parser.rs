//! The events of the safe parser, by its public API.

use libyaml_rs as _;
use rstest::rstest;
use semaffore_yaml::{CollectionStyle, Error, Event, Mark, Parser, ScalarStyle};
use thiserror as _;

/// The events of `text` in a short form, and the error that ended them.
fn events(text: &[u8]) -> (String, Option<Error>) {
    let mut out = Vec::new();
    let mut parser = match Parser::new(text) {
        Ok(parser) => parser,
        Err(error) => return (String::new(), Some(error)),
    };
    let error = loop {
        match parser.next_event() {
            Ok(Some(marked)) => out.push(short(&marked.event)),
            Ok(None) => break None,
            Err(error) => break Some(error),
        }
    };
    // nothing follows the end or an error
    assert_eq!(parser.next_event(), Ok(None));
    (out.join(" "), error)
}

fn props(anchor: Option<&String>, tag: Option<&String>) -> String {
    let anchor = anchor.map_or_default(|a| format!("&{a}"));
    let tag = tag.map_or_default(|t| format!("<{t}>"));
    format!("{anchor}{tag}")
}

fn short(event: &Event) -> String {
    let flow = |style: &CollectionStyle| {
        if *style == CollectionStyle::Flow {
            "f"
        } else {
            ""
        }
    };
    match event {
        Event::StreamStart => "+S".to_owned(),
        Event::StreamEnd => "-S".to_owned(),
        Event::DocumentStart { .. } => "+D".to_owned(),
        Event::DocumentEnd => "-D".to_owned(),
        Event::Alias { anchor } => format!("*{anchor}"),
        Event::Scalar {
            anchor,
            tag,
            value,
            style,
        } => {
            let style = match style {
                ScalarStyle::Plain => ':',
                ScalarStyle::SingleQuoted => '\'',
                ScalarStyle::DoubleQuoted => '"',
                ScalarStyle::Literal => '|',
                ScalarStyle::Folded => '>',
            };
            format!(
                "={}{style}{}",
                props(anchor.as_ref(), tag.as_ref()),
                value.escape_debug()
            )
        }
        Event::SequenceStart { anchor, tag, style } => {
            format!("+Q{}{}", flow(style), props(anchor.as_ref(), tag.as_ref()))
        }
        Event::SequenceEnd => "-Q".to_owned(),
        Event::MappingStart { anchor, tag, style } => {
            format!("+M{}{}", flow(style), props(anchor.as_ref(), tag.as_ref()))
        }
        Event::MappingEnd => "-M".to_owned(),
    }
}

/// The bytes of `text` in UTF-16, little end first, behind the byte order mark.
fn utf16(text: &str) -> Vec<u8> {
    std::iter::once(0xFEFF)
        .chain(text.encode_utf16())
        .flat_map(u16::to_le_bytes)
        .collect()
}

#[rstest]
#[case::a_text(b"a: 1".to_vec(), "+S +D +M =:a =:1 -M -D -S", None)]
#[case::nothing(Vec::new(), "+S -S", None)]
#[case::utf_16_with_its_byte_order_mark(utf16("a: é"), "+S +D +M =:a =:é -M -D -S", None)]
#[case::text_that_is_not_yaml_is_refused_later(
    b"a: [1".to_vec(),
    "+S +D +M =:a +Qf =:1",
    Some(Error::Syntax {
        problem: "did not find expected ',' or ']'",
        mark: Some(Mark { index: 5, line: 1, column: 0 }),
    })
)]
fn new(#[case] input: Vec<u8>, #[case] want: &str, #[case] error: Option<Error>) {
    let fresh = Parser::new(&input).map(|parser| format!("{parser:?}"));
    assert_eq!(fresh.as_deref(), Ok("Parser { done: false, .. }"));
    assert_eq!(events(&input), (want.to_owned(), error));
}

#[rstest]
#[case::empty(b"", "+S -S")]
#[case::a_mapping(b"a: 1", "+S +D +M =:a =:1 -M -D -S")]
#[case::quoted_scalars(b"- 'a'\n- \"b\\0c\"", "+S +D +Q ='a =\"b\\0c -Q -D -S")]
#[case::flow_collections(b"[a, {b: c}]", "+S +D +Qf =:a +Mf =:b =:c -M -Q -D -S")]
#[case::block_scalars(b"a: |\n  x\nb: >\n  y\n", "+S +D +M =:a =|x\\n =:b =>y\\n -M -D -S")]
#[case::anchors_tags_and_an_alias(
    b"&m !!map {k: &s !t v, l: *s}",
    "+S +D +Mf&m<tag:yaml.org,2002:map> =:k =&s<!t>:v =:l *s -M -D -S"
)]
#[case::a_tag_before_an_anchor(b"!!seq &q [x]", "+S +D +Qf&q<tag:yaml.org,2002:seq> =:x -Q -D -S")]
#[case::two_documents(b"--- a\n--- b\n", "+S +D =:a -D +D =:b -D -S")]
#[case::a_tag_directive("%TAG !e! tag:e,1:\n--- !e!x é\n".as_bytes(), "+S +D =<tag:e,1:x>:é -D -S")]
fn next_event(#[case] text: &[u8], #[case] want: &str) {
    assert_eq!(events(text), (want.to_owned(), None));
}

/// A syntax error: its problem, and whether it has a position.
#[rstest]
#[case::an_unclosed_list(b"a: [1", "did not find expected ',' or ']'", true)]
#[case::an_unclosed_quote(b"a: \"x", "found unexpected end of stream", true)]
#[case::a_leading_tab(b"\ta: 1", "found character that cannot start any token", true)]
#[case::a_second_colon(b"a: b: c", "mapping values are not allowed in this context", true)]
#[case::a_byte_that_is_not_utf8(b"a: \xff", "invalid leading UTF-8 octet", false)]
// made `libyaml-safer` panic
#[case::an_escape_at_the_end(b"\"\\", "found unknown escape character", true)]
#[case::an_escape_at_the_end_of_a_value(b"f: \"\\", "found unknown escape character", true)]
fn next_event_fails(#[case] text: &[u8], #[case] problem: &str, #[case] marked: bool) {
    let (_, error) = events(text);
    let got = match &error {
        Some(Error::Syntax { problem, mark }) => Some((*problem, mark.is_some())),
        _ => None,
    };
    assert_eq!(got, Some((problem, marked)), "{error:?}");
}

/// Where the scalar with this value starts and ends.
#[rstest]
#[case::marks(b"a:\n  - bb", "bb", (7, 1, 4), (9, 1, 6))]
fn next_event_marks(
    #[case] text: &[u8],
    #[case] wanted: &str,
    #[case] start: (usize, usize, usize),
    #[case] end: (usize, usize, usize),
) {
    let mut parser = Parser::new(text).ok();
    let mut found = None;
    while let Some(Ok(Some(marked))) = parser.as_mut().map(Parser::next_event) {
        if matches!(&marked.event, Event::Scalar { value, .. } if value == wanted) {
            found = Some((marked.start, marked.end));
        }
    }
    let mark = |(index, line, column)| Mark {
        index,
        line,
        column,
    };
    assert_eq!(found, Some((mark(start), mark(end))));
}

/// A tag that is no UTF-8 is an error of either kind.
#[rstest]
#[case::tag_that_is_not_utf8(b"!%C0%AF x")]
fn next_event_tag_not_utf8(#[case] text: &[u8]) {
    let (_, error) = events(text);
    assert!(
        matches!(error, Some(Error::NotUtf8 { .. } | Error::Syntax { .. })),
        "{error:?}"
    );
}

/// The parser may be moved and dropped after any number of events.
#[rstest]
#[case::dropped_in_the_middle(b"%TAG !e! tag:e,1:\n--- &m\nk: [&a !e!x v, *a, {b: 'c'}]\n")]
fn next_event_dropped(#[case] text: &[u8]) {
    let (all, error) = events(text);
    assert_eq!(error, None);
    for stop in 0..=all.split(' ').count() {
        let parser = Parser::new(text).ok();
        // moved, so that the parser is used from another place than the one that made it
        let mut moved = Vec::from_iter(parser);
        if let Some(parser) = moved.first_mut() {
            for _ in 0..stop {
                assert!(parser.next_event().is_ok());
            }
        }
    }
}
