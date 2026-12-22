//! The events of the safe parser, by its public API.

use libyaml_rs as _;
use semaffore_yaml::{CollectionStyle, Error, Event, Mark, Parser, ScalarStyle, TokenKind, Tokens};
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

#[test]
fn event_sequences() {
    let rows: [(&str, &str); 9] = [
        ("", "+S -S"),
        ("a: 1", "+S +D +M =:a =:1 -M -D -S"),
        ("- 'a'\n- \"b\\0c\"", "+S +D +Q ='a =\"b\\0c -Q -D -S"),
        ("[a, {b: c}]", "+S +D +Qf =:a +Mf =:b =:c -M -Q -D -S"),
        (
            "a: |\n  x\nb: >\n  y\n",
            "+S +D +M =:a =|x\\n =:b =>y\\n -M -D -S",
        ),
        (
            "&m !!map {k: &s !t v, l: *s}",
            "+S +D +Mf&m<tag:yaml.org,2002:map> =:k =&s<!t>:v =:l *s -M -D -S",
        ),
        (
            "!!seq &q [x]",
            "+S +D +Qf&q<tag:yaml.org,2002:seq> =:x -Q -D -S",
        ),
        ("--- a\n--- b\n", "+S +D =:a -D +D =:b -D -S"),
        (
            "%TAG !e! tag:e,1:\n--- !e!x é\n",
            "+S +D =<tag:e,1:x>:é -D -S",
        ),
    ];
    for (text, want) in rows {
        assert_eq!(events(text.as_bytes()), (want.to_owned(), None), "{text:?}");
    }
}

#[test]
fn marks() {
    let mut parser = Parser::new(b"a:\n  - bb").ok();
    let mut found = None;
    while let Some(Ok(Some(marked))) = parser.as_mut().map(Parser::next_event) {
        if matches!(&marked.event, Event::Scalar { value, .. } if value == "bb") {
            found = Some((marked.start, marked.end));
        }
    }
    let mark = |index, line, column| Mark {
        index,
        line,
        column,
    };
    assert_eq!(found, Some((mark(7, 1, 4), mark(9, 1, 6))));
}

#[test]
fn error_cases() {
    let rows: [(&[u8], &str, bool); 7] = [
        (b"a: [1", "did not find expected ',' or ']'", true),
        (b"a: \"x", "found unexpected end of stream", true),
        (
            b"\ta: 1",
            "found character that cannot start any token",
            true,
        ),
        (
            b"a: b: c",
            "mapping values are not allowed in this context",
            true,
        ),
        (b"a: \xff", "invalid leading UTF-8 octet", false),
        // these two made `libyaml-safer` panic
        (b"\"\\", "found unknown escape character", true),
        (b"f: \"\\", "found unknown escape character", true),
    ];
    for (text, problem, marked) in rows {
        let (_, error) = events(text);
        let Some(Error::Syntax { problem: got, mark }) = error else {
            assert_eq!(error, None, "a syntax error for {text:?}");
            continue;
        };
        assert_eq!((got, mark.is_some()), (problem, marked), "{text:?}");
    }
}

#[test]
fn tag_that_is_not_utf8() {
    let (_, error) = events(b"!%C0%AF x");
    assert!(
        matches!(error, Some(Error::NotUtf8 { .. } | Error::Syntax { .. })),
        "{error:?}"
    );
}

#[test]
fn dropped_in_the_middle() {
    let text = "%TAG !e! tag:e,1:\n--- &m\nk: [&a !e!x v, *a, {b: 'c'}]\n";
    let (all, error) = events(text.as_bytes());
    assert_eq!(error, None);
    for stop in 0..=all.split(' ').count() {
        let parser = Parser::new(text.as_bytes()).ok();
        // moved, so that the parser is used from another place than the one that made it
        let mut moved = Vec::from_iter(parser);
        if let Some(parser) = moved.first_mut() {
            for _ in 0..stop {
                assert!(parser.next_event().is_ok());
            }
        }
    }
}

#[test]
fn tokens() {
    struct Case {
        name: &'static str,
        input: &'static str,
        /// The kinds, and how it ended: `None` at the end of the stream, else where the faulty token starts.
        want: (&'static [TokenKind], &'static str),
    }
    use TokenKind::{BlockEnd, Other, StreamEnd};
    let cases = [
        Case {
            name: "a block mapping",
            input: "a: 1",
            want: (
                &[
                    Other, Other, Other, Other, Other, Other, BlockEnd, StreamEnd,
                ],
                "None",
            ),
        },
        Case {
            name: "a fault of the scanner: the token that may be a key is held back",
            input: "[] \"x",
            want: (&[Other], "Some(Some(3))"),
        },
        Case {
            name: "a fault of the reader has no place",
            input: "a\u{1}",
            want: (&[], "Some(None)"),
        },
    ];
    for Case { name, input, want } in cases {
        let Ok(mut tokens) = Tokens::new(input.as_bytes()) else {
            panic!("{name}: no scanner");
        };
        let mut kinds = Vec::new();
        let fault = loop {
            match tokens.next_token() {
                Ok(Some(token)) => kinds.push(token.kind),
                Ok(None) => break None,
                Err(fault) => break Some(fault.start.map(|mark| mark.index)),
            }
        };
        let fault = format!("{fault:?}");
        assert_eq!((kinds.as_slice(), fault.as_str()), want, "{name}");
        assert!(matches!(tokens.next_token(), Ok(None)), "{name}");
    }
}
