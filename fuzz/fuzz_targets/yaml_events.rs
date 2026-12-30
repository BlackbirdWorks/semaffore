#![no_main]

//! Fuzz target for `semaffore_yaml` (events and tokens) on raw bytes, and for `semaffore_core::document`: a text
//! gives the same events in UTF-8 and in UTF-16.

use libfuzzer_sys::fuzz_target;
use semaffore_core::document;
use semaffore_yaml::{Event, Mark, Parser, Tokens};

type Placed = (Event, (usize, usize), (usize, usize));

/// The place without the byte index, which depends on the encoding.
const fn place(mark: Mark) -> (usize, usize) {
    (mark.line, mark.column)
}

/// Every event up to the end or the fault; `None` after a fault.
fn events(input: &[u8]) -> Option<Vec<Placed>> {
    let mut parser = Parser::new(input).ok()?;
    let mut read = Vec::new();
    let mut open = 0_usize;
    let whole = loop {
        match parser.next_event() {
            Ok(Some(marked)) => {
                match &marked.event {
                    Event::DocumentStart { .. }
                    | Event::SequenceStart { .. }
                    | Event::MappingStart { .. } => open += 1,
                    Event::DocumentEnd | Event::SequenceEnd | Event::MappingEnd => {
                        assert!(open > 0, "an end without a start");
                        open -= 1;
                    }
                    Event::StreamStart => assert!(read.is_empty(), "a second stream"),
                    Event::StreamEnd | Event::Alias { .. } | Event::Scalar { .. } => {}
                }
                read.push((marked.event, place(marked.start), place(marked.end)));
            }
            Ok(None) => break true,
            Err(_) => break false,
        }
    };
    assert_eq!(parser.next_event(), Ok(None), "an event after the end");
    if !whole {
        return None;
    }
    assert_eq!(open, 0, "a start without an end");
    assert!(
        matches!(read.last(), Some((Event::StreamEnd, ..))),
        "no end of the stream"
    );
    Some(read)
}

/// Whether every token reads.
fn scans(input: &[u8]) -> bool {
    let Ok(mut tokens) = Tokens::new(input) else {
        return false;
    };
    let whole = loop {
        match tokens.next_token() {
            Ok(Some(_)) => {}
            Ok(None) => break true,
            Err(_) => break false,
        }
    };
    assert_eq!(tokens.next_token(), Ok(None), "a token after the end");
    whole
}

/// The text of a document, read with the UTF-16 decoder of the standard library.
fn reference(body: &[u8]) -> Option<String> {
    let units = |read: fn([u8; 2]) -> u16| {
        let pairs: Vec<u16> = body
            .chunks(2)
            .map(|pair| pair.try_into().ok().map(read))
            .collect::<Option<_>>()?;
        String::from_utf16(&pairs).ok()
    };
    if body.starts_with(&[0xff, 0xfe]) {
        units(u16::from_le_bytes)
    } else if body.starts_with(&[0xfe, 0xff]) {
        units(u16::from_be_bytes)
    } else {
        String::from_utf8(body.to_vec()).ok()
    }
}

fuzz_target!(|data: &[u8]| {
    let read = events(data);
    // the parser takes its events from these tokens
    assert!(
        read.is_none() || scans(data),
        "events without readable tokens"
    );

    let text = document(data);
    assert_eq!(text.as_deref(), reference(data).as_deref());

    let Some(text) = text else {
        return;
    };
    if text.starts_with('\u{feff}') {
        return;
    }
    let marked = format!("\u{feff}{text}");
    for bytes in [u16::to_le_bytes, u16::to_be_bytes] {
        let wide: Vec<u8> = marked.encode_utf16().flat_map(bytes).collect();
        assert_eq!(document(&wide).as_deref(), Some(marked.as_str()));
        assert_eq!(events(&wide), read, "UTF-16 reads differently: {text:?}");
        assert_eq!(scans(&wide), scans(data));
    }
});
