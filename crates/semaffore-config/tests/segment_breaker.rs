//! The `breaker` block of a segment definition.

use semaffore_config::{SegmentsDocument, gojson};

fn read(segment: &str) -> Option<String> {
    let text = format!(
        "apiVersion: semaphore/v1\nkind: Segments\nsegments:\n  - {{name: s, {segment}}}\n"
    );
    SegmentsDocument::from_yaml_noting(&text)
        .err()
        .map(|error| error.to_string())
}

#[test]
fn a_segment_breaker_block_is_read_strictly() {
    let lookup = "connection: c, mode: lookup";
    let rows = [
        (lookup, "{enabled: false, failures: 3, cooldown: 2s}", true),
        (lookup, "{}", true),
        (lookup, "null", true),
        (lookup, "{failure: 3}", false),
        (lookup, "{failures: 0}", false),
        // zero is refused, as in `segments.resolver.default.breaker`: it does not stand for the default
        (lookup, "{cooldown: 0s}", false),
        (lookup, "{cooldown: soon}", false),
        (lookup, "false", false),
        ("connection: c", "{failures: 3}", false),
        ("members: [u]", "{failures: 3}", false),
    ];
    for (head, block, accepted) in rows {
        let error = read(&format!("{head}, breaker: {block}"));
        assert_eq!(error.is_none(), accepted, "{head} {block}: {error:?}");
    }
}

// a length outside a Go duration could not be read back from what it is written as
#[test]
fn a_length_that_no_duration_string_holds_is_refused() {
    let longest = u64::try_from(i64::MAX).unwrap();
    let rows = [(0, false), (1, true), (longest, true), (longest + 1, false)];
    for (nanos, held) in rows {
        let made = semaffore_config::Duration::of(std::time::Duration::from_nanos(nanos));
        assert_eq!(made.is_some(), held, "{nanos}");
    }
}

// semaphore has no such key: the JSON of a definition, whose hash is its identity on both relays, leaves it out
#[test]
fn a_breaker_block_is_no_part_of_the_identity_of_a_definition() {
    let json = |block: &str| {
        let text = format!(
            "apiVersion: semaphore/v1\nkind: Segments\nsegments:\n  - {{name: s, connection: c, mode: lookup{block}}}\n"
        );
        let (document, _) = SegmentsDocument::from_yaml_noting(&text).unwrap();
        gojson::to_vec(&document.segments[0]).unwrap()
    };
    assert_eq!(json(", breaker: {enabled: false}"), json(""));
}
