//! The `breaker` block of a segment definition.

use semaffore_config::{ConfigError, SegmentsDocument, gojson};

fn read(segment: &str) -> Option<ConfigError> {
    let text = format!(
        "apiVersion: semaphore/v1\nkind: Segments\nsegments:\n  - {{name: s, {segment}}}\n"
    );
    SegmentsDocument::from_yaml_noting(&text).err()
}

/// The variant of a refusal and where it says the fault is: the field path, or the line of a value that does not
/// decode, whose text is never told.
fn refusal(error: ConfigError) -> (&'static str, String) {
    match error {
        ConfigError::Invalid { path, .. } => ("invalid", path),
        ConfigError::Read(fault) => ("read", fault.to_string()),
        other => ("other", other.to_string()),
    }
}

#[test]
fn a_segment_breaker_block_is_read_strictly() {
    let lookup = "connection: c, mode: lookup";
    let decode = Some(("read", "decode error at line 4"));
    let at = |path| Some(("invalid", path));
    let rows = [
        (lookup, "{enabled: false, failures: 3, cooldown: 2s}", None),
        (lookup, "{}", None),
        (lookup, "null", None),
        (lookup, "{failure: 3}", decode),
        (lookup, "{failures: 0}", at("segments[0].breaker.failures")),
        // zero is refused, as in `segments.resolver.default.breaker`: it does not stand for the default
        (lookup, "{cooldown: 0s}", decode),
        (lookup, "{cooldown: soon}", decode),
        (lookup, "false", decode),
        ("connection: c", "{failures: 3}", at("segments[0].breaker")),
        ("members: [u]", "{failures: 3}", at("segments[0].breaker")),
    ];
    for (head, block, want) in rows {
        let got = read(&format!("{head}, breaker: {block}")).map(refusal);
        let got = got.as_ref().map(|(variant, at)| (*variant, at.as_str()));
        assert_eq!(got, want, "{head} {block}");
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
