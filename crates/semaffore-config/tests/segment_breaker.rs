//! The `breaker` block of a segment definition.

use rstest::rstest;
use semaffore_config::{SegmentsDocument, gojson};

fn read(segment: &str) -> Option<String> {
    let text = format!(
        "apiVersion: semaphore/v1\nkind: Segments\nsegments:\n  - {{name: s, {segment}}}\n"
    );
    SegmentsDocument::from_yaml_noting(&text)
        .err()
        .map(|error| error.to_string())
}

const LOOKUP: &str = "connection: c, mode: lookup";

#[rstest]
#[case::every_key(LOOKUP, "{enabled: false, failures: 3, cooldown: 2s}", true)]
#[case::an_empty_block(LOOKUP, "{}", true)]
#[case::null(LOOKUP, "null", true)]
#[case::an_unknown_key(LOOKUP, "{failure: 3}", false)]
#[case::no_failures(LOOKUP, "{failures: 0}", false)]
// zero is refused, as in `segments.resolver.default.breaker`: it does not stand for the default
#[case::a_cooldown_of_zero(LOOKUP, "{cooldown: 0s}", false)]
#[case::a_cooldown_that_is_no_duration(LOOKUP, "{cooldown: soon}", false)]
#[case::not_a_block(LOOKUP, "false", false)]
#[case::a_segment_with_no_mode("connection: c", "{failures: 3}", false)]
#[case::a_segment_of_members("members: [u]", "{failures: 3}", false)]
fn a_segment_breaker_block_is_read_strictly(
    #[case] head: &str,
    #[case] block: &str,
    #[case] accepted: bool,
) {
    let error = read(&format!("{head}, breaker: {block}"));
    assert_eq!(error.is_none(), accepted, "{error:?}");
}

// a length outside a Go duration could not be read back from what it is written as
#[rstest]
#[case::zero(0, false)]
#[case::one_nanosecond(1, true)]
#[case::the_longest(i64::MAX.unsigned_abs(), true)]
#[case::one_past_the_longest(i64::MAX.unsigned_abs().saturating_add(1), false)]
fn a_length_that_no_duration_string_holds_is_refused(#[case] nanos: u64, #[case] held: bool) {
    let made = semaffore_config::Duration::of(std::time::Duration::from_nanos(nanos));
    assert_eq!(made.is_some(), held);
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
