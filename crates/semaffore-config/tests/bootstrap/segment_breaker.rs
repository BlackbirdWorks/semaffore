//! The `breaker` block of a segment definition.

use rstest::rstest;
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

const LOOKUP: &str = "connection: c, mode: lookup";
const DECODE: Option<(&str, &str)> = Some(("read", "decode error at line 4"));
const FAILURES: Option<(&str, &str)> = Some(("invalid", "segments[0].breaker.failures"));
const BREAKER: Option<(&str, &str)> = Some(("invalid", "segments[0].breaker"));

#[rstest]
#[case::every_key(LOOKUP, "{enabled: false, failures: 3, cooldown: 2s}", None)]
#[case::an_empty_block(LOOKUP, "{}", None)]
#[case::null(LOOKUP, "null", None)]
#[case::an_unknown_key(LOOKUP, "{failure: 3}", DECODE)]
#[case::no_failures(LOOKUP, "{failures: 0}", FAILURES)]
// zero is refused, as in `segments.resolver.default.breaker`: it does not stand for the default
#[case::a_cooldown_of_zero(LOOKUP, "{cooldown: 0s}", DECODE)]
#[case::a_cooldown_that_is_no_duration(LOOKUP, "{cooldown: soon}", DECODE)]
#[case::not_a_block(LOOKUP, "false", DECODE)]
#[case::a_segment_with_no_mode("connection: c", "{failures: 3}", BREAKER)]
#[case::a_segment_of_members("members: [u]", "{failures: 3}", BREAKER)]
fn a_segment_breaker_block_is_read_strictly(
    #[case] head: &str,
    #[case] block: &str,
    #[case] want: Option<(&str, &str)>,
) {
    let got = read(&format!("{head}, breaker: {block}")).map(refusal);
    let got = got.as_ref().map(|(variant, at)| (*variant, at.as_str()));
    assert_eq!(got, want);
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
#[rstest]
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
