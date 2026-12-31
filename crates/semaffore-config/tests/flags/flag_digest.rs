//! The digest of a flag: what reaches an answer changes it, and nothing else does.

use rstest::rstest;
use semaffore_config::{Flags, Framed};

fn digest(yaml: &str) -> Option<[u8; 32]> {
    let flags = Flags::from_yaml_noting(yaml).ok()?.0;
    let mut framed = Framed::new("flag");
    flags.0.get("f")?.frame(&mut framed);
    Some(framed.finish())
}

const BASE: &str = "f: {variations: {a: 1, b: 2}, defaultRule: {variation: a}}";

#[rstest]
#[case::the_same_text(BASE, true)]
#[case::comments_and_layout(
    "# c\nf:\n  variations: {a: 1, b: 2}\n  defaultRule: {variation: a}\n",
    true
)]
#[case::the_order_of_the_variations(
    "f: {variations: {b: 2, a: 1}, defaultRule: {variation: a}}",
    true
)]
#[case::span_attributes(
    "f: {variations: {a: 1, b: 2}, defaultRule: {variation: a}, spanAttributes: {flagMetadata: [team]}}",
    true
)]
#[case::a_value("f: {variations: {a: 3, b: 2}, defaultRule: {variation: a}}", false)]
#[case::a_whole_float_is_read_as_its_integer(
    "f: {variations: {a: 1.0, b: 2}, defaultRule: {variation: a}}",
    true
)]
#[case::a_fraction("f: {variations: {a: 1.5, b: 2}, defaultRule: {variation: a}}", false)]
#[case::a_text_for_an_integer(
    "f: {variations: {a: '1', b: 2}, defaultRule: {variation: a}}",
    false
)]
#[case::the_default_rule("f: {variations: {a: 1, b: 2}, defaultRule: {variation: b}}", false)]
#[case::a_version(
    "f: {variations: {a: 1, b: 2}, defaultRule: {variation: a}, version: '2'}",
    false
)]
#[case::metadata(
    "f: {variations: {a: 1, b: 2}, defaultRule: {variation: a}, metadata: {k: v}}",
    false
)]
#[case::disabled(
    "f: {variations: {a: 1, b: 2}, defaultRule: {variation: a}, disable: true}",
    false
)]
fn flag_frame(#[case] yaml: &str, #[case] same: bool) {
    let (base, other) = (digest(BASE), digest(yaml));
    assert!(base.is_some() && other.is_some());
    assert_eq!(base == other, same);
}

/// The reader refuses a number that JSON can not carry; the stream still tells each one apart.
#[rstest]
#[case::not_a_number_is_not_infinity(f64::NAN, f64::INFINITY, false)]
#[case::the_infinities_differ(f64::INFINITY, f64::NEG_INFINITY, false)]
#[case::every_not_a_number_is_one_value(f64::NAN, -f64::NAN, true)]
#[case::the_zeros_differ(0.0, -0.0, false)]
fn framed_floats(#[case] first: f64, #[case] second: f64, #[case] same: bool) {
    let framed = |value: f64| {
        let mut framed = Framed::new("float");
        framed.float(value);
        framed.finish()
    };
    assert_eq!(framed(first) == framed(second), same);
}
