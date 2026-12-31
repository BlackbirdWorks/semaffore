//! One table for each public method of a flag.

use rstest::rstest;
use semaffore_config::{Flag, Flags, Framed};

/// The flag `f` of a flag file.
fn flag(yaml: &str) -> Option<Flag> {
    Flags::from_yaml_noting(yaml).ok()?.0.0.remove("f")
}

fn digest(yaml: &str) -> Option<[u8; 32]> {
    let flags = Flags::from_yaml_noting(yaml).ok()?.0;
    let mut framed = Framed::new("flag");
    flags.0.get("f")?.frame(&mut framed);
    Some(framed.finish())
}

const BASE: &str = "f: {variations: {a: 1, b: 2}, defaultRule: {variation: a}}";

/// What reaches an answer changes the digest, and nothing else does.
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
#[cfg_attr(miri, ignore = "hashes with aws-lc, a C function Miri cannot call")]
fn frame(#[case] yaml: &str, #[case] same: bool) {
    let (base, other) = (digest(BASE), digest(yaml));
    assert!(base.is_some() && other.is_some());
    assert_eq!(base == other, same);
}

/// The names of the variations.
#[rstest]
#[case::two_of_them("f: {variations: {b: 2, a: 1}}", Some(&["a", "b"][..]))]
#[case::an_empty_block("f: {variations: {}}", Some(&[][..]))]
#[case::none_written("f: {}", None)]
fn variations(#[case] yaml: &str, #[case] want: Option<&[&str]>) {
    let flag = flag(yaml).expect("a flag");
    let names = flag
        .variations()
        .map(|all| all.iter().map(|(name, _)| name).collect::<Vec<_>>());
    assert_eq!(names.as_deref(), want);
}

/// Two flags: the same definition, and the same for a client.
#[rstest]
#[case::the_same_text(BASE, (true, true))]
#[case::span_attributes(
    "f: {variations: {a: 1, b: 2}, defaultRule: {variation: a}, spanAttributes: {flagMetadata: [team]}}",
    (false, true)
)]
#[case::the_converter(
    "f: {variations: {a: 1, b: 2}, defaultRule: {variation: a}, converter: x}",
    (true, true)
)]
#[case::another_rule("f: {variations: {a: 1, b: 2}, defaultRule: {variation: b}}", (false, false))]
#[case::another_version(
    "f: {variations: {a: 1, b: 2}, defaultRule: {variation: a}, version: '2'}",
    (false, false)
)]
fn same_definition(#[case] other: &str, #[case] want: (bool, bool)) {
    let (base, other) = (flag(BASE).expect("a flag"), flag(other).expect("a flag"));
    assert_eq!(
        (base.same_definition(&other), base.same_for_clients(&other)),
        want
    );
}

#[rstest]
#[case::the_same_text(BASE, true)]
#[case::the_span_attributes_are_not_seen(
    "f: {variations: {a: 1, b: 2}, defaultRule: {variation: a}, spanAttributes: {flagMetadata: [team]}}",
    true
)]
#[case::disabled(
    "f: {variations: {a: 1, b: 2}, defaultRule: {variation: a}, disable: true}",
    false
)]
#[case::metadata(
    "f: {variations: {a: 1, b: 2}, defaultRule: {variation: a}, metadata: {k: v}}",
    false
)]
#[case::tracked(
    "f: {variations: {a: 1, b: 2}, defaultRule: {variation: a}, trackEvents: false}",
    false
)]
fn same_for_clients(#[case] other: &str, #[case] want: bool) {
    let (base, other) = (flag(BASE).expect("a flag"), flag(other).expect("a flag"));
    assert_eq!(base.same_for_clients(&other), want);
}

#[rstest]
#[case::a_new_name_is_added_in_the_order_of_the_names("{c: 3, a: 1}", "{b: 2}", "a=1 b=2 c=3")]
#[case::a_held_name_takes_the_new_value("{a: 1, b: 2}", "{a: 9}", "a=9 b=2")]
#[case::a_flag_without_variations_takes_them("", "{b: 2, a: 1}", "a=1 b=2")]
fn overlay_variations(
    #[case] held: &str,
    #[case] changed: &str,
    #[case] want: &str,
) -> Result<(), semaffore_config::ConfigError> {
    let held = match held {
        "" => "f: {}".to_owned(),
        map => format!("f: {{variations: {map}}}"),
    };
    let text = format!("{held}\ng: {{variations: {changed}}}\n");
    let mut flags = semaffore_testhelpers::flags(&text)?.0;
    let changed = flags.remove("g").and_then(|g| g.variations().cloned());
    let got = flags.remove("f").zip(changed).map(|(mut flag, changed)| {
        flag.overlay_variations(&changed);
        flag.variations()
            .into_iter()
            .flat_map(semaffore_config::Variations::iter)
            .map(|(name, value)| {
                let found = flag.variations().and_then(|all| all.get(name));
                assert_eq!(found, Some(value));
                format!("{name}={}", value.as_i64().unwrap_or_default())
            })
            .collect::<Vec<_>>()
            .join(" ")
    });
    assert_eq!(got.as_deref(), Some(want));
    Ok(())
}
