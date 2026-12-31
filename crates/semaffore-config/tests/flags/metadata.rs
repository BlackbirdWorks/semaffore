//! The metadata of a flag and of a step is told in the order of its names, however it is written.

use rstest::rstest;
use semaffore_config::{Metadata, gojson};
use semaffore_testhelpers::metadata_value;
use yaml_serde::Value;

/// The metadata of a flag, and that of its scheduled step, both written as `block`.
fn read(block: &str) -> [Metadata; 2] {
    let text = format!(
        "f:\n  variations: {{a: 1}}\n  defaultRule: {{variation: a}}\n  metadata: {block}\n  scheduledRollout:\n    - {{date: 2030-01-01T00:00:00Z, metadata: {block}}}\n"
    );
    let flag = semaffore_testhelpers::flags(&text)
        .unwrap()
        .0
        .remove("f")
        .unwrap();
    let step = flag.scheduled_rollout.into_iter().flatten().next().unwrap();
    [flag.metadata.unwrap(), step.metadata.unwrap()]
}

#[rstest]
#[case::empty("{}", "{}", &[])]
#[case::one("{team: core}", r#"{"team":"core"}"#, &["team"])]
#[case::out_of_order(
    "{team: core, owner: growth, since: 2}",
    r#"{"owner":"growth","since":2,"team":"core"}"#,
    &["owner", "since", "team"]
)]
#[case::mixed_case_by_bytes(
    "{b: 1, A: 2, a: 3, B: 4}",
    r#"{"A":2,"B":4,"a":3,"b":1}"#,
    &["A", "B", "a", "b"]
)]
#[case::values_that_hold_values(
    "{z: [2, 1], a: {d: 1, c: true}}",
    r#"{"a":{"c":true,"d":1},"z":[2,1]}"#,
    &["a", "z"]
)]
fn metadata_in_the_order_of_the_names(
    #[case] block: &str,
    #[case] written: &str,
    #[case] names: &[&str],
) {
    for held in read(block) {
        assert_eq!(gojson::to_vec(&held).unwrap(), written.as_bytes());
        let told: Vec<&str> = held.iter().map(|(name, _)| name.as_str()).collect();
        assert_eq!(told, names);
        assert!(held.values().eq(held.iter().map(|(_, value)| value)));
        assert_eq!(held.iter().next().is_none(), names.is_empty());
        for (name, value) in held.iter() {
            assert_eq!(metadata_value(&held, name), Some(value));
        }
        assert_eq!(metadata_value(&held, "missing"), None);
    }
}

/// The entries held, and the room for them, of an object and of the list and the object inside it.
fn room(value: &Value) -> Vec<(usize, usize)> {
    match value {
        Value::Mapping(entries) => std::iter::once((entries.len(), entries.capacity()))
            .chain(entries.values().flat_map(room))
            .collect(),
        Value::Sequence(items) => std::iter::once((items.len(), items.capacity()))
            .chain(items.iter().flat_map(room))
            .collect(),
        Value::Tagged(tagged) => room(&tagged.value),
        Value::Null | Value::Bool(_) | Value::Number(_) | Value::String(_) => Vec::new(),
    }
}

/// An object or a list of a variation or of metadata is held as long as its flag: with no room for more entries.
#[rstest]
#[case::an_object("{a: 1, b: 2, c: 3, d: 4}")]
#[case::a_list("[1, 2, 3, 4, 5]")]
#[case::nested("{a: [{b: 1, c: [2, 3, 4, 5, 6]}], d: {e: 1}}")]
#[case::a_tagged_value("{a: !t [1, 2, 3, 4, 5]}")]
fn held_values_keep_no_spare_room(#[case] value: &str) {
    let text = format!(
        "f:\n  variations: {{a: {value}}}\n  defaultRule: {{variation: a}}\n  metadata: {{m: {value}}}\n"
    );
    let flag = semaffore_testhelpers::flags(&text)
        .unwrap()
        .0
        .remove("f")
        .unwrap();
    let variations = flag.variations().unwrap();
    let metadata = flag.metadata.as_ref().unwrap();

    for held in [
        variations.get("a").unwrap(),
        metadata_value(metadata, "m").unwrap(),
    ] {
        let room = room(held);
        assert_ne!(room, []);
        for (entries, capacity) in room {
            assert_eq!(capacity, entries);
        }
    }
}

/// Entries named as the letters of `names`, each with its place of writing as its value.
fn entries(names: &str) -> Metadata {
    let entries = names.chars().zip(0_i64..);
    Metadata::from(
        entries
            .map(|(name, value)| (name.to_string(), value.into()))
            .collect::<std::collections::BTreeMap<_, _>>(),
    )
}

#[rstest]
#[case::in_the_order_of_the_names("cab", "abc")]
#[case::of_none("", "")]
fn iter(#[case] held: &str, #[case] want: &str) {
    let held = entries(held);
    let got: String = held.iter().map(|(name, _)| name.as_str()).collect();
    assert_eq!(got, want);
}

#[rstest]
#[case::in_the_order_of_the_names("cab", &[1, 2, 0])]
#[case::of_none("", &[])]
fn values(#[case] held: &str, #[case] want: &[i64]) {
    let held = entries(held);
    let got: Vec<i64> = held.values().filter_map(Value::as_i64).collect();
    assert_eq!(got, want);
}

#[rstest]
#[case::into_none("", "z", r#"{"z":true}"#)]
#[case::before_the_others("b", "a", r#"{"a":true,"b":0}"#)]
#[case::over_a_held_one("ab", "a", r#"{"a":true,"b":1}"#)]
fn insert(#[case] held: &str, #[case] name: &str, #[case] want: &str) {
    let mut held = entries(held);
    held.insert(name.to_owned(), true.into());
    let got = gojson::to_vec(&held).map(String::from_utf8);
    assert_eq!(got.ok(), Some(Ok(want.to_owned())));
}
