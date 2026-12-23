//! Which bulk answers can be tagged before the evaluation (semaphore `flagruntime/pretag_test.go`).

use std::collections::{BTreeMap, BTreeSet};
use std::sync::Arc;

use semaffore_config::Flags;
use semaffore_core::segments::Segments;
use semaffore_core::state::{FlagSetState, SegmentsHandle};
use semaffore_eval::Queries;
use semaffore_testhelpers::{ManualTicker, MemoryStore};

const FLAGS: &str = "\
plain-flag:
  variations: {on: true}
  defaultRule: {variation: on}
rule-flag:
  variations: {on: true, off: false}
  targeting:
    - {query: 'tier eq \"vip\"', variation: on}
  defaultRule: {variation: off}
percentage-flag:
  variations: {a: a, b: b}
  defaultRule: {percentage: {a: 50, b: 50}}
disabled-flag:
  disable: true
  variations: {a: 1}
  defaultRule: {variation: a}
static-flag:
  variations: {on: true, off: false}
  targeting:
    - {query: 'targetingKey in segment(\"beta\")', variation: on}
  defaultRule: {variation: off}
dynamic-flag:
  variations: {on: true, off: false}
  targeting:
    - {query: 'targetingKey in segment(\"audience\")', variation: on}
  defaultRule: {variation: off}
mixed-flag:
  variations: {on: true, off: false}
  targeting:
    - {query: 'targetingKey in segment(\"beta\")', variation: on}
    - {query: 'targetingKey in segment(\"audience\")', variation: on}
  defaultRule: {variation: off}
scheduled-flag:
  variations: {old: old, new: new}
  defaultRule: {variation: old}
  scheduledRollout:
    - date: 2030-01-01T00:00:00Z
      defaultRule: {variation: new}
experiment-flag:
  variations: {on: true, off: false}
  defaultRule: {variation: on}
  experimentation:
    start: 2025-06-10T00:00:00Z
    end: 2025-06-20T00:00:00Z
ramp-default-flag:
  variations: {on: true, off: false}
  defaultRule:
    progressiveRollout:
      initial: {variation: off, percentage: 0, date: 2025-06-01T00:00:00Z}
      end: {variation: on, percentage: 100, date: 2025-07-01T00:00:00Z}
ramp-rule-flag:
  variations: {on: true, off: false}
  targeting:
    - query: 'tier eq \"vip\"'
      progressiveRollout:
        initial: {variation: off, percentage: 0, date: 2025-06-01T00:00:00Z}
        end: {variation: on, percentage: 100, date: 2025-07-01T00:00:00Z}
  defaultRule: {variation: off}
";

const CLEAN: &str = "clean-flag:\n  variations: {on: true}\n  defaultRule: {variation: on}\n";

/// A flag set over `yaml`; with segments, `beta` is static and `audience` is not.
fn set(yaml: &str, with_segments: bool) -> FlagSetState {
    let flags = Flags::from_yaml(yaml).map_or_default(|flags| flags.0);
    assert!(!flags.is_empty(), "the flag file of the test is read");
    let queries = Queries::for_flags(flags.values());
    let terms: BTreeMap<_, _> = flags
        .iter()
        .filter_map(|(key, flag)| {
            let found = queries.segment_terms(flag);
            (!found.is_empty()).then(|| (key.clone(), found))
        })
        .collect();
    let segments = with_segments.then(|| {
        let mut segments = Segments::new(Arc::new(ManualTicker::default()), 0);
        segments.add_store("v", Arc::new(MemoryStore::new()));
        segments.add_static("beta", ["ann".to_owned()]);
        SegmentsHandle(Arc::new(segments))
    });
    FlagSetState::new(
        "a".to_owned(),
        Vec::new(),
        (flags, queries),
        "1".to_owned(),
        Arc::default(),
    )
    .with_segments(terms, segments)
}

#[test]
fn flag_set_pre_taggable() {
    struct Case {
        name: &'static str,
        yaml: &'static str,
        segments: bool,
        keys: &'static [&'static str],
        want: bool,
    }
    let case = |name, keys, want| Case {
        name,
        yaml: FLAGS,
        segments: true,
        keys,
        want,
    };
    let cases = [
        case("plain flag", &["plain-flag"], true),
        case("rule flag", &["rule-flag"], true),
        case("percentage flag", &["percentage-flag"], true),
        case("disabled flag", &["disabled-flag"], true),
        case("static segment", &["static-flag"], true),
        case("scheduled rollout", &["scheduled-flag"], false),
        case("experimentation", &["experiment-flag"], false),
        case(
            "progressive rollout of the default rule",
            &["ramp-default-flag"],
            false,
        ),
        case("progressive rollout of a rule", &["ramp-rule-flag"], false),
        case("dynamic segment", &["dynamic-flag"], false),
        case("static and dynamic segment", &["mixed-flag"], false),
        Case {
            segments: false,
            ..case(
                "segment that the flag set cannot resolve",
                &["static-flag"],
                false,
            )
        },
        case(
            "one flag of the list is not",
            &["plain-flag", "scheduled-flag"],
            false,
        ),
        case(
            "every flag of the list is",
            &["plain-flag", "static-flag"],
            true,
        ),
        case(
            "name that the flag set does not hold",
            &["plain-flag", "no-such-flag"],
            true,
        ),
        case("only unknown names", &["no-such-flag"], true),
        case("every flag of a flag set that has a time flag", &[], false),
        Case {
            yaml: CLEAN,
            ..case("every flag of a flag set that has none", &[], true)
        },
        Case {
            yaml: CLEAN,
            ..case("list of a flag set that has none", &["clean-flag"], true)
        },
    ];
    for case in cases {
        let wanted: BTreeSet<String> = case.keys.iter().map(|&key| key.to_owned()).collect();
        let got = set(case.yaml, case.segments).pre_tag(&wanted);
        assert_eq!(got.is_some(), case.want, "{}", case.name);
    }
}

#[test]
fn each_generation_of_a_flag_set_has_its_own_tag_inputs() {
    let none = BTreeSet::new();
    let first = set(CLEAN, false);
    let again = set(CLEAN, false);
    assert_eq!(first.pre_tag(&none), first.pre_tag(&none), "one generation");
    assert_ne!(first.pre_tag(&none), again.pre_tag(&none), "a rebuild");
    let mut changed = first.clone();
    changed.flags = set(FLAGS, false).flags;
    assert_eq!(changed.pre_tag(&none), None, "a clone computes anew");
    assert!(first.pre_tag(&none).is_some(), "the original keeps its own");
}
