//! `ProbePlan::of` and `has_lookup_commands`: what the check of a store asks.

use rstest::rstest;
use semaffore_config::{Layout, MissingKey};
use semaffore_core::{PROBE_ID, ProbePlan, ProbeSegment, SnapshotProbe};

fn segment(name: &str, layout: Layout, snapshot: bool) -> ProbeSegment {
    ProbeSegment {
        name: name.to_owned(),
        layout,
        key: format!("{name}-key"),
        missing: MissingKey::Unknown,
        snapshot,
        hold: false,
        version_key: None,
        meta_key: None,
    }
}

// `want`: the set probes, the key probes, the held set and the snapshot reads.
#[rstest]
#[case::no_segment(vec![], ProbePlan::default())]
#[case::a_set(
    vec![segment("a", Layout::Set, false)],
    ProbePlan { sets: vec![("a-key".to_owned(), true)], ..ProbePlan::default() }
)]
#[case::the_keys_layout(
    vec![segment("a", Layout::Keys, false)],
    ProbePlan {
        keys: vec![format!("a-key{PROBE_ID}")],
        ..ProbePlan::default()
    }
)]
#[case::a_held_set(
    vec![ProbeSegment { hold: true, ..segment("a", Layout::Set, false) }],
    ProbePlan {
        sets: vec![("a-key".to_owned(), true)],
        held: Some("a-key".to_owned()),
        ..ProbePlan::default()
    }
)]
#[case::a_snapshot_is_probed_as_a_set_too(
    vec![segment("a", Layout::Set, true)],
    ProbePlan {
        sets: vec![("a-key".to_owned(), true)],
        snapshots: vec![SnapshotProbe::Scan("a-key".to_owned())],
        ..ProbePlan::default()
    }
)]
fn of(#[case] segments: Vec<ProbeSegment>, #[case] want: ProbePlan) {
    assert_eq!(ProbePlan::of(&segments), want);
}

#[rstest]
#[case::no_segment(vec![], false)]
#[case::a_set(vec![segment("a", Layout::Set, false)], true)]
#[case::the_keys_layout(vec![segment("a", Layout::Keys, false)], true)]
fn has_lookup_commands(#[case] segments: Vec<ProbeSegment>, #[case] want: bool) {
    assert_eq!(ProbePlan::of(&segments).has_lookup_commands(), want);
}
