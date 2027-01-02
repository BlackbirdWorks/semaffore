//! A bulk over many different segments: the whole set asks the terms collected at load, a flag list its own, and both
//! in one round trip.

use semaffore_testhelpers::evaluate_many_in;
use semaffore_testhelpers::segment_stats;
use semaffore_testhelpers::snapshot_of;
use std::collections::{BTreeMap, BTreeSet};
use std::fmt::Write as _;
use std::sync::Arc;
use std::sync::atomic::AtomicU64;

use rstest::rstest;
use semaffore_config::Layout;
use semaffore_core::{Child, Segments, SegmentsHandle, Snapshot, default_key};
use semaffore_eval::{Clock, Context, Queries, Reason};
use semaffore_testhelpers::{ManualTicker, MemoryStore, lookup_spec};

const COUNT: usize = 300;

struct Fixed;

impl Clock for Fixed {
    fn now(&self) -> jiff::Timestamp {
        jiff::Timestamp::UNIX_EPOCH
    }
}

/// Flag `fNNN` asks segment `sNNN`; `alice` is a member of the even ones.
fn published() -> (Snapshot, Arc<Segments>) {
    let store = Arc::new(MemoryStore::new());
    let mut segments = Segments::new(Arc::new(ManualTicker::default()), 0);
    segments.add_store("v", Arc::<MemoryStore>::clone(&store));
    let mut yaml = String::new();
    for at in 0..COUNT {
        let name = format!("s{at:03}");
        let key = default_key("", &name, Layout::Set);
        store.put_set(&key, &[if at % 2 == 0 { "alice" } else { "bob" }]);
        segments.add_lookup(&name, lookup_spec(key));
        let _ = writeln!(
            yaml,
            "f{at:03}:\n  variations: {{on: true, off: false}}\n  targeting:\n    - {{query: 'targetingKey in segment(\"{name}\")', variation: on}}\n  defaultRule: {{variation: off}}"
        );
    }
    let segments = Arc::new(segments);
    (set_of(&yaml, &segments), segments)
}

fn set_of(yaml: &str, segments: &Arc<Segments>) -> Snapshot {
    let flags = semaffore_testhelpers::flags(yaml).map_or_default(|flags| flags.0);
    let queries = Queries::for_flags(flags.values());
    let terms: BTreeMap<_, _> = flags
        .iter()
        .map(|(key, flag)| (key.clone(), Arc::<[_]>::from(queries.segment_terms(flag))))
        .collect();
    let set = semaffore_testhelpers::flag_set(
        "a".to_owned(),
        Vec::new(),
        (flags, queries),
        "1".to_owned(),
        Arc::new(AtomicU64::new(0)),
    )
    .with_segments(terms, Some(SegmentsHandle(Arc::clone(segments))));
    snapshot_of(vec![set])
}

/// One bulk and what it must cost.
#[rstest]
#[case::whole_set(&[], "alice".to_owned(), COUNT, 1, 300)]
#[case::flag_list(&["f000", "f001"], "alice".to_owned(), 2, 1, 2)]
#[case::id_over_the_limit_is_a_member_of_nothing_and_nothing_is_sent(&[], "x".repeat(600), COUNT, 0, 0)]
#[tokio::test]
async fn a_bulk_over_300_segments_asks_each_once_in_one_round_trip(
    #[case] wanted: &[&str],
    #[case] key: String,
    #[case] answered: usize,
    #[case] round_trips: u64,
    #[case] members_commands: u64,
) {
    let (snapshot, segments) = published();
    let set = snapshot.public().unwrap();
    let context = Context {
        key,
        ..Context::default()
    };
    let wanted: BTreeSet<String> = wanted.iter().map(|f| (*f).to_owned()).collect();
    let answers = evaluate_many_in(&set, &wanted, &context, &Fixed, &mut Child::default()).await;
    assert_eq!(answers.len(), answered);
    for (at, (flag, outcome)) in answers.iter().enumerate() {
        let member = members_commands > 0 && at % 2 == 0;
        let want = if member { "on" } else { "off" };
        assert_eq!(outcome.variation, want, "{flag}");
    }
    let stats = segment_stats(&segments);
    assert_eq!(
        (stats.round_trips, stats.members_commands),
        (round_trips, members_commands)
    );
}

#[tokio::test]
async fn the_tag_of_a_whole_set_with_more_terms_than_are_shared_holds_each_answer() {
    let (snapshot, _) = published();
    let set = snapshot.public().unwrap();
    let context = Context {
        key: "alice".to_owned(),
        ..Context::default()
    };
    let wanted = BTreeSet::new();
    let bulk =
        semaffore_core::BulkEvaluation::prepare(&set, &wanted, &context, &mut Child::default())
            .await;

    assert_eq!(bulk.tag_inputs().unwrap().answers, "mhnh".repeat(150));
}

const RETIRED: &str = r#"
on: {variations: {on: true, off: false}, targeting: [{query: 'targetingKey in segment("live")', variation: on}], defaultRule: {variation: off}}
retired: {disable: true, variations: {on: true, off: false}, targeting: [{query: 'targetingKey in segment("old")', variation: on}], defaultRule: {variation: off}}
later: {disable: true, variations: {on: true, off: false}, targeting: [{query: 'targetingKey in segment("new")', variation: on}], defaultRule: {variation: off}, scheduledRollout: [{date: 1960-01-01T00:00:00Z, disable: false}]}
"#;

/// `disable: true` retires a flag: it answers as disabled whatever its segment says, so the segment is not asked. A
/// scheduled step can enable a flag again, so a flag with one still asks.
#[rstest]
#[case::whole_set(&[], 2)]
#[case::flag_list(&["on", "retired"], 1)]
#[case::the_disabled_flag_alone(&["retired"], 0)]
#[tokio::test]
async fn a_disabled_flag_asks_no_segment(#[case] wanted: &[&str], #[case] members_commands: u64) {
    let store = Arc::new(MemoryStore::new());
    let mut segments = Segments::new(Arc::new(ManualTicker::default()), 0);
    segments.add_store("v", Arc::<MemoryStore>::clone(&store));
    for name in ["live", "old", "new"] {
        let key = default_key("", name, Layout::Set);
        store.put_set(&key, &["alice"]);
        segments.add_lookup(name, lookup_spec(key));
    }
    let segments = Arc::new(segments);
    let set = set_of(RETIRED, &segments).public().unwrap();
    let context = Context {
        key: "alice".to_owned(),
        ..Context::default()
    };
    let wanted: BTreeSet<String> = wanted.iter().map(|f| (*f).to_owned()).collect();
    let answers = evaluate_many_in(&set, &wanted, &context, &Fixed, &mut Child::default()).await;
    for (flag, outcome) in &answers {
        let (variation, reason) = match *flag {
            "retired" => ("SdkDefault", Reason::Disabled),
            _ => ("on", Reason::TargetingMatch),
        };
        assert_eq!(
            (outcome.variation.as_ref(), outcome.reason),
            (variation, reason),
            "{flag}"
        );
    }
    let stats = segment_stats(&segments);
    assert_eq!(
        (stats.round_trips, stats.members_commands),
        (u64::from(members_commands > 0), members_commands)
    );
}

#[tokio::test]
async fn flags_that_share_a_term_answer_alike_and_are_tagged_for_each() {
    let yaml = "
a:
  variations: {on: true, off: false}
  targeting:
    - name: r
      query: 'targetingKey in segment(\"live\")'
      variation: on
  defaultRule: {variation: off}
b:
  variations: {on: true, off: false}
  targeting:
    - name: r
      query: 'targetingKey in segment(\"live\")'
      variation: on
  defaultRule: {variation: off}
";
    let store = Arc::new(MemoryStore::new());
    let key = default_key("", "live", Layout::Set);
    store.put_set(&key, &["alice"]);
    let mut segments = Segments::new(Arc::new(ManualTicker::default()), 0);
    segments.add_store("v", store);
    segments.add_lookup("live", lookup_spec(key));
    let segments = Arc::new(segments);
    let set = set_of(yaml, &segments).public().unwrap();
    let context = Context {
        key: "alice".to_owned(),
        ..Context::default()
    };
    let wanted = BTreeSet::new();
    let bulk =
        semaffore_core::BulkEvaluation::prepare(&set, &wanted, &context, &mut Child::default())
            .await;
    let tag = bulk.tag_inputs().unwrap();
    let answers = bulk.evaluate(&Fixed).await;
    let got: Vec<_> = answers
        .iter()
        .map(|(key, outcome)| (*key, outcome.variation.as_ref(), outcome.reason))
        .collect();

    assert_eq!(tag.answers, "mhmh");
    assert_eq!(
        got,
        [
            ("a", "on", Reason::TargetingMatch),
            ("b", "on", Reason::TargetingMatch),
        ]
    );
}

/// Two flags for each of `terms` segments, so each term is asked by two; `alice` is a member of every segment but those
/// in `without`.
fn shared_by_two(terms: usize, without: Option<usize>) -> Snapshot {
    let store = Arc::new(MemoryStore::new());
    let mut segments = Segments::new(Arc::new(ManualTicker::default()), 0);
    segments.add_store("v", Arc::<MemoryStore>::clone(&store));
    let mut yaml = String::new();
    for at in 0..terms {
        let name = format!("s{at:03}");
        let key = default_key("", &name, Layout::Set);
        let member = if without == Some(at) { "bob" } else { "alice" };
        store.put_set(&key, &[member]);
        segments.add_lookup(&name, lookup_spec(key));
        for flag in ["a", "b"] {
            let _ = writeln!(
                yaml,
                "{flag}{at:03}:\n  variations: {{on: true, off: false}}\n  targeting:\n    - {{query: 'targetingKey in segment(\"{name}\")', variation: on}}\n  defaultRule: {{variation: off}}"
            );
        }
    }
    set_of(&yaml, &Arc::new(segments))
}

async fn tag_of(snapshot: &Snapshot) -> semaffore_core::TagInputs {
    let set = snapshot.public().unwrap();
    let context = Context {
        key: "alice".to_owned(),
        ..Context::default()
    };
    let wanted = BTreeSet::new();
    semaffore_core::BulkEvaluation::prepare(&set, &wanted, &context, &mut Child::default())
        .await
        .tag_inputs()
        .unwrap()
}

/// Equal states give equal inputs; the answer to any one term changes them, at both flags that ask it.
#[rstest]
#[case::few_terms(3)]
#[case::more_terms_than_eight(12)]
#[case::more_terms_than_are_held_on_the_stack(70)]
#[tokio::test]
async fn the_tag_of_a_whole_set_follows_the_answer_to_each_term(#[case] terms: usize) {
    let all = tag_of(&shared_by_two(terms, None)).await;
    assert_eq!(all, tag_of(&shared_by_two(terms, None)).await);
    assert_eq!(all.answers, "mh".repeat(terms.saturating_mul(2)));
    for without in 0..terms {
        let changed = tag_of(&shared_by_two(terms, Some(without))).await;
        let mut want = vec!["mh"; terms.saturating_mul(2)];
        want[without] = "nh";
        want[terms.saturating_add(without)] = "nh";
        assert_eq!(changed.answers, want.concat(), "term {without}");
    }
}
