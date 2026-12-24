//! A bulk over many different segments: the whole set asks the terms collected at load, a flag list its own, and both
//! in one round trip.

use std::collections::{BTreeMap, BTreeSet};
use std::fmt::Write as _;
use std::sync::Arc;
use std::sync::atomic::AtomicU64;
use std::time::Duration;

use semaffore_config::{Layout, MissingKey, SegmentOnError};
use semaffore_core::evaluation::evaluate_many_in;
use semaffore_core::segments::{LookupSpec, Normalize, Segments, default_key};
use semaffore_core::state::{SegmentsHandle, Snapshot};
use semaffore_core::trace::Child;
use semaffore_eval::{Clock, Context, Queries};
use semaffore_testhelpers::{ManualTicker, MemoryStore};

const COUNT: usize = 300;

struct Fixed;

impl Clock for Fixed {
    fn now(&self) -> jiff::Timestamp {
        jiff::Timestamp::UNIX_EPOCH
    }
}

/// One bulk and what it must cost.
struct Case<'a> {
    name: &'a str,
    wanted: &'a BTreeSet<String>,
    key: &'a str,
    answered: usize,
    round_trips: u64,
    members_commands: u64,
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
        segments.add_lookup(
            &name,
            LookupSpec {
                connection: "v".to_owned(),
                layout: Layout::Set,
                key,
                missing: MissingKey::NotMember,
                on_error: SegmentOnError::NotMember,
                normalize: Normalize::None,
                ttl: Duration::from_secs(30),
                negative_ttl: Duration::from_secs(5),
                max_entries: 10,
                shards: 1,
                hold: false,
                meta_key: None,
                version_key: None,
                interval: semaffore_core::segments::DEFAULT_VERSION_INTERVAL,
            },
        );
        let _ = writeln!(
            yaml,
            "f{at:03}:\n  variations: {{on: true, off: false}}\n  targeting:\n    - {{query: 'targetingKey in segment(\"{name}\")', variation: on}}\n  defaultRule: {{variation: off}}"
        );
    }
    let flags = semaffore_testhelpers::flags(&yaml).map_or_default(|flags| flags.0);
    let queries = Queries::for_flags(flags.values());
    let terms: BTreeMap<_, _> = flags
        .iter()
        .map(|(key, flag)| (key.clone(), queries.segment_terms(flag)))
        .collect();
    let segments = Arc::new(segments);
    let set = semaffore_testhelpers::flag_set(
        "a".to_owned(),
        Vec::new(),
        (flags, queries),
        "1".to_owned(),
        Arc::new(AtomicU64::new(0)),
    )
    .with_segments(terms, Some(SegmentsHandle(Arc::clone(&segments))));
    (Snapshot::new(vec![set]), segments)
}

#[tokio::test]
async fn a_bulk_over_300_segments_asks_each_once_in_one_round_trip() {
    let none = BTreeSet::new();
    let list = BTreeSet::from(["f000".to_owned(), "f001".to_owned()]);
    let long = "x".repeat(600);
    let cases = [
        Case {
            name: "whole set",
            wanted: &none,
            key: "alice",
            answered: COUNT,
            round_trips: 1,
            members_commands: 300,
        },
        Case {
            name: "flag list",
            wanted: &list,
            key: "alice",
            answered: 2,
            round_trips: 1,
            members_commands: 2,
        },
        Case {
            name: "id over the limit is a member of nothing and nothing is sent",
            wanted: &none,
            key: &long,
            answered: COUNT,
            round_trips: 0,
            members_commands: 0,
        },
    ];
    for case in cases {
        let (snapshot, segments) = published();
        let set = snapshot.public().unwrap();
        let context = Context {
            key: case.key.to_owned(),
            ..Context::default()
        };
        let answers =
            evaluate_many_in(&set, case.wanted, &context, &Fixed, &mut Child::default()).await;
        assert_eq!(answers.len(), case.answered, "{}", case.name);
        for (at, (flag, outcome)) in answers.iter().enumerate() {
            let member = case.members_commands > 0 && at % 2 == 0;
            let want = if member { "on" } else { "off" };
            assert_eq!(outcome.variation, want, "{}: {flag}", case.name);
        }
        let stats = segments.stats();
        assert_eq!(
            (stats.round_trips, stats.members_commands),
            (case.round_trips, case.members_commands),
            "{}",
            case.name
        );
    }
}
