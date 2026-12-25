//! Evaluation benchmarks: one flag (plain, targeting rule, segment rule against an in-memory store) and a bulk of 20
//! flags through the core service. No sockets. The numbers are a report; the real comparison is `bench/compare`.

use std::collections::{BTreeMap, BTreeSet};
use std::fmt::Debug;
use std::sync::Arc;

use criterion::{Criterion, criterion_group, criterion_main};
use semaffore_config::Layout;
use semaffore_core::evaluation::{evaluate_many_in, evaluate_one_in};
use semaffore_core::segments::{SegmentSetup, Store, default_key};
use semaffore_core::state::{FlagSetState, SegmentsHandle};
use semaffore_core::trace::Child;
use semaffore_eval::{Context, Queries};
use semaffore_testhelpers::{FixedClock, ManualTicker, MemoryStore, segments_file};
use tokio::runtime::Runtime;

const FLAGS: &str = "
plain:
  variations: {on: true, off: false}
  defaultRule: {variation: on}
targeted:
  variations: {on: true, off: false}
  targeting:
    - name: pro
      query: 'plan eq \"pro\" and country in [\"se\", \"no\", \"fi\"]'
      variation: on
  defaultRule: {variation: off}
jsonlogic:
  variations: {on: true, off: false}
  targeting:
    - name: pro
      query: '{\"and\": [{\"==\": [{\"var\": \"plan\"}, \"pro\"]}, {\"in\": [{\"var\": \"country\"}, [\"se\", \"no\", \"fi\"]]}]}'
      variation: on
  defaultRule: {variation: off}
in-segment:
  variations: {on: true, off: false}
  targeting:
    - name: beta
      query: 'targetingKey in segment(\"beta\")'
      variation: on
  defaultRule: {variation: off}
";

/// Setup helper: a bench that cannot be set up has nothing to measure, so it stops with the reason.
#[expect(
    clippy::expect_used,
    reason = "benchmark setup: a failure ends the run with its reason"
)]
fn must<T, E: Debug>(result: Result<T, E>) -> T {
    result.expect("benchmark setup")
}

fn flag_set(flags_yaml: &str) -> FlagSetState {
    let memory = MemoryStore::new();
    let members: Vec<String> = (0..1000).map(|n| format!("user-{n}")).collect();
    let members: Vec<&str> = members.iter().map(String::as_str).collect();
    memory.put_set(&default_key("", "beta", Layout::Set), &members);
    let store: Arc<dyn Store> = Arc::new(memory);
    let setup = SegmentSetup {
        call: semaffore_core::segments::CallBound::default(),
        states: semaffore_core::segments::ConnStates::default(),
        stores: BTreeMap::from([("v".to_owned(), store)]),
        prefixes: BTreeMap::new(),
        clock: Arc::new(ManualTicker::default()),
        lru: None,
        max_id: 0,
        normalize: semaffore_core::segments::Normalize::None,
    };
    let document = must(semaffore_testhelpers::segments_document(&segments_file(
        "segments:\n  - {name: beta, connection: v, mode: lookup}\n",
    )));
    let flags = must(semaffore_testhelpers::flags(flags_yaml)).0;
    let queries = Queries::for_flags(flags.values());
    let terms: BTreeMap<_, _> = flags
        .iter()
        .filter_map(|(key, flag)| {
            let found = queries.segment_terms(flag);
            (!found.is_empty()).then(|| (key.clone(), found))
        })
        .collect();
    let segments = Some(SegmentsHandle(Arc::new(setup.build(&document.segments))));
    semaffore_testhelpers::flag_set(
        "bench".to_owned(),
        Vec::new(),
        (flags, queries),
        "bench".to_owned(),
        Arc::default(),
    )
    .with_segments(terms, segments)
}

fn context() -> Context {
    let attributes = must(serde_json::from_str(
        r#"{"plan":"pro","country":"se","uid":"user-7"}"#,
    ));
    Context {
        key: "user-7".to_owned(),
        anonymous: false,
        attributes,
        ..Context::default()
    }
}

/// Twenty flags: the three shapes repeated, so the bulk mixes plain, targeting and segment flags.
fn bulk_yaml() -> String {
    let parts: Vec<String> = (0..20)
        .map(|n| {
        let body = match n % 3 {
            0 => "  variations: {on: true, off: false}\n  defaultRule: {variation: on}\n",
            1 => {
                "  variations: {on: true, off: false}\n  targeting:\n    - name: pro\n      query: 'plan eq \"pro\"'\n      variation: on\n  defaultRule: {variation: off}\n"
            }
            _ => {
                "  variations: {on: true, off: false}\n  targeting:\n    - name: beta\n      query: 'targetingKey in segment(\"beta\")'\n      variation: on\n  defaultRule: {variation: off}\n"
            }
        };
        format!("flag-{n:02}:\n{body}")
        })
        .collect();
    parts.concat()
}

fn benches(c: &mut Criterion) {
    let runtime = must(Runtime::new());
    let clock = FixedClock::epoch();
    let ctx = context();
    let set = flag_set(FLAGS);
    for (label, name) in [
        ("single_plain", "plain"),
        ("single_targeting", "targeted"),
        ("single_jsonlogic", "jsonlogic"),
        ("single_segment", "in-segment"),
    ] {
        c.bench_function(label, |b| {
            b.to_async(&runtime).iter(|| async {
                let mut span = Child::default();
                evaluate_one_in(&set, name, &ctx, &clock, &mut span).await
            });
        });
    }
    let bulk_set = flag_set(&bulk_yaml());
    let all = BTreeSet::new();
    c.bench_function("bulk_20", |b| {
        b.to_async(&runtime).iter(|| async {
            let mut span = Child::default();
            evaluate_many_in(&bulk_set, &all, &ctx, &clock, &mut span).await
        });
    });
}

criterion_group!(group, benches);
criterion_main!(group);
