//! Evaluation benchmarks: one flag (plain, targeting rule, segment rule against an in-memory store) and a bulk of 20
//! flags through the core service. No sockets. The numbers are a report; the real comparison is `bench/compare`.

use semaffore_testhelpers::evaluate_many_in;
use semaffore_testhelpers::evaluate_one_in;
use std::collections::{BTreeMap, BTreeSet};
use std::error::Error;
use std::fmt::Write as _;
use std::sync::Arc;

use criterion::Criterion;
use semaffore_config::Layout;
use semaffore_core::{Child, FlagSetState, SegmentSetup, SegmentsHandle, Store, default_key};
use semaffore_eval::{Context, Queries};
use semaffore_rules::{EvalContext, NoSegments, Query};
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

fn flag_set(flags_yaml: &str) -> Result<FlagSetState, Box<dyn Error>> {
    let memory = MemoryStore::new();
    let members: Vec<String> = (0..1000).map(|n| format!("user-{n}")).collect();
    let members: Vec<&str> = members.iter().map(String::as_str).collect();
    memory.put_set(&default_key("", "beta", Layout::Set), &members);
    let store: Arc<dyn Store> = Arc::new(memory);
    let setup = SegmentSetup {
        call: semaffore_core::CallBound::default(),
        states: semaffore_core::ConnStates::default(),
        stores: BTreeMap::from([("v".to_owned(), store)]),
        prefixes: BTreeMap::new(),
        clock: Arc::new(ManualTicker::default()),
        lru: None,
        max_id: 0,
        normalize: semaffore_core::Normalize::None,
    };
    let document = semaffore_testhelpers::segments_document(&segments_file(
        "segments:\n  - {name: beta, connection: v, mode: lookup}\n",
    ))?;
    let flags = semaffore_testhelpers::flags(flags_yaml)?.0;
    let queries = Queries::for_flags(flags.values());
    let terms: BTreeMap<_, _> = flags
        .iter()
        .filter_map(|(key, flag)| {
            let found = queries.segment_terms(flag);
            (!found.is_empty()).then(|| (key.clone(), Arc::<[_]>::from(found)))
        })
        .collect();
    let segments = Some(SegmentsHandle(Arc::new(setup.build(&document.segments))));
    Ok(semaffore_testhelpers::flag_set(
        "bench".to_owned(),
        Vec::new(),
        (flags, queries),
        "bench".to_owned(),
        Arc::default(),
    )
    .with_segments(terms, segments))
}

fn context() -> serde_json::Result<Context> {
    let attributes = serde_json::from_str(r#"{"plan":"pro","country":"se","uid":"user-7"}"#)?;
    Ok(Context {
        key: "user-7".to_owned(),
        anonymous: false,
        attributes,
        ..Context::default()
    })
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

/// `co` rules over values of 5 to 10 bytes: one miss, then one hit.
const CO_SHORT: &str = r#"plan co "team" or country co "se""#;

/// `co` rules over values of 100 to 500 bytes (user agent, URL, tag list): two misses, then one hit.
const CO_LONG: &str = r#"ua co "firefox/" or url co "campaign=autumn" or tags co "beta-tester""#;

/// The rules alone, without the flag around them: the substring search of `co`.
fn substring_rules(c: &mut Criterion) -> Result<(), Box<dyn Error>> {
    let url = format!(
        "https://shop.example.com/catalog/{}?ref=mail&campaign=spring&session=abc",
        "segment/".repeat(28)
    );
    let tags = format!("{}beta-tester", "alpha,gamma,delta,".repeat(27));
    let long = serde_json::json!({
        "ua": "Mozilla/5.0 (X11; Linux x86_64) AppleWebKit/537.36 (KHTML, like Gecko) Chrome/131.0.0.0 Safari/537.36",
        "url": url,
        "tags": tags,
    });
    let short = serde_json::json!({"plan": "plan-pro", "country": "se-no"});
    for (label, rule, attributes) in [
        ("rule_co_short", CO_SHORT, &short),
        ("rule_co_long", CO_LONG, &long),
    ] {
        let query = Query::parse(rule)?;
        let attributes = attributes
            .as_object()
            .ok_or("the attributes are an object")?;
        let ctx = EvalContext::new(attributes, "user-7", false);
        c.bench_function(label, |b| {
            b.iter(|| {
                std::hint::black_box(&query).evaluate(std::hint::black_box(&ctx), &NoSegments)
            });
        });
    }
    Ok(())
}

/// JSON Logic `in` with a written needle over a text: one miss, then one hit, short and long.
fn json_substring_rules(c: &mut Criterion) -> Result<(), Box<dyn Error>> {
    let url = format!(
        "https://shop.example.com/catalog/{}?ref=mail&campaign=spring&session=abc",
        "segment/".repeat(28)
    );
    let long = serde_json::json!({
        "ua": "Mozilla/5.0 (X11; Linux x86_64) AppleWebKit/537.36 (KHTML, like Gecko) Chrome/131.0.0.0 Safari/537.36",
        "url": url,
    });
    let short = serde_json::json!({"ua": "plan-pro", "url": "session=abc"});
    let rule =
        r#"{"or": [{"in": ["firefox/", {"var": "ua"}]}, {"in": ["session=abc", {"var": "url"}]}]}"#;
    let query = Query::parse(rule)?;
    for (label, attributes) in [("rule_in_short", &short), ("rule_in_long", &long)] {
        let attributes = attributes
            .as_object()
            .ok_or("the attributes are an object")?;
        let ctx = EvalContext::new(attributes, "user-7", false);
        c.bench_function(label, |b| {
            b.iter(|| {
                std::hint::black_box(&query).evaluate(std::hint::black_box(&ctx), &NoSegments)
            });
        });
    }
    Ok(())
}

/// A percentage rollout under a short flag key and under long ones: the bucket hash of the key.
fn percentage_rules(
    c: &mut Criterion,
    runtime: &Runtime,
    ctx: &Context,
    clock: &FixedClock,
) -> Result<(), Box<dyn Error>> {
    let rows = [
        ("single_percentage", "percent".to_owned()),
        ("single_percentage_key64", "p".repeat(64)),
        ("single_percentage_key200", "p".repeat(200)),
    ];
    let mut flags = String::new();
    for (_, name) in &rows {
        write!(
            flags,
            "{name}:\n  variations: {{on: true, off: false}}\n  defaultRule: {{percentage: {{on: 30, off: 70}}}}\n"
        )?;
    }
    let set = flag_set(&flags)?;
    for (label, name) in &rows {
        c.bench_function(label, |b| {
            b.to_async(runtime).iter(|| async {
                let mut span = Child::default();
                evaluate_one_in(&set, name, ctx, clock, &mut span).await
            });
        });
    }
    Ok(())
}

fn benches(c: &mut Criterion) -> Result<(), Box<dyn Error>> {
    let runtime = Runtime::new()?;
    let clock = FixedClock::epoch();
    let ctx = context()?;
    let set = flag_set(FLAGS)?;
    percentage_rules(c, &runtime, &ctx, &clock)?;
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
    let bulk_set = flag_set(&bulk_yaml())?;
    let all = BTreeSet::new();
    c.bench_function("bulk_20", |b| {
        b.to_async(&runtime).iter(|| async {
            let mut span = Child::default();
            evaluate_many_in(&bulk_set, &all, &ctx, &clock, &mut span).await
        });
    });
    substring_rules(c)?;
    json_substring_rules(c)
}

fn main() -> Result<(), Box<dyn Error>> {
    let mut criterion = Criterion::default().configure_from_args();
    benches(&mut criterion)?;
    criterion.final_summary();
    drop(criterion);
    Ok(())
}
