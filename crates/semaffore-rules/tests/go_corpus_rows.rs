//! Every rule string of semaphore's rules tests (`tools/golden/rows`), evaluated by the Go parser against a fixed set of
//! contexts. A rule that Go refuses must be refused here; a rule that Go evaluates must give the same answer.

use semaffore_rules::{EvalContext, Match, Query, SegmentLookup, SegmentState};
use serde_json::{Map, Value};

/// Every `segment()` term has the same membership.
struct Uniform(SegmentState);

impl SegmentLookup for Uniform {
    fn state(&self, _segment: &str, _subject: Option<&Value>) -> SegmentState {
        self.0
    }
}

fn state_of(name: &str) -> Option<SegmentState> {
    match name {
        "member" => Some(SegmentState::Member),
        "notMember" => Some(SegmentState::NotMember),
        "unknown" => Some(SegmentState::Unknown),
        _ => None,
    }
}

const KNOWN_DIVERGENCES: [&str; 6] = [
    "key eq \"user-1\" and a.b eq \"user-1\"",
    "u.missing.y eq 1 or x pr",
    "key ne \"x\" and missing.deep eq \"user-1\"",
    "v gt 99999999999999999999.0.0",
    "v gt 99999999999999999999.0.0 or w lt 2.0.0",
    "v lt 1.2.3-99999999999999999999",
];

fn segment_row(
    query: &str,
    ctx: &EvalContext<'_>,
    state: SegmentState,
    want: &Value,
) -> (String, bool) {
    let got: Result<&str, String> = Query::parse(query)
        .map_err(|e| e.to_string())
        .and_then(|q| q.evaluate(ctx, &Uniform(state)).map_err(|e| e.to_string()))
        .map(|m| match m {
            Match::Yes => "yes",
            Match::No => "no",
            Match::Unknown => "unknown",
        });
    let ok = match (&got, want.as_str()) {
        (Ok(g), Some(w)) => *g == w,
        (Err(_), Some("error")) => true,
        _ => false,
    };
    (format!("{got:?}"), ok)
}

fn plain_row(query: &str, ctx: &EvalContext<'_>, want: &Value) -> (String, bool) {
    let got: Result<bool, String> = Query::parse(query)
        .map_err(|e| e.to_string())
        .and_then(|q| q.matches(ctx).map_err(|e| e.to_string()));
    let ok = match want {
        Value::Bool(w) => got == Ok(*w),
        _ => got.is_err(),
    };
    (format!("{got:?}"), ok)
}

/// Rows to read; the nightly Miri job sets `SEMAFFORE_SAMPLE` to a bound, every other run reads all of them. Zero is
/// no bound.
fn sample() -> Option<usize> {
    std::env::var("SEMAFFORE_SAMPLE")
        .ok()?
        .parse()
        .ok()
        .filter(|rows| *rows > 0)
}

#[test]
fn go_corpus_rows() {
    let rows: Vec<Value> = serde_json::from_str(include_str!("go_corpus_rows.json")).unwrap();
    let mut failures = Vec::new();
    let mut compared = 0_usize;
    for row in rows.iter().take(sample().unwrap_or(usize::MAX)) {
        let query = row["query"].as_str().unwrap();
        let attrs: Map<String, Value> = row["context"].as_object().unwrap().clone();
        // Go reads the key from the attributes `key` and `targetingKey`; here it is a separate field of the context,
        // so rows that read the key of a context without one are not comparable.
        // Go parses a query as written; semaffore's parser joins lines itself (semaphore's rule layer does it before it
        // parses), so a query with a line break is not comparable here.
        if query.contains('\n') || query.contains('\r') {
            continue;
        }
        // Known divergences of semaphore, see state-semaffore.md: a path whose parent exists but whose leaf is missing
        // gives an answer that depends on the neighbouring terms, and an overflowing semver component is accepted.
        if KNOWN_DIVERGENCES.contains(&query) {
            continue;
        }
        let key = attrs.get("key").and_then(Value::as_str);
        if key.is_none()
            && (query.contains("key") || query.contains("Key"))
            && !row["want"].is_string()
        {
            continue;
        }
        compared += 1;
        let ctx = EvalContext::new(&attrs, key.unwrap_or(""), false);
        let (got, ok) = row["states"].as_str().and_then(state_of).map_or_else(
            || plain_row(query, &ctx, &row["want"]),
            |state| segment_row(query, &ctx, state, &row["want"]),
        );
        if !ok {
            failures.push(format!(
                "{query:?} {attrs:?} {} want {} got {got}",
                row["states"], row["want"]
            ));
        }
    }
    assert!(compared > 0, "no row was compared");
    assert!(
        failures.is_empty(),
        "{} of {} rows differ:\n{}",
        failures.len(),
        rows.len(),
        {
            let mut seen: Vec<String> = Vec::new();
            for f in &failures {
                let q = f.clone();
                if !seen.contains(&q) {
                    seen.push(q);
                }
            }
            seen.join("\n")
        }
    );
}
