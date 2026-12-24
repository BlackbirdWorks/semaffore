//! Every rule string of semaphore's rules tests (`tools/golden/rows`), evaluated by the Go parser against a fixed set of
//! contexts. A rule that Go refuses must be refused here; a rule that Go evaluates must give the same answer.

use semaffore_rules::{
    EvalContext, Match, Query, SegmentAnswer, SegmentLookup, SegmentState, SegmentStatus,
};
use serde_json::{Map, Value};

/// Every `segment()` term has the same membership.
struct Uniform(SegmentState);

impl SegmentLookup for Uniform {
    fn answer(&self, _segment: &str, _subject: Option<&Value>) -> SegmentAnswer {
        SegmentAnswer {
            state: self.0,
            status: SegmentStatus::Healthy,
        }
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
    #[derive(Debug)]
    enum RowError {
        Parse(semaffore_rules::ParseError),
        Eval(semaffore_rules::EvalError),
    }

    let got: Result<bool, RowError> = Query::parse(query)
        .map_err(RowError::Parse)
        .and_then(|q| q.matches(ctx).map_err(RowError::Eval));
    let ok = match want {
        Value::Bool(w) => matches!(got, Ok(have) if have == *w),
        Value::String(s) if s == "error" => {
            matches!(got, Err(RowError::Parse(_) | RowError::Eval(_)))
        }
        _ => false,
    };
    let rendered = if ok {
        String::new()
    } else {
        match &got {
            Ok(val) => format!("Ok({val})"),
            Err(RowError::Parse(err)) => format!("Err(Parse({err}))"),
            Err(RowError::Eval(err)) => format!("Err(Eval({err}))"),
        }
    };
    (rendered, ok)
}

/// How many rows to read, or `None` for all of them. Miri runs every row about a thousand times slower, and a replay of
/// the whole corpus finds no undefined behaviour that a spread sample does not, so under Miri a sample is the default
/// (`SEMAFFORE_SAMPLE` changes the bound, zero reads everything); every other run reads all rows.
fn sample() -> Option<usize> {
    let set = std::env::var("SEMAFFORE_SAMPLE")
        .ok()
        .and_then(|rows| rows.parse().ok());
    set.or_else(|| cfg!(miri).then_some(300))
        .filter(|rows| *rows > 0)
}

/// Every `step`th row, so that the sample spreads over the whole corpus (the rows are grouped by flag or by case).
fn step(total: usize) -> usize {
    sample().map_or(1, |rows| total.div_ceil(rows).max(1))
}

const ROWS: &str = include_str!("go_corpus_rows.json");
const ROW_START: &str = r#"{"name":""#;

/// The sampled rows and the number of rows in the file. The file is one line, and parsing all of it is what takes Miri
/// minutes, so the array is cut at its row boundaries first: `},{"name":"` cannot occur inside a string, whose quotes
/// are escaped, and only the rows kept are parsed. A run that reads every row also parses the whole file and checks
/// that the cut found the same rows.
fn read_rows() -> Option<(Vec<Value>, usize)> {
    let body = ROWS.trim().strip_prefix('[')?.strip_suffix(']')?;
    if let Some(keep) = sample() {
        return read_spread(body, keep);
    }
    let pieces: Vec<&str> = body.split(format!("}},{ROW_START}").as_str()).collect();
    let last = pieces.len().checked_sub(1)?;
    let rows = pieces
        .iter()
        .enumerate()
        .step_by(step(pieces.len()))
        .map(|(at, piece)| {
            let start = if at == 0 { "" } else { ROW_START };
            let end = if at == last { "" } else { "}" };
            serde_json::from_str(&format!("{start}{piece}{end}")).ok()
        })
        .collect::<Option<Vec<Value>>>()?;
    Some((rows, pieces.len()))
}

/// About `keep` rows spread over `body` by position, and their number. Only those rows are searched for and parsed:
/// under Miri, splitting the whole file alone takes minutes.
fn read_spread(body: &str, keep: usize) -> Option<(Vec<Value>, usize)> {
    let boundary = format!("}},{ROW_START}");
    let gap = body.len().div_ceil(keep).max(1);
    let rows = (0..body.len())
        .step_by(gap)
        .filter_map(|at| {
            let rest = body.get(body.ceil_char_boundary(at)..)?;
            // the first row starts the file, every later one follows a boundary
            let rest = match at {
                0 => rest,
                _ => rest.get(rest.find(&boundary)?.checked_add(2)?..)?,
            };
            let row = rest
                .find(&boundary)
                .map_or(Some(rest), |end| rest.get(..=end))?;
            Some(serde_json::from_str(row).ok())
        })
        .collect::<Option<Vec<Value>>>()?;
    let read = rows.len();
    Some((rows, read))
}

#[test]
fn go_corpus_rows() {
    let (rows, total) = read_rows().unwrap();
    if sample().is_none() {
        let whole: Vec<Value> = serde_json::from_str(ROWS).unwrap();
        assert_eq!(
            whole, rows,
            "the cut of the file at row boundaries differs from the parse"
        );
    }
    let mut failures = Vec::new();
    let mut compared = 0_usize;
    for row in &rows {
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
        total,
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
