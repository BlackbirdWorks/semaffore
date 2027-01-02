//! Property tests of the decoders of outside input of the OFREP routes: the evaluation context JSON
//! (`FuzzCollectEvalData_Handle` is the Go fuzz target of the neighbouring body decoder, its entry is a seed here) and
//! the configuration parameters of a query. A crash found by a run becomes a row of `REGRESSIONS`.

use std::fmt::Write as _;
use std::sync::Arc;
use std::time::Duration;

use proptest::prelude::{
    Just, ProptestConfig, Strategy, TestCaseError, any, prop, prop_assert, prop_assert_eq,
    prop_oneof, proptest,
};
use rstest::rstest;
use semaffore_http::Target;
use semaffore_http::decode_eval_context;
use semaffore_testhelpers::gofuzz;
use serde_json::{Map, Value, json};

const LIMIT: Duration = Duration::from_secs(20);
const STACK: usize = 2 * 1024 * 1024;

/// Bodies that crashed or hung a run, by name.
const REGRESSIONS: &[(&str, &[u8])] = &[];

/// What `work` gives on a bounded thread; a hang fails the test.
fn in_time<T: Send + 'static>(work: impl FnOnce() -> T + Send + 'static) -> T {
    gofuzz::bounded(LIMIT, STACK, work).unwrap()
}

/// The context the evaluation routes read from `body`, as one object: the key is its `targetingKey` again.
fn decode_context(body: &[u8]) -> Result<Option<Map<String, Value>>, ()> {
    let read = decode_eval_context(body, true, false, &Arc::default()).map_err(|_| ())?;
    Ok(read.map(|(context, _)| {
        let mut members = context.attributes;
        if !context.key.is_empty() {
            members.insert("targetingKey".to_owned(), Value::String(context.key));
        }
        members
    }))
}

/// Decode `body` on a bounded thread; the answer is a context or the one error class.
fn decode(body: Vec<u8>) -> Result<Option<Map<String, Value>>, ()> {
    in_time(move || decode_context(&body))
}

fn json_value() -> impl Strategy<Value = Value> {
    let leaf = prop_oneof![
        Just(Value::Null),
        any::<bool>().prop_map(Value::from),
        // numbers that are read back as written: integers a float holds, and fractions (`request_numbers` has the rest)
        (-(1_i64 << 53)..=(1_i64 << 53)).prop_map(Value::from),
        (-1_000_000_000_i32..1_000_000_000).prop_map(|whole| Value::from(f64::from(whole) + 0.5)),
        "\\PC{0,16}".prop_map(Value::from),
        "[\u{0}-\u{1f}\"\\\\/]{0,6}".prop_map(Value::from),
    ];
    leaf.prop_recursive(3, 24, 4, |inner| {
        prop_oneof![
            prop::collection::vec(inner.clone(), 0..4).prop_map(Value::Array),
            prop::collection::btree_map("\\PC{0,6}", inner, 0..4)
                .prop_map(|m| Value::Object(m.into_iter().collect())),
        ]
    })
}

fn object() -> impl Strategy<Value = Map<String, Value>> {
    prop::collection::btree_map("\\PC{0,8}", json_value(), 0..6)
        .prop_map(|m| m.into_iter().collect())
}

proptest! {
    #![proptest_config(ProptestConfig::with_cases(300))]

    #[test]
    fn any_bytes_are_a_context_or_the_one_error(body in prop::collection::vec(any::<u8>(), 0..300)) {
        let _ = decode(body);
    }

    #[test]
    fn any_text_is_a_context_or_the_one_error(body in "\\PC{0,300}") {
        let _ = decode(body.into_bytes());
    }

    #[test]
    fn a_damaged_request_is_a_context_or_the_one_error(
        context in object(),
        at in any::<prop::sample::Index>(),
        piece in prop::sample::select(vec!["{", "}", "[", "]", "\"", "\\", ",", ":", "\\ud800", "\\udc00", "null", "\u{0}"]),
        cut in any::<bool>(),
    ) {
        let mut body = serde_json::to_vec(&json!({ "context": context })).unwrap();
        let pos = at.index(body.len().saturating_add(1));
        if cut && pos < body.len() {
            body.remove(pos);
        } else {
            body.splice(pos..pos, piece.bytes());
        }
        let _ = decode(body);
    }

    #[test]
    fn a_serialised_context_is_read_back_equal(context in object()) {
        let body = serde_json::to_vec(&json!({ "context": context })).unwrap();
        prop_assert_eq!(decode(body), Ok(Some(context)));
    }

    #[test]
    fn the_member_name_is_read_apart_from_case_and_separators(
        context in object(),
        name in prop::sample::select(vec!["context", "Context", "CONTEXT", "con-text", "CON_TEXT", "c-o_n-t_e-x_t"]),
    ) {
        let mut request = Map::new();
        request.insert(name.to_owned(), Value::Object(context.clone()));
        let body = serde_json::to_vec(&request).unwrap();
        prop_assert_eq!(decode(body), Ok(Some(context)));
    }

    #[test]
    fn a_repeated_context_merges_member_by_member(first in object(), second in object(), inner_a in object(), inner_b in object()) {
        // the members of the two have different names, but both hold an object `o` that merges
        let prefixed = |map: &Map<String, Value>, tag: &str, inner: &Map<String, Value>| {
            let mut out: Map<String, Value> = map.iter().map(|(k, v)| (format!("{tag}{k}"), v.clone())).collect();
            let inner = inner.iter().map(|(k, v)| (format!("{tag}{k}"), v.clone())).collect();
            out.insert("o".to_owned(), Value::Object(inner));
            out
        };
        let (one, two) = (prefixed(&first, "1", &inner_a), prefixed(&second, "2", &inner_b));
        let body = format!(
            "{{\"context\":{},\"context\":{}}}",
            serde_json::to_string(&one).unwrap(),
            serde_json::to_string(&two).unwrap()
        );
        let got = decode(body.into_bytes());
        let Ok(Some(merged)) = got else { return Err(TestCaseError::fail(format!("refused: {got:?}"))) };
        for (name, value) in one.iter().chain(two.iter()).filter(|(name, _)| *name != "o") {
            prop_assert_eq!(merged.get(name), Some(value));
        }
        // the members of both inner objects are there; the names differ by the tag
        let Some(Value::Object(o)) = merged.get("o") else { return Err(TestCaseError::fail("o is not an object")) };
        for name in inner_a.keys().map(|k| format!("1{k}")).chain(inner_b.keys().map(|k| format!("2{k}"))) {
            prop_assert!(o.contains_key(&name), "{name:?} lost");
        }
    }

    #[test]
    fn a_repeated_member_of_another_kind_is_refused(name in "[a-z]{1,4}") {
        let body = format!("{{\"context\":{{\"{name}\":true}},\"context\":{{\"{name}\":1}}}}");
        prop_assert_eq!(decode(body.into_bytes()), Err(()));
    }

    #[test]
    fn decode_eval_context_for_matches_full_on_random_bytes(
        body in prop::collection::vec(any::<u8>(), 0..300),
        allow_date in any::<bool>(),
    ) {
        let needed = [
            Box::from("plan"),
            Box::from("anonymous"),
            Box::from("semaphore"),
            Box::from("gofeatureflag"),
        ];
        let enrichment = Arc::default();
        let full = decode_eval_context(&body, allow_date, false, &enrichment)
            .map(|opt| opt.map(|(ctx, _)| ctx));
        let fast =
            semaffore_http::decode_eval_context_for(&body, allow_date, &enrichment, &needed);
        match (full, fast) {
            (Err(_), Err(_)) | (Ok(None), Ok(None)) => {}
            (Ok(Some(want)), Ok(Some(got))) => {
                prop_assert_eq!(&got.key, &want.key);
                prop_assert_eq!(got.anonymous, want.anonymous);
                for name in &needed {
                    prop_assert_eq!(
                        got.attributes.get(name.as_ref()),
                        want.attributes.get(name.as_ref())
                    );
                }
            }
            (want, got) => {
                return Err(TestCaseError::fail(format!(
                    "mismatch allow_date={allow_date}: want={want:?}, got={got:?}"
                )));
            }
        }
    }

    #[test]
    fn decode_eval_context_for_matches_full_on_objects(
        mut context in object(),
        allow_date in any::<bool>(),
        include_semaphore in any::<bool>(),
        include_gff in any::<bool>(),
        needed in prop::collection::vec(
            prop::sample::select(vec!["plan", "anonymous", "semaphore", "gofeatureflag", "region"]),
            0..4,
        ),
    ) {
        if include_semaphore {
            context.insert(
                "semaphore".to_owned(),
                json!({ "currentDateTime": "2026-01-01T00:00:00Z", "flagList": ["a"] }),
            );
        }
        if include_gff {
            context.insert(
                "gofeatureflag".to_owned(),
                json!({ "currentDateTime": "2026-01-01T00:00:00Z", "extra": 1 }),
            );
        }
        let body = serde_json::to_vec(&json!({ "context": context })).unwrap();
        let wanted: Vec<Box<str>> = needed.into_iter().map(Box::from).collect();
        let enrichment = Arc::default();
        let full = decode_eval_context(&body, allow_date, false, &enrichment)
            .map(|opt| opt.map(|(ctx, _)| ctx));
        let fast =
            semaffore_http::decode_eval_context_for(&body, allow_date, &enrichment, &wanted);
        match (full, fast) {
            (Err(_), Err(_)) | (Ok(None), Ok(None)) => {}
            (Ok(Some(want)), Ok(Some(got))) => {
                prop_assert_eq!(&got.key, &want.key);
                prop_assert_eq!(got.anonymous, want.anonymous);
                for name in &wanted {
                    prop_assert_eq!(
                        got.attributes.get(name.as_ref()),
                        want.attributes.get(name.as_ref())
                    );
                }
            }
            (want, got) => {
                return Err(TestCaseError::fail(format!(
                    "mismatch allow_date={allow_date}: want={want:?}, got={got:?}"
                )));
            }
        }
    }

    #[test]
    fn a_query_is_a_target_or_nothing(raw in "\\PC{0,200}") {
        let target = gofuzz::bounded(LIMIT, STACK, move || Target::from_query(&raw)).unwrap();
        if let Some(target) = target {
            // asking the question never panics, whatever the version and the date
            let _ = target.behind("v1", None);
            let _ = target.behind("", Some(jiff::Timestamp::UNIX_EPOCH));
        }
    }

    #[test]
    fn the_configuration_parameters_are_found(
        etag in "[ -~]{1,20}",
        stamp in prop_oneof![Just(String::new()), any::<i32>().prop_map(|n| n.to_string()), "\\PC{0,12}"],
        before in "[a-z=]{0,8}",
    ) {
        let escaped: String = etag.bytes().fold(String::new(), |mut out, b| {
            let _ = write!(out, "%{b:02X}");
            out
        });
        let raw = format!("{before}&flagConfigEtag={escaped}&flagConfigLastModified={stamp}");
        let target = Target::from_query(&raw);
        // whether it is behind the tag that was sent, and behind another
        let got = target.map(|target| {
            let other = format!("{etag}x");
            (target.behind(&etag, None), target.behind(&other, None))
        });
        prop_assert_eq!(got, Some((false, true)), "the escaped tag {:?} of {:?}", etag, raw);
    }
}

#[rstest]
fn the_go_seed_and_the_regressions_are_a_context_or_the_one_error() {
    let seed = include_str!("../fixtures/fuzz_seeds/FuzzCollectEvalData_Handle-d60fa5b208d0bb12");
    let mut bodies = gofuzz::bytes(seed);
    assert_eq!(bodies.len(), 1, "the Go corpus entry has one value");
    bodies.extend(REGRESSIONS.iter().map(|(_, body)| body.to_vec()));
    for body in bodies {
        for cut in 0..=body.len() {
            let _ = decode(body.get(..cut).unwrap_or(&body).to_vec());
        }
    }
    // the seed has no `context` member: a request without one has no context
    assert_eq!(decode(br#"{"events":[{"key":"pub"}]}"#.to_vec()), Ok(None));
}
