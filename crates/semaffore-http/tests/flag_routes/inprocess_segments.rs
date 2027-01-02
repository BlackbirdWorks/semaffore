//! The segments of the flags that the in-process providers read: every row of `inprocess_segments.jsonl`, recorded from
//! semaphore (`tools/golden/inprocess_segments`), and what follows a snapshot segment while the relay runs (semaphore
//! `snapshot_inline_test.go`, `segments_await_test.go`, `inprocess_compat_test.go`).

use semaffore_testhelpers::segment_stats;
use semaffore_testhelpers::snapshot_of;
use std::collections::{BTreeMap, HashMap};
use std::sync::{Arc, mpsc};
use std::time::Duration;

use crate::common::sample_value;
use axum::body::Body;
use axum::http::{Request, StatusCode, header};
use http_body_util::BodyExt as _;
use rstest::rstest;
use semaffore_config::ApiKey;
use semaffore_core::{
    Builds, CallBound, ChangeFeed, ChangeLane, ConnStates, Due, FlagSetState, InProcess,
    InlineLimits, MetaRead, Normalize, PUBLIC_NAME, Registry, SegmentSetup, Segments,
    SegmentsHandle, Status, Store, SystemTicker, Transport,
};
use semaffore_eval::Queries;
use semaffore_http::full_message;
use semaffore_http::{
    AppState, FLAG_CHANGE, FLAG_CONFIGURATION, Settings, StoreWait, ops_router, router,
};
use semaffore_testhelpers::{FixedClock, ManualTicker, MemoryStore, segments_file, watch_pass};
use serde::Deserialize;
use serde_json::{Value, json};
use tower::ServiceExt as _;

const VECTORS: &str = include_str!("../fixtures/flag_routes_vectors/inprocess_segments.jsonl");
/// The key of the flag set.
const KEY: &str = "segments";
const START: Duration = Duration::from_secs(30);
const FLAG: &str = "f:\n  variations: {on: true, off: false}\n  targeting:\n    - {query: 'targetingKey in segment(\"s\")', variation: on}\n  defaultRule: {variation: off}\n";
const SNAPSHOT: &str = "  - {name: s, connection: audiences, mode: snapshot}\n";
/// A snapshot that is read again when the value of a key changes.
const VERSIONED: &str =
    "  - {name: s, connection: audiences, mode: snapshot, version: {key: ver}}\n";
const STATIC: &str = "  - {name: s, members: [alice]}\n";
const WAITING: &str = "waiting-for-snapshot-segments";

/// One recorded flag set. A bound of zero is the default.
#[derive(Debug, Default, Deserialize)]
#[serde(rename_all = "camelCase", default, deny_unknown_fields)]
struct Case {
    name: String,
    flags: String,
    segments: String,
    store: HashMap<String, Vec<String>>,
    unloaded: bool,
    public: bool,
    trim_lower: bool,
    max_id: usize,
    ids: usize,
    bytes: usize,
    flag_bytes: usize,
    set_bytes: usize,
    awaited: usize,
    configuration: String,
    tag: String,
    change: String,
}

impl Case {
    fn of(segments: &str) -> Self {
        Self {
            flags: FLAG.to_owned(),
            segments: segments.to_owned(),
            ..Self::default()
        }
    }

    fn in_process(&self) -> InProcess {
        let default = InlineLimits::default();
        let or = |value: usize, default: usize| if value == 0 { default } else { value };
        InProcess {
            limits: InlineLimits {
                segment_ids: or(self.ids, default.segment_ids),
                segment_bytes: or(self.bytes, default.segment_bytes),
                flag_bytes: or(self.flag_bytes, default.flag_bytes),
                flag_set_bytes: or(self.set_bytes, default.flag_set_bytes),
            },
            ..InProcess::default()
        }
    }
}

struct Relay {
    state: AppState,
    store: Arc<MemoryStore>,
    segments: Arc<Segments>,
    ticker: Arc<ManualTicker>,
    states: ConnStates,
}

impl Relay {
    fn new(case: &Case, in_process: Option<InProcess>) -> Self {
        let store = Arc::new(MemoryStore::new());
        let document = semaffore_testhelpers::segments_document(&segments_file(&format!(
            "segments:\n{}",
            case.segments
        )))
        .expect("segments");
        let connection: Arc<dyn Store> = Arc::<MemoryStore>::clone(&store);
        let connections = ConnStates::default();
        let setup = SegmentSetup {
            states: connections.clone(),
            call: CallBound::default(),
            stores: [("audiences".to_owned(), connection)].into(),
            prefixes: BTreeMap::new(),
            clock: Arc::new(SystemTicker::start()),
            lru: None,
            max_id: case.max_id,
            normalize: if case.trim_lower {
                Normalize::TrimLower
            } else {
                Normalize::None
            },
        };
        let segments = Arc::new(setup.build(&document.segments));
        let registry = Arc::new(Registry::default());
        registry.store(snapshot_of(vec![flag_set(case, &segments)]));
        let ticker = Arc::new(ManualTicker::default());
        let status = Arc::new(Status::new());
        status.pass_done(false, false, false);
        Self {
            state: AppState {
                registry,
                status,
                clock: Arc::new(FixedClock::epoch()),
                settings: Arc::new(Settings {
                    snapshot_wait: Arc::new(StoreWait::new(
                        START,
                        Arc::<ManualTicker>::clone(&ticker),
                    )),
                    in_process: in_process.map(Arc::new),
                    ..Settings::default()
                }),
            },
            store,
            segments,
            states: connections,
            ticker,
        }
    }

    fn put(&self, name: &str, members: &[&str]) {
        self.store
            .put_set(&format!("semaphore:segment:{{{name}}}"), members);
    }

    async fn load(&self) {
        // as a build: the metadata is read first
        self.segments.follow_meta().await;
        assert_eq!(self.segments.refresh().await, 0, "each segment is read");
    }

    /// Look at the versions and read what changed; the number of segments that could not be read.
    async fn poll(&self) -> usize {
        watch_pass(&self.segments, "audiences", Due::ALL, None).await
    }

    async fn send(&self, request: axum::http::request::Builder) -> (StatusCode, String, String) {
        let request = request.body(Body::empty()).expect("request");
        let response = match router(self.state.clone()).oneshot(request).await {
            Ok(response) => response,
            Err(never) => match never {},
        };
        let tag = response
            .headers()
            .get(header::ETAG)
            .map_or("", |tag| tag.to_str().expect("text"))
            .to_owned();
        let status = response.status();
        let body = response.into_body().collect().await.expect("body");
        let body = String::from_utf8(body.to_bytes().to_vec()).expect("text");
        (status, tag, body)
    }

    /// The configuration and the change answer: the tag and the body of each.
    async fn answers(&self, public: bool) -> [(String, String); 2] {
        let keyed = |request: axum::http::request::Builder| {
            if public {
                request
            } else {
                request.header("x-api-key", sample_value(KEY))
            }
        };
        let (_, tag, body) = self.send(keyed(Request::post(FLAG_CONFIGURATION))).await;
        let (_, change_tag, change) = self.send(keyed(Request::get(FLAG_CHANGE))).await;
        [(tag, body), (change_tag, change)]
    }

    async fn query(&self) -> Value {
        let [(_, body), _] = self.answers(false).await;
        let body: Value = serde_json::from_str(&body).expect("JSON");
        body["flags"]["f"]["targeting"][0]["query"].clone()
    }

    /// The reason of `/readyz` while it is not ready.
    async fn unready(&self) -> Option<String> {
        let (status, _, body) = self.send(Request::get("/readyz")).await;
        let body: Value = serde_json::from_str(&body).expect("JSON");
        (status != StatusCode::OK).then(|| body["reason"].as_str().expect("a reason").to_owned())
    }
}

fn flag_set(case: &Case, segments: &Arc<Segments>) -> FlagSetState {
    let flags = semaffore_testhelpers::flags(&case.flags).expect("flags").0;
    let queries = Queries::for_flags(flags.values());
    let terms: BTreeMap<_, _> = flags
        .iter()
        .map(|(key, flag)| (key.clone(), Arc::<[_]>::from(queries.segment_terms(flag))))
        .filter(|(_, terms)| !terms.is_empty())
        .collect();
    let keys = (!case.public).then(|| ApiKey::from(sample_value(KEY)));
    semaffore_testhelpers::flag_set(
        "a".to_owned(),
        keys.into_iter().collect(),
        (flags, queries),
        "v".to_owned(),
        Arc::default(),
    )
    .with_segments(terms, Some(SegmentsHandle(Arc::clone(segments))))
}

#[rstest]
#[tokio::test]
async fn the_answers_are_the_ones_of_semaphore() {
    let mut rows = 0_usize;
    for line in VECTORS.lines() {
        let case: Case = serde_json::from_str(line).expect("a row");
        let name = &case.name;
        let relay = Relay::new(&case, Some(case.in_process()));
        for (segment, members) in &case.store {
            let members: Vec<&str> = members.iter().map(String::as_str).collect();
            relay.put(segment, &members);
        }
        if !case.unloaded {
            relay.load().await;
        }
        let [(tag, body), (_, change)] = relay.answers(case.public).await;
        assert_eq!(body, case.configuration, "{name}: configuration");
        assert_eq!(tag, case.tag, "{name}: tag");
        assert_eq!(change, case.change, "{name}: change");
        let waits = relay.unready().await;
        // a probe makes no configuration, so it does not see that the flags before have used up the bytes of the flag set
        // exactly: the relay waits here where semaphore does not
        let waits_alone = name == "no room for a flag that waits";
        let want = (case.awaited > 0 || waits_alone).then(|| WAITING.to_owned());
        assert_eq!(waits, want, "{name}: readiness");
        rows = rows.saturating_add(1);
    }
    assert!(rows > 70, "{rows} rows");
}

#[rstest]
#[tokio::test]
async fn both_answers_follow_the_members_of_a_snapshot() {
    let relay = Relay::new(&Case::of(VERSIONED), Some(InProcess::default()));
    let unloaded = relay.answers(false).await;
    relay.put("s", &["alice"]);
    relay.store.put_version("ver", "1");
    relay.load().await;
    let first = relay.answers(false).await;
    assert_eq!(relay.query().await, json!(r#"(targetingKey in ["alice"])"#));
    relay.store.put_version("ver", "2");
    assert_eq!(relay.poll().await, 0);
    assert_eq!(segment_stats(&relay.segments).snapshot_loads, 2);
    assert_eq!(
        relay.answers(false).await,
        first,
        "the same members, read again"
    );
    assert_eq!(
        relay.states.member_lists(),
        1,
        "written once for the same members"
    );
    relay.put("s", &["alice", "bob"]);
    relay.store.put_version("ver", "3");
    assert_eq!(relay.poll().await, 0);
    let second = relay.answers(false).await;
    for (at, route) in ["configuration", "change"].into_iter().enumerate() {
        let [unloaded, first, second] = [&unloaded[at], &first[at], &second[at]];
        assert_ne!(first.0, unloaded.0, "{route}: tag of the first load");
        assert_ne!(second.0, first.0, "{route}: tag of other members");
        assert_ne!(second.1, first.1, "{route}: body of other members");
    }
    relay.store.set_down(true);
    relay.store.put_version("ver", "4");
    assert_eq!(relay.poll().await, 1);
    assert_eq!(relay.answers(false).await, second, "a store that is down");
}

#[rstest]
#[tokio::test]
async fn requests_at_once_share_one_build_of_the_newest_members() {
    let relay = Relay::new(&Case::of(VERSIONED), Some(InProcess::default()));
    relay.put("s", &["alice"]);
    relay.store.put_version("ver", "1");
    relay.load().await;
    for (name, changes, lists) in [("the first load", 0, 1), ("three changes unasked", 3, 2)] {
        for at in 0..changes {
            relay.put("s", &["alice", &format!("member-{at}")]);
            relay.store.put_version("ver", &format!("{name}-{at}"));
            assert_eq!(relay.poll().await, 0, "{name}");
        }
        let (a, b, c) = tokio::join!(
            relay.answers(false),
            relay.answers(false),
            relay.answers(false)
        );
        assert!(a == b && b == c, "{name}: one answer for all");
        assert_eq!(relay.states.member_lists(), lists, "{name}: lists");
    }
    assert_eq!(
        relay.query().await,
        json!(r#"(targetingKey in ["alice","member-2"])"#),
    );
}

/// Ask the flag set for one answer through its flight; a build this call starts says so and waits to be released.
async fn held_build(
    builds: Builds,
    set: Arc<FlagSetState>,
    change: bool,
    started: tokio::sync::mpsc::UnboundedSender<()>,
    release: mpsc::Receiver<()>,
) -> (String, Vec<u8>) {
    let own = Arc::clone(&set);
    let shown = InProcess::default();
    let hold = move || {
        let _ = started.send(());
        let _ = release.recv();
    };
    if change {
        let job = || {
            move || {
                let made = own.flag_change(Some(&InProcess::default()));
                hold();
                made
            }
        };
        let made = set.flag_change_once(&builds, Some(&shown), job).await;
        let made = made.expect("a change");
        (made.tag.clone(), made.body.to_vec())
    } else {
        let job = || {
            move || {
                let made = own.flag_configuration(&InProcess::default());
                hold();
                made
            }
        };
        let made = set.flag_configuration_once(&builds, &shown, job).await;
        let made = made.expect("a configuration");
        (made.tag(&[]), made.body(&[]).0.to_vec())
    }
}

/// Poll a request once: it has to wait.
async fn waits<F: Future + Unpin>(request: &mut F, name: &str) {
    tokio::select! {
        biased;
        _ = request => panic!("{name}: the request has to wait"),
        () = std::future::ready(()) => {}
    }
}

/// Wait until the build of `request` is made and held.
async fn held<F: Future + Unpin>(
    request: &mut F,
    started: &mut tokio::sync::mpsc::UnboundedReceiver<()>,
    name: &str,
) {
    tokio::select! {
        biased;
        _ = request => panic!("{name}: the build is held"),
        _ = started.recv() => {}
    }
}

/// A request that finds a build of older members under way is not answered with it: the client may hold the change hash
/// of the newer ones, and would never ask again. It waits for one more build at most, whatever changes meanwhile.
#[rstest]
#[case::configuration("configuration", false, false)]
#[case::configuration_changed_again("configuration", false, true)]
#[case::change("change", true, false)]
#[case::change_changed_again("change", true, true)]
#[tokio::test]
async fn a_request_that_joins_a_build_of_older_members_gets_the_newer_ones(
    #[case] name: &str,
    #[case] change: bool,
    #[case] again: bool,
) {
    let relay = Relay::new(&Case::of(VERSIONED), Some(InProcess::default()));
    relay.put("s", &["alice"]);
    relay.store.put_version("ver", "1");
    relay.load().await;
    let set = relay.state.registry.load().sets().next().cloned();
    let set = set.expect("a flag set");
    let (started, mut has_started) = tokio::sync::mpsc::unbounded_channel();
    let (release, gate) = mpsc::channel();
    let mut first = Box::pin(held_build(
        relay.state.settings.builds.clone(),
        Arc::clone(&set),
        change,
        started.clone(),
        gate,
    ));
    held(&mut first, &mut has_started, &format!("{name}, first")).await;

    relay.put("s", &["bob"]);
    relay.store.put_version("ver", "2");
    assert_eq!(relay.poll().await, 0, "{name}");
    let (release_next, gate) = mpsc::channel();
    let mut second = Box::pin(held_build(
        relay.state.settings.builds.clone(),
        Arc::clone(&set),
        change,
        started.clone(),
        gate,
    ));
    waits(&mut second, name).await;
    release.send(()).expect("the first build listens");
    let old = first.await;

    // the second request starts the build of the newer members
    held(&mut second, &mut has_started, &format!("{name}, second")).await;
    let shown = InProcess::default();
    let current = if change {
        let made = set.flag_change(Some(&shown)).expect("a change");
        (made.tag.clone(), made.body.to_vec())
    } else {
        let made = set.flag_configuration(&shown).expect("a configuration");
        (made.tag(&[]), made.body(&[]).0.to_vec())
    };
    if again {
        relay.put("s", &["carol"]);
        relay.store.put_version("ver", "3");
        assert_eq!(relay.poll().await, 0, "{name}");
    }
    release_next.send(()).expect("the second build listens");
    let answer = second.await;
    assert_ne!(answer, old, "{name}: not the answer of the older members");
    assert_eq!(answer, current, "{name}: the members of its time");

    let [configuration, change_now] = relay.answers(false).await;
    let (tag, body) = if change { change_now } else { configuration };
    assert_eq!(answer == (tag, body.into_bytes()), !again, "{name}: now");
}

/// A flag whose only rule has the query given as a YAML scalar: the text after `query:`, with its lines.
fn shape_flag(name: &str, scalar: &str) -> String {
    format!(
        "{name}:\n  variations: {{on: true, off: false}}\n  targeting:\n    - name: shape\n      query: {scalar}\n      variation: on\n  defaultRule: {{name: default, variation: off}}\n"
    )
}

/// The answers of the relay for `contexts`, each as value and variant.
async fn evaluated(relay: &Relay, flag: &str, contexts: &[Value]) -> Vec<(Value, Value)> {
    let mut answers = Vec::with_capacity(contexts.len());
    for context in contexts {
        let request = Request::post(format!("/ofrep/v1/evaluate/flags/{flag}"))
            .header("x-api-key", sample_value(KEY))
            .header(header::CONTENT_TYPE, "application/json")
            .body(Body::from(json!({ "context": context }).to_string()))
            .expect("request");
        let response = match router(relay.state.clone()).oneshot(request).await {
            Ok(response) => response,
            Err(never) => match never {},
        };
        assert_eq!(response.status(), StatusCode::OK, "{flag}: {context}");
        let body = response.into_body().collect().await.expect("body");
        let body: Value = serde_json::from_slice(&body.to_bytes()).expect("JSON");
        answers.push((body["value"].clone(), body["variant"].clone()));
    }
    answers
}

/// The flags of `names` whose configuration, served to an in-process provider and evaluated with no segment, does not
/// answer as the relay does: refused, or another answer.
async fn unlike_the_relay(case: &Case, names: &[&str], contexts: &[Value]) -> Vec<String> {
    let relay = Relay::new(case, Some(InProcess::default()));
    relay.load().await;
    let [(_, body), _] = relay.answers(false).await;
    let body: Value = serde_json::from_str(&body).expect("JSON");
    let served = Relay::new(
        &Case {
            flags: body["flags"].to_string(),
            ..Case::of(STATIC)
        },
        None,
    );
    let mut unlike = Vec::new();
    for name in names {
        let flag = &body["flags"][*name];
        assert!(flag.is_object(), "{name}: the flag is served");
        if flag["metadata"]
            .get("semaphore_in_process_refused")
            .is_some()
        {
            unlike.push(format!("{name} (refused)"));
            continue;
        }
        assert!(
            !flag.to_string().contains("segment("),
            "{name}: no segment term is left"
        );
        if evaluated(&served, name, contexts).await != evaluated(&relay, name, contexts).await {
            unlike.push(format!("{name} (another answer)"));
        }
    }
    unlike
}

/// semaphore `TestEvaluator_ConfigBody_EqualsTheRelayAnswer`: whatever the lines of the query.
#[rstest]
#[tokio::test]
async fn a_rule_over_lines_is_served_as_the_relay_answers_it() {
    const MEMBER: &str = r#"targetingKey in segment("small")"#;
    const PLAN: &str = r#"plan eq "pro""#;
    // the flag is on, for the contexts in their order below, in semaphore's `want` lists
    const ALICE: [bool; 5] = [true, false, false, true, false];
    const ANY_OF: [bool; 5] = [true, false, true, true, false];
    const PRO_MEMBER: [bool; 5] = [false, false, false, true, false];
    const NOTE: [bool; 5] = [true, false, false, true, true];
    let shapes = [
        ("single-line", format!("'{MEMBER}'")),
        (
            "literal-strip",
            format!("|-\n        {PLAN} or\n        {MEMBER}"),
        ),
        ("literal-keep-newline", format!("|\n        {MEMBER}")),
        ("folded-keep-newline", format!(">\n        {MEMBER}")),
        (
            "folded-lines",
            format!(">\n        {PLAN} or\n        {MEMBER}"),
        ),
        (
            "folded-strip",
            format!(">-\n        {PLAN} or\n        {MEMBER}"),
        ),
        (
            "folded-more-indented",
            format!(">\n        {PLAN} or\n          {MEMBER}"),
        ),
        ("and", format!("|-\n        {PLAN}\n        and {MEMBER}")),
        ("or", format!("|-\n        {PLAN}\n        or {MEMBER}")),
        (
            "nested",
            format!(
                "|-\n        (\n          {PLAN} and (\n            {MEMBER}\n          )\n        ) or not (targetingKey pr)"
            ),
        ),
        (
            "term-split",
            "|-\n        targetingKey in\n        segment(\"small\")".to_owned(),
        ),
        (
            "space-before-newline",
            r#""plan eq \"pro\" or \ntargetingKey in segment(\"small\")""#.to_owned(),
        ),
        (
            "crlf",
            r#""plan eq \"pro\"\r\nor targetingKey in segment(\"small\")\r\n""#.to_owned(),
        ),
        (
            "leading-newline",
            r#""\ntargetingKey in segment(\"small\")""#.to_owned(),
        ),
        (
            "tab-indented",
            r#""\ttargetingKey in segment(\"small\")""#.to_owned(),
        ),
        (
            "quoted-value-over-lines",
            format!("|-\n        note eq \"two\n        words\" or {MEMBER}"),
        ),
        (
            "several-rules",
            format!(
                "|-\n        {MEMBER}\n      variation: on\n    - name: second\n      query: |\n        {PLAN} or\n        {MEMBER}"
            ),
        ),
    ];
    // the date is before the clock of the relay, the Unix epoch
    let scheduled = include_str!("../fixtures/inprocess_segments_01.txt")
        .replace("@PLAN@", PLAN)
        .replace("@MEMBER@", MEMBER);
    let flags: String = shapes
        .iter()
        .map(|(name, scalar)| shape_flag(name, scalar))
        .chain([scheduled])
        .collect();
    let names: Vec<&str> = shapes
        .iter()
        .map(|(name, _)| *name)
        .chain(["scheduled"])
        .collect();
    assert_eq!(names.len(), 18);
    let want: Vec<(&str, Vec<Value>)> = names
        .iter()
        .copied()
        .zip([
            ALICE, ANY_OF, ALICE, ALICE, ANY_OF, ANY_OF, ANY_OF, PRO_MEMBER, ANY_OF, PRO_MEMBER,
            ALICE, ANY_OF, ANY_OF, ALICE, ALICE, NOTE, ANY_OF, // `scheduled`
            ANY_OF,
        ])
        .map(|(name, on)| (name, on.into_iter().map(Value::from).collect()))
        .collect();
    let case = Case {
        flags,
        ..Case::of("  - {name: small, members: [alice, bob]}\n")
    };
    let contexts = [
        json!({"targetingKey": "alice"}),
        json!({"targetingKey": "mallory"}),
        json!({"targetingKey": "mallory", "plan": "pro"}),
        json!({"targetingKey": "alice", "plan": "pro"}),
        json!({"targetingKey": "mallory", "note": "two words"}),
    ];
    let relay = Relay::new(&case, Some(InProcess::default()));
    relay.load().await;
    let mut answers = Vec::new();
    for name in &names {
        let values = evaluated(&relay, name, &contexts).await;
        answers.push((*name, values.into_iter().map(|(value, _)| value).collect()));
    }
    assert_eq!(answers, want, "the relay");
    let unlike = unlike_the_relay(&case, &names, &contexts).await;
    assert!(unlike.is_empty(), "{} of 18: {unlike:#?}", unlike.len());
}

/// The contexts of the Go table: every key with every set of attributes.
fn every_subject() -> Vec<Value> {
    let keys = [
        "alice",
        "robert",
        "mallory",
        "say hi",
        "ünï ☃",
        "a]b, c",
        "O'Neil",
        "say \"hi\"",
        "back\\slash",
        "or",
        "in",
        "x]",
        "42",
        "007",
        "-5",
        "Alice",
    ];
    let extras = [
        json!({}),
        json!({"plan": "platinum"}),
        json!({"uid": 42}),
        json!({"uid": 42.0}),
        json!({"uid": "42"}),
        json!({"uid": 42.5}),
        json!({"uid": "4.2e1"}),
        json!({"uid": "-0"}),
        json!({"uid": -0.0}),
        json!({"uid": -5}),
        json!({"uid": "007"}),
        json!({"uid": 7}),
        json!({"uid": "alice"}),
        json!({"uid": ""}),
        json!({"uid": true}),
        json!({"uid": "carol", "contact": "carol"}),
        json!({"contact": "alice"}),
        json!({"contact": "robert", "plan": "platinum"}),
        json!({"user": {"id": "robert"}}),
        json!({"user": {"id": 42.0}}),
        json!({"user": {}}),
    ];
    keys.iter()
        .flat_map(|key| {
            extras.iter().map(move |extra| {
                let mut context = extra.clone();
                context["targetingKey"] = json!(key);
                context
            })
        })
        .collect()
}

/// semaphore `TestInternalFlag_InlineSegments_EqualsTheRelayAnswer`, through the served configuration.
#[rstest]
#[tokio::test]
async fn a_written_flag_answers_as_the_relay_does_for_every_subject() {
    let queries = [
        ("member", r#"targetingKey in segment("beta")"#),
        ("negated", r#"not (targetingKey in segment("beta"))"#),
        (
            "or",
            r#"plan eq "platinum" or targetingKey in segment("beta")"#,
        ),
        (
            "and-not-two",
            r#"targetingKey in segment("beta") and not (contact in segment("other"))"#,
        ),
        (
            "or-not",
            r#"not (targetingKey in segment("other")) or contact in segment("beta")"#,
        ),
        ("nobody", r#"targetingKey in segment("nobody")"#),
        ("not-empty", r#"not (targetingKey in segment("nobody"))"#),
        ("attribute", r#"uid in segment("beta")"#),
        ("not-attribute", r#"not (uid in segment("beta"))"#),
        (
            "nested-group",
            r#"(plan eq "platinum" and (uid in segment("beta") or uid in segment("other"))) or not (uid pr)"#,
        ),
        (
            "unicode-before",
            r#"note eq "ünï ☃ ñandú" or targetingKey in segment("beta")"#,
        ),
        ("spaced", "targetingKey   in  segment( \"beta\" )"),
        (
            "mixed-in-group",
            r#"not (plan eq "platinum" and not (targetingKey in segment("beta")))"#,
        ),
        (
            "or-over-lines",
            "plan eq \"platinum\" or\ntargetingKey in segment(\"beta\")\n",
        ),
        ("term-split", "targetingKey in\r\n  segment(\"beta\")"),
        (
            "group-over-lines",
            "not (\n  plan eq \"platinum\"\n  and uid in segment(\"beta\")\n)",
        ),
    ];
    let flags: String = queries
        .iter()
        .map(|(name, query)| {
            let scalar = serde_json::to_string(query).expect("a string");
            shape_flag(name, &scalar)
        })
        .collect();
    let case = Case {
        flags,
        ..Case::of(
            "  - {name: beta, members: [alice, robert, 'say hi', 'ünï ☃', 'a]b, c', \"O'Neil\", 'or', 'in', '007', 'x]']}\n  - {name: nobody, members: []}\n  - {name: other, members: [carol, alice]}\n",
        )
    };
    let contexts = every_subject();
    let names: Vec<&str> = queries.iter().map(|(name, _)| *name).collect();
    let unlike = unlike_the_relay(&case, &names, &contexts).await;
    assert!(unlike.is_empty(), "{} of 16: {unlike:#?}", unlike.len());
}

/// The readiness answers from what the publish computed: it writes no member list, which only a client asks for.
#[rstest]
#[case::static_members(STATIC)]
#[case::snapshot(SNAPSHOT)]
#[tokio::test]
async fn the_readiness_probe_builds_nothing(#[case] segments: &str) {
    let relay = Relay::new(&Case::of(segments), Some(InProcess::default()));
    relay.put("s", &["alice"]);
    relay.load().await;
    let both = tokio::join!(relay.unready(), relay.unready());
    assert_eq!(both, (None, None), "two probes at once");
    assert_eq!(relay.states.member_lists(), 0, "after the probes");
    let _ = relay.answers(false).await;
    assert_eq!(relay.states.member_lists(), 1, "after a client");
}

/// What was made for an earlier answer does not keep the set that a newer one replaced.
#[rstest]
#[case::probed_only(false)]
#[case::asked_by_a_client(true)]
#[tokio::test]
async fn a_replaced_set_of_members_is_not_kept(#[case] asked: bool) {
    let relay = Relay::new(&Case::of(VERSIONED), Some(InProcess::default()));
    relay.put("s", &["alice"]);
    relay.store.put_version("ver", "1");
    relay.load().await;
    assert_eq!(relay.unready().await, None);
    if asked {
        let _ = relay.answers(false).await;
    }
    relay.put("s", &["alice", "bob"]);
    relay.store.put_version("ver", "2");
    assert_eq!(relay.poll().await, 0);
    assert_eq!(segment_stats(&relay.segments).snapshot_sets, 1);
}

/// Changing snapshot segments with clients reading the lists: each answer holds the members of now, none of the set
/// before, and one set is alive however many came before it.
#[rstest]
#[tokio::test]
async fn many_changes_of_a_snapshot_leave_one_set_of_members_alive() {
    let relay = Relay::new(&Case::of(VERSIONED), Some(InProcess::default()));
    relay.put("s", &["m-0"]);
    relay.store.put_version("ver", "0");
    relay.load().await;
    for n in 1_usize..=200 {
        let (now, before) = (format!("m-{n}"), format!("m-{}", n.saturating_sub(1)));
        relay.put("s", &[&now]);
        relay.store.put_version("ver", &n.to_string());
        assert_eq!(relay.poll().await, 0, "change {n}");
        let query = relay.query().await.to_string();
        let listed = |id: &str| query.contains(&format!("\\\"{id}\\\""));
        assert_eq!(
            (
                listed(&now),
                listed(&before),
                segment_stats(&relay.segments).snapshot_sets
            ),
            (true, false, 1),
            "change {n}: {query}"
        );
    }
}

#[rstest]
#[case::static_off(STATIC, false, 0)]
#[case::snapshot_off(SNAPSHOT, false, 0)]
#[case::static_on(STATIC, true, 1)]
#[case::snapshot_on(SNAPSHOT, true, 1)]
#[tokio::test]
async fn nothing_is_written_while_in_process_evaluation_is_off(
    #[case] segments: &str,
    #[case] on: bool,
    #[case] lists: u64,
) {
    let relay = Relay::new(&Case::of(segments), on.then(InProcess::default));
    relay.put("s", &["alice"]);
    let waits = (on && segments == SNAPSHOT).then_some(WAITING);
    assert_eq!(relay.unready().await.as_deref(), waits);
    relay.load().await;
    let _ = relay.answers(false).await;
    let request = Request::post("/ofrep/v1/evaluate/flags/f")
        .header("x-api-key", sample_value(KEY))
        .header(header::CONTENT_TYPE, "application/json");
    let (status, _, _) = relay.send(request).await;
    assert_ne!(status, StatusCode::NOT_FOUND, "the evaluation route");
    assert_eq!(relay.states.member_lists(), lists);
}

#[rstest]
#[tokio::test]
async fn the_readiness_waits_for_the_snapshots_and_never_goes_back() {
    let relay = Relay::new(&Case::of(SNAPSHOT), Some(InProcess::default()));
    relay.put("s", &["alice"]);
    assert_eq!(relay.unready().await.as_deref(), Some(WAITING));
    relay.load().await;
    assert_eq!(relay.unready().await, None);
    // a flag set that comes later with a segment that is not loaded
    let later = Relay::new(&Case::of(SNAPSHOT), Some(InProcess::default()));
    let set = flag_set(&Case::of(SNAPSHOT), &later.segments);
    relay.state.registry.store(snapshot_of(vec![set]));
    assert_eq!(relay.unready().await, None, "ready once is ready");
}

#[rstest]
#[tokio::test]
async fn the_readiness_waits_no_longer_than_the_start_bound() {
    let relay = Relay::new(&Case::of(SNAPSHOT), Some(InProcess::default()));
    relay
        .ticker
        .advance(START.saturating_sub(Duration::from_millis(1)));
    assert_eq!(relay.unready().await.as_deref(), Some(WAITING));
    relay.ticker.advance(Duration::from_millis(1));
    assert_eq!(relay.unready().await, None);
}

/// The members are user data: they are in the answer for the key alone.
#[rstest]
#[tokio::test]
async fn no_debug_output_shows_a_member() {
    let relay = Relay::new(&Case::of(STATIC), Some(InProcess::default()));
    let set = relay
        .state
        .registry
        .load()
        .sets()
        .next()
        .cloned()
        .expect("a flag set");
    let configuration = set
        .flag_configuration(&InProcess::default())
        .expect("a configuration");
    assert_eq!(relay.query().await, json!(r#"(targetingKey in ["alice"])"#));
    let shown = format!("{set:?} {configuration:?}");
    // the text itself is not printed: it is what may hold a member or a credential
    assert!(!shown.contains("alice"), "a Debug text shows a member");
}

/// semaphore `SnapshotChanged`: new members of a snapshot segment are told as an update of the flags that use it, each
/// side with the members it had, under a new tag; a flag set whose members did not move is told nothing.
#[rstest]
#[tokio::test]
async fn new_members_of_a_snapshot_are_told_to_the_streams() {
    let relay = Relay::new(&Case::of(VERSIONED), Some(InProcess::default()));
    let shown = InProcess::default();
    let registry = &relay.state.registry;
    let feed = Arc::new(ChangeFeed::new());
    registry.tell_changes(Arc::<ChangeFeed>::clone(&feed));
    registry.follow_members(shown.limits.clone());
    let mut lanes = [Transport::Sse, Transport::WebSocket].map(|to| feed.subscribe(to));
    let tag = || {
        let snapshot = registry.load();
        let set = snapshot.told_set("a").expect("the flag set");
        snapshot.identity(set).tag.to_string()
    };
    let mut before = r#""semaphore_in_process_refused""#.to_owned();
    for (version, members) in [
        ("1", vec!["alice"]),
        ("2", vec!["alice", "bob"]),
        ("3", vec![]),
    ] {
        let old = tag();
        relay.put("s", &members);
        relay.store.put_version("ver", version);
        if version == "1" {
            relay.load().await;
        } else {
            assert_eq!(relay.poll().await, 0, "{version}");
        }
        // the load told it, with no look at the clock
        let installed = tokio::time::timeout(Duration::ZERO, relay.states.members_installed());
        assert!(installed.await.is_ok(), "{version}: woken");
        assert!(registry.retell_members(), "{version}: told");
        assert!(!registry.retell_members(), "{version}: told once");
        assert_ne!(tag(), old, "{version}: tag");
        let quoted: Vec<_> = members.iter().map(|id| format!("\\\"{id}\\\"")).collect();
        let after = if members.is_empty() {
            "and not".to_owned()
        } else {
            format!("targetingKey in [{}]", quoted.join(","))
        };
        for lane in &mut lanes {
            assert_eq!(lane.waiting(), 1, "{version}");
            let change = lane.next().await.expect("a change");
            assert_eq!(change.flag_set, "a", "{version}");
            assert_eq!(change.identity.tag.to_string(), tag(), "{version}");
            let update = change.difference.updated.get("f").expect("the flag");
            let [was, is] = [&update.before, &update.after].map(|side| {
                let text = side.definition("f", &shown).expect("JSON");
                String::from_utf8(text).expect("text")
            });
            assert!(was.contains(&before), "{version}: before {was}");
            assert!(is.contains(&after), "{version}: after {is}");
        }
        before = after;
    }
    // the same members read again keep the held set (semaphore `Holder.Refresh`): nobody is woken or told
    relay.put("s", &[]);
    relay.store.put_version("ver", "4");
    assert_eq!(relay.poll().await, 0);
    let installed = tokio::time::timeout(Duration::ZERO, relay.states.members_installed());
    assert!(installed.await.is_err(), "not woken");
    assert!(!registry.retell_members(), "nothing to tell");
    assert_eq!(lanes.each_ref().map(ChangeLane::waiting), [0, 0]);
    assert_eq!(
        segment_stats(&relay.segments).snapshot_sets,
        1,
        "one copy held"
    );
}

/// A set in a metadata format that is not read is not written for the in-process clients: the streams are told nothing
/// of it and the definitions keep the members of the last read in a supported format, as semaphore's holder keeps them.
/// A segment that was never read in such a format has no members to write.
#[rstest]
#[tokio::test]
async fn a_set_in_an_unsupported_format_is_not_written_for_the_in_process_clients() {
    const META: &str = "semaphore:segment:{s}:meta";
    let relay = Relay::new(&Case::of(SNAPSHOT), Some(InProcess::default()));
    let registry = &relay.state.registry;
    let feed = Arc::new(ChangeFeed::new());
    registry.tell_changes(Arc::<ChangeFeed>::clone(&feed));
    relay.put("s", &["alice"]);
    relay.load().await;
    registry.follow_members(InProcess::default().limits);
    // subscribed after what tells the first load
    let mut lane = feed.subscribe(Transport::WebSocket);
    // the wake of the first load
    let _ = tokio::time::timeout(Duration::ZERO, relay.states.members_installed()).await;
    let alice = json!(r#"(targetingKey in ["alice"])"#);

    relay
        .store
        .put_meta(META, MetaRead::Unsupported(Some(2), false));
    relay.put("s", &["dora"]);
    assert_eq!(relay.poll().await, 0, "not pulled");
    let installed = tokio::time::timeout(Duration::ZERO, relay.states.members_installed());
    assert!(installed.await.is_err(), "not woken");
    assert!(!registry.retell_members(), "nothing to tell");
    assert_eq!(lane.waiting(), 0);
    assert_eq!(relay.query().await, alice);

    // the format is read again: the set is pulled and told
    relay.store.put_meta(META, MetaRead::Absent);
    assert_eq!(relay.poll().await, 0);
    assert!(registry.retell_members(), "told");
    let change = lane.next().await.expect("a change");
    let text = full_message(&change.difference, &InProcess::default()).expect("JSON");
    assert!(text.contains("dora"), "{text}");

    let never = Relay::new(&Case::of(SNAPSHOT), Some(InProcess::default()));
    never
        .store
        .put_meta(META, MetaRead::Unsupported(Some(2), false));
    never.put("s", &["alice"]);
    never.segments.follow_meta().await;
    assert_eq!(never.segments.refresh().await, 1, "not read");
    let [(_, configuration), (_, change)] = never.answers(false).await;
    assert!(!configuration.contains("alice"), "{configuration}");
    assert!(!change.contains("alice"), "{change}");
}

/// `publications.snapshots` of `/info`.
async fn published(relay: &Relay) -> u64 {
    let request = Request::get("/info").body(Body::empty()).expect("request");
    let response = match ops_router(relay.state.clone()).oneshot(request).await {
        Ok(response) => response,
        Err(never) => match never {},
    };
    let body = response.into_body().collect().await.expect("body");
    let body: Value = serde_json::from_slice(&body.to_bytes()).expect("JSON");
    body["publications"]["snapshots"].as_u64().expect("a count")
}

/// semaphore `Holder.Refresh` keeps the held set when a pull brings the same members, so a store with no version, which
/// is read in full at every refresh, publishes nothing until the members differ.
#[rstest]
#[tokio::test]
async fn an_unchanged_re_read_of_a_snapshot_with_no_version_publishes_nothing() {
    let relay = Relay::new(&Case::of(SNAPSHOT), Some(InProcess::default()));
    let registry = &relay.state.registry;
    relay.put("s", &["alice"]);
    relay.load().await;
    registry.follow_members(InProcess::default().limits);
    // the wake of the first load
    let _ = tokio::time::timeout(Duration::ZERO, relay.states.members_installed()).await;
    let start = published(&relay).await;
    for (step, members, publications) in [
        ("the same", vec!["alice"], 0),
        ("the same again", vec!["alice"], 0),
        ("another", vec!["alice", "bob"], 1),
        ("that again", vec!["alice", "bob"], 1),
    ] {
        relay.put("s", &members);
        assert_eq!(relay.poll().await, 0, "{step}");
        let installed = tokio::time::timeout(Duration::ZERO, relay.states.members_installed());
        // as the task that follows the loads
        if installed.await.is_ok() {
            registry.retell_members();
        }
        assert_eq!(
            published(&relay).await.saturating_sub(start),
            publications,
            "{step}"
        );
        assert_eq!(segment_stats(&relay.segments).snapshot_sets, 1, "{step}");
    }
}

/// A public flag set with a segment flag over the streams: a change of the members is told under the name of the flag
/// set and the public name, and no message holds a member.
#[rstest]
#[tokio::test]
async fn a_public_flag_with_a_segment_is_told_refused_and_without_members() {
    let case = Case {
        public: true,
        ..Case::of(VERSIONED)
    };
    let relay = Relay::new(&case, Some(InProcess::default()));
    let shown = InProcess::default();
    let registry = &relay.state.registry;
    let feed = Arc::new(ChangeFeed::new());
    registry.tell_changes(Arc::<ChangeFeed>::clone(&feed));
    registry.follow_members(shown.limits.clone());
    let mut lane = feed.subscribe(Transport::WebSocket);
    relay.put("s", &["alice"]);
    relay.store.put_version("ver", "1");
    relay.load().await;
    assert!(registry.retell_members());
    let mut told = Vec::new();
    while lane.waiting() > 0 {
        let change = lane.next().await.expect("a change");
        let text = full_message(&change.difference, &shown).expect("JSON");
        assert!(!text.contains("alice"), "{text}");
        assert!(text.contains("semaphore_in_process_refused"), "{text}");
        told.push(change.flag_set);
    }
    told.sort();
    assert_eq!(told, [PUBLIC_NAME, "a"]);
}
