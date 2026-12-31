//! Generated flag sets and contexts, served by both relays from the same files: every single and bulk answer is
//! compared as the rows of the fixed corpus are. A part of `differential.rs`, whose rig and comparison it uses.
//!
//! `SEMAFFORE_RANDOM_DIFF_SEED` picks the first seed, `SEMAFFORE_RANDOM_DIFF_WORLDS` how many worlds are generated
//! (each from the seed after the last), `SEMAFFORE_RANDOM_DIFF_SECONDS` how long to go on generating them instead.

use std::collections::{BTreeMap, BTreeSet};
use std::path::Path;
use std::process::{Command, Stdio};
use std::time::{Duration, Instant};

use proptest::prelude::{Just, Strategy, any, prop_oneof};
use proptest::sample::{select, subsequence};
use proptest::strategy::{BoxedStrategy, Union};
use proptest::test_runner::{Config, RngAlgorithm, TestCaseError, TestRng, TestRunner};
use rstest::rstest;
use semaffore_testhelpers::{GO_RELAY_IMAGE, free_port, pulled};
use serde_json::{Map, Value, json};

use super::{
    Case, KNOWN_DIFFERENCES, Rig, TENANT_B64, case, categories, decode, image_present, send, show,
    wait_for,
};

const DEFAULT_SEED: u64 = 348;
const DEFAULT_WORLDS: u64 = 40;
/// What a run of the default size must have been answered, so that a generator that stopped matching anything fails.
const OUTCOMES: &[&str] = &[
    "DISABLED",
    "SPLIT",
    "STATIC",
    "TARGETING_KEY_MISSING",
    "TARGETING_MATCH",
];
const SEGMENTS: &[&str] = &["alpha", "beta", "gamma"];
const KEYS: &[&str] = &["alice", "bob", "carol", "dave", "erin", "é-😀", "", "42"];
const MEMBERS: &[&str] = &["alice", "bob", "carol", "dave", "erin", "é-😀", "42"];
const WORDS: &[&str] = &[
    "free",
    "pro",
    "vip",
    "eu",
    "us",
    "Pro",
    "1.2.3",
    "2.0.0-rc.1",
    "5",
    "",
    "é",
];
const PATHS: &[&str] = &[
    "plan",
    "region",
    "size",
    "ratio",
    "active",
    "tags",
    "release",
    "user.plan",
    "targetingKey",
    "anonymous",
];
const ATTRIBUTES: &[&str] = &[
    "plan", "region", "size", "ratio", "active", "tags", "release", "user", "company",
];
const JSONLOGIC: &[&str] = &["==", "===", "!=", "!==", ">", "<", ">=", "<=", "in"];
/// Far past and far future: no generated date is near enough for the two relays to read it differently.
const DATES: &[&str] = &[
    "2001-01-01T00:00:00Z",
    "2002-06-01T00:00:00Z",
    "2098-01-01T00:00:00Z",
    "2099-01-01T00:00:00Z",
];

#[derive(Debug, Clone)]
struct World {
    flags: BTreeMap<String, Value>,
    segments: Vec<Vec<String>>,
    contexts: Vec<Map<String, Value>>,
}

fn word() -> impl Strategy<Value = Value> {
    select(WORDS).prop_map(Value::from)
}

fn number() -> impl Strategy<Value = Value> {
    prop_oneof![
        (-3_i64..50).prop_map(Value::from),
        (-12_i32..200).prop_map(|quarters| json!(f64::from(quarters) / 4.0)),
        select(&[i64::MIN, i64::MAX, 9_007_199_254_740_993][..]).prop_map(Value::from),
    ]
}

fn scalar() -> impl Strategy<Value = Value> {
    prop_oneof![
        3 => word(),
        3 => number(),
        1 => any::<bool>().prop_map(Value::from),
        1 => Just(Value::Null),
    ]
}

fn attribute() -> impl Strategy<Value = Value> {
    prop_oneof![
        6 => scalar(),
        1 => proptest::collection::vec(scalar(), 0..3).prop_map(Value::from),
        1 => (scalar(), scalar()).prop_map(|(plan, other)| json!({"plan": plan, "other": other})),
    ]
}

fn context() -> impl Strategy<Value = Map<String, Value>> {
    let attributes = proptest::collection::btree_map(select(ATTRIBUTES), attribute(), 0..6);
    let key = prop_oneof![
        8 => select(KEYS).prop_map(|key| Some(Value::from(key))),
        4 => "[a-z0-9]{1,12}".prop_map(|key| Some(Value::from(key))),
        1 => Just(None),
        1 => scalar().prop_map(Some),
    ];
    let anonymous = proptest::option::weighted(0.2, any::<bool>());
    (attributes, key, anonymous).prop_map(|(attributes, key, anonymous)| {
        let mut context: Map<String, Value> = attributes
            .into_iter()
            .map(|(name, value)| (name.to_owned(), value))
            .collect();
        if let Some(key) = key {
            context.insert("targetingKey".to_owned(), key);
        }
        if let Some(anonymous) = anonymous {
            context.insert("anonymous".to_owned(), anonymous.into());
        }
        context
    })
}

/// A term of the query language: a comparison, a presence test, a list or a segment. Each operator gets only the
/// literals that the parser takes for it: one refused rule refuses the whole file.
fn term() -> impl Strategy<Value = String> {
    let path = select(PATHS);
    let comparison = prop_oneof![
        (select(&["eq", "ne", "==", "!="][..]), scalar()),
        (
            select(&["gt", "lt", "ge", "le"][..]),
            prop_oneof![number(), word()]
        ),
        (select(&["co", "sw", "ew"][..]), word()),
    ];
    prop_oneof![
        6 => (path.clone(), comparison)
            .prop_map(|(path, (operator, literal))| format!("{path} {operator} {literal}")),
        1 => path.clone().prop_map(|path| format!("{path} pr")),
        2 => (path.clone(), proptest::collection::vec(word(), 1..4))
            .prop_map(|(path, list)| format!("{path} in {}", Value::from(list))),
        2 => select(SEGMENTS).prop_map(|name| format!("targetingKey in segment(\"{name}\")")),
    ]
}

fn query_text() -> impl Strategy<Value = String> {
    term().prop_recursive(3, 8, 2, |inner| {
        prop_oneof![
            (inner.clone(), select(&["and", "or"][..]), inner.clone())
                .prop_map(|(left, join, right)| format!("({left}) {join} ({right})")),
            inner.prop_map(|term| format!("not ({term})")),
        ]
    })
}

fn jsonlogic() -> impl Strategy<Value = String> {
    let leaf = prop_oneof![
        5 => (select(JSONLOGIC), select(PATHS), scalar()).prop_map(|(operator, path, literal)| {
            json!({operator: [{"var": path}, literal]})
        }),
        1 => select(PATHS).prop_map(|path| json!({"!!": [{"var": path}]})),
        1 => select(SEGMENTS).prop_map(|name| json!({"inSegment": [{"var": "targetingKey"}, name]})),
    ];
    leaf.prop_recursive(2, 6, 2, |inner| {
        prop_oneof![
            (select(&["and", "or"][..]), inner.clone(), inner.clone())
                .prop_map(|(join, left, right)| json!({join: [left, right]})),
            inner.prop_map(|rule| json!({"!": [rule]})),
        ]
    })
    .prop_map(|rule| rule.to_string())
}

fn percentages(names: &[String]) -> impl Strategy<Value = Value> + use<> {
    let names = names.to_vec();
    let weights = proptest::collection::vec(
        prop_oneof![
            Just(0.0),
            Just(0.5),
            Just(33.33),
            (1_u8..100).prop_map(f64::from)
        ],
        names.len(),
    );
    weights.prop_map(move |mut weights| {
        // the parser refuses shares that add up to nothing
        if weights.iter().all(|weight| *weight == 0.0) {
            weights.fill(1.0);
        }
        let shares: Map<String, Value> = names
            .iter()
            .cloned()
            .zip(weights.into_iter().map(Value::from))
            .collect();
        Value::from(shares)
    })
}

fn progressive(names: &[String]) -> impl Strategy<Value = Value> + use<> {
    // the parser refuses a rollout whose share does not rise
    let step = |share: std::ops::RangeInclusive<u8>| {
        (select(names.to_vec()), share, select(DATES)).prop_map(|(variation, percentage, date)| {
            json!({"variation": variation, "percentage": percentage, "date": date})
        })
    };
    (step(0..=49), step(50..=100))
        .prop_map(|(initial, end)| json!({"initial": initial, "end": end}))
}

/// What a rule serves: a variation, shares of them or a progressive rollout.
fn serves(names: &[String]) -> impl Strategy<Value = (&'static str, Value)> + use<> {
    prop_oneof![
        5 => select(names.to_vec()).prop_map(|name| ("variation", Value::from(name))),
        3 => percentages(names).prop_map(|shares| ("percentage", shares)),
        1 => progressive(names).prop_map(|rollout| ("progressiveRollout", rollout)),
    ]
}

fn object(members: impl IntoIterator<Item = (&'static str, Option<Value>)>) -> Value {
    Value::Object(
        members
            .into_iter()
            .filter_map(|(name, value)| Some((name.to_owned(), value?)))
            .collect(),
    )
}

fn default_rule(names: &[String]) -> impl Strategy<Value = Value> + use<> {
    serves(names)
        .prop_map(|(how, what)| object([("name", Some("default".into())), (how, Some(what))]))
}

fn targeting(names: &[String]) -> impl Strategy<Value = Vec<Value>> + use<> {
    let query = prop_oneof![4 => query_text().boxed(), 1 => jsonlogic().boxed()];
    let rule = (
        any::<bool>(),
        query,
        serves(names),
        proptest::option::weighted(0.1, any::<bool>()),
    )
        .prop_map(|(named, query, (how, what), disable)| {
            let rule = object([
                ("query", Some(query.into())),
                (how, Some(what)),
                ("disable", disable.map(Value::from)),
            ]);
            (named, rule)
        });
    // the parser refuses two rules of one name: each name holds its place
    proptest::collection::vec(rule, 0..4).prop_map(|rules| {
        rules
            .into_iter()
            .enumerate()
            .map(|(index, (named, mut rule))| {
                if named {
                    rule["name"] = format!("rule-{index}").into();
                }
                rule
            })
            .collect()
    })
}

fn scheduled(names: &[String]) -> impl Strategy<Value = Vec<Value>> + use<> {
    let step = (
        select(DATES),
        proptest::option::of(default_rule(names)),
        proptest::option::weighted(0.3, targeting(names)),
        proptest::option::weighted(0.2, any::<bool>()),
    )
        .prop_map(|(date, rule, targeting, disable)| {
            object([
                ("date", Some(date.into())),
                ("defaultRule", rule),
                ("targeting", targeting.map(Value::from)),
                ("disable", disable.map(Value::from)),
            ])
        });
    proptest::collection::vec(step, 1..3)
}

/// The values of the variations of one flag: all of one type.
fn values(count: usize) -> Union<BoxedStrategy<Vec<Value>>> {
    let of = |value: BoxedStrategy<Value>| proptest::collection::vec(value, count).boxed();
    Union::new([
        of(any::<bool>().prop_map(Value::from).boxed()),
        of(word().boxed()),
        of((-3_i64..50).prop_map(Value::from).boxed()),
        of((-12_i32..200)
            .prop_map(|quarters| json!(f64::from(quarters) / 4.0 + 0.125))
            .boxed()),
        of(proptest::collection::vec(scalar(), 0..3)
            .prop_map(Value::from)
            .boxed()),
        of((scalar(), number())
            .prop_map(|(a, b)| json!({"a": a, "nested": {"b": [b]}}))
            .boxed()),
    ])
}

fn flag() -> impl Strategy<Value = Value> {
    (2_usize..5)
        .prop_flat_map(|count| {
            let names: Vec<String> = ["a", "b", "c", "d"]
                .iter()
                .take(count)
                .map(ToString::to_string)
                .collect();
            let experimentation = (select(DATES), select(DATES))
                .prop_map(|(start, end)| json!({"start": start, "end": end}));
            (
                (Just(names.clone()), values(count)),
                targeting(&names),
                default_rule(&names),
                proptest::option::weighted(0.15, scheduled(&names)),
                proptest::option::weighted(0.1, experimentation),
                (
                    proptest::option::weighted(0.1, select(&["company", "plan", "size"][..])),
                    proptest::option::weighted(0.15, any::<bool>()),
                    proptest::option::weighted(0.15, any::<bool>()),
                    proptest::option::weighted(0.15, select(&["1", "2.0.1"][..])),
                    proptest::option::weighted(0.2, scalar()),
                ),
            )
        })
        .prop_map(
            |((names, values), targeting, default_rule, scheduled, experimentation, rest)| {
                let (bucketing_key, disable, track_events, version, metadata) = rest;
                let variations: Map<String, Value> = names.into_iter().zip(values).collect();
                object([
                    ("variations", Some(variations.into())),
                    ("targeting", Some(targeting.into())),
                    ("defaultRule", Some(default_rule)),
                    ("scheduledRollout", scheduled.map(Value::from)),
                    ("experimentation", experimentation),
                    ("bucketingKey", bucketing_key.map(Value::from)),
                    ("disable", disable.map(Value::from)),
                    ("trackEvents", track_events.map(Value::from)),
                    ("version", version.map(Value::from)),
                    ("metadata", metadata.map(|value| json!({"owner": value}))),
                ])
            },
        )
}

fn world() -> impl Strategy<Value = World> {
    let flags = proptest::collection::vec(flag(), 1..=24).prop_map(|flags| {
        flags
            .into_iter()
            .enumerate()
            .map(|(index, flag)| (format!("flag-{index:02}"), flag))
            .collect()
    });
    // without the empty key: both relays refuse a segments file with an empty member
    let members = || {
        subsequence(MEMBERS, 0..=4).prop_map(|keys| keys.iter().map(ToString::to_string).collect())
    };
    let segments = proptest::collection::vec(members(), SEGMENTS.len());
    (
        flags,
        segments,
        proptest::collection::vec(context(), 1..=16),
    )
        .prop_map(|(flags, segments, contexts)| World {
            flags,
            segments,
            contexts,
        })
}

/// The files of a world, as both relays read them: JSON, which is YAML.
fn files(world: &World) -> [(&'static str, String); 3] {
    let segments: Vec<Value> = SEGMENTS
        .iter()
        .zip(&world.segments)
        .map(|(name, members)| json!({"name": name, "members": members}))
        .collect();
    [
        (
            "sets/random.yaml",
            json!({"name": "random", "apiKeys": [decode(TENANT_B64)], "flags": [{"key": "flags.yaml"}], "segments": [{"key": "segments.yaml"}]})
                .to_string(),
        ),
        ("flags.yaml", json!(world.flags).to_string()),
        (
            "segments.yaml",
            json!({"apiVersion": "semaphore/v1", "kind": "Segments", "segments": segments}).to_string(),
        ),
    ]
}

fn readable(path: &Path, mode: u32) {
    std::fs::set_permissions(path, std::os::unix::fs::PermissionsExt::from_mode(mode)).unwrap();
}

/// Both relays over the files of `world`, on the Go relay's port and ours: the rig that removes them, the folder and the
/// base of each. Dropping the rig waits for both processes to be gone, so the next world takes the same ports.
async fn start(
    world: &World,
    ports: [u16; 2],
    http: &reqwest::Client,
) -> (Rig, tempfile::TempDir, [String; 2]) {
    // a relay of the last world that still listened would answer for this one
    for port in ports {
        let free = std::net::TcpListener::bind(("127.0.0.1", port));
        assert!(free.is_ok(), "something still listens on port {port}");
    }
    let mut rig = Rig::default();
    let dir = tempfile::tempdir().unwrap();
    // the Go image runs as a non-root user
    readable(dir.path(), 0o755);
    std::fs::create_dir(dir.path().join("sets")).unwrap();
    readable(&dir.path().join("sets"), 0o755);
    for (name, body) in files(world) {
        std::fs::write(dir.path().join(name), body).unwrap();
        readable(&dir.path().join(name), 0o644);
    }
    let folder = dir.path().display().to_string();
    for (name, root, port) in [
        ("go.yaml", "/cfg", ports[0]),
        ("rs.yaml", &folder, ports[1]),
    ] {
        let bootstrap = format!(
            "version: 2\nconnections:\n  files: {{type: file, path: \"{root}\"}}\nflagSets:\n  sources: [{{connection: files, prefix: sets/}}]\nserver:\n  versionHeader: false\n  listeners:\n    - {{name: api, address: \"127.0.0.1:{port}\"}}\n"
        );
        std::fs::write(dir.path().join(name), bootstrap).unwrap();
        readable(&dir.path().join(name), 0o644);
    }
    let mount = format!("{folder}:/cfg:ro");
    let owned = semaffore_testhelpers::containers::owned();
    let listen = format!("127.0.0.1:{}", ports[0]);
    let out = Command::new("docker")
        .args([
            "run",
            "--label",
            &owned,
            "-d",
            "--network",
            "host",
            "-v",
            &mount,
        ])
        .args([
            pulled(GO_RELAY_IMAGE).as_str(),
            "--config",
            "/cfg/go.yaml",
            "--listen",
            &listen,
        ])
        .output()
        .unwrap();
    let go = String::from_utf8_lossy(&out.stdout).trim().to_owned();
    assert!(!go.is_empty(), "the Go relay container did not start");
    rig.containers.push(go);
    let log = std::fs::File::create(dir.path().join("semaffore.log")).unwrap();
    rig.child = Some(
        Command::new(env!("CARGO_BIN_EXE_semaffore"))
            .env("SEMAPHORE_CONFIG", dir.path().join("rs.yaml"))
            .stdout(Stdio::from(log.try_clone().unwrap()))
            .stderr(Stdio::from(log))
            .spawn()
            .unwrap(),
    );
    let bases = ports.map(|port| format!("http://127.0.0.1:{port}"));
    for base in &bases {
        let diag = || std::fs::read_to_string(dir.path().join("semaffore.log")).unwrap_or_default();
        wait_for("a relay /readyz", diag, async || {
            http.get(format!("{base}/readyz"))
                .send()
                .await
                .is_ok_and(|r| r.status().is_success())
        })
        .await;
    }
    (rig, dir, bases)
}

/// The requests of a world, with the flag each single one asks for.
fn requests(world: &World) -> Vec<(Case, Option<&str>, &Map<String, Value>)> {
    let key = decode(TENANT_B64);
    let mut requests = vec![];
    for (number, context) in world.contexts.iter().enumerate() {
        let body = json!({"context": context}).to_string();
        let bulk = case(
            &format!("random/bulk/{number}"),
            "POST",
            "/ofrep/v1/evaluate/flags",
        );
        requests.push((bulk.key(&key).json(&body), None, context));
        for flag in world.flags.keys() {
            let path = format!("/ofrep/v1/evaluate/flags/{flag}");
            let single = case(&format!("random/single/{flag}/{number}"), "POST", &path);
            requests.push((single.key(&key).json(&body), Some(flag.as_str()), context));
        }
    }
    requests
}

/// What the runs so far compared and were told.
#[derive(Default)]
struct Tally {
    requests: usize,
    /// The reason, or the error code, of each single answer.
    outcomes: BTreeSet<String>,
}

/// The first answer of a world that differs, after those of the known differences.
async fn compare(world: &World, ports: [u16; 2], tally: &mut Tally) -> Result<(), String> {
    // a client for this world alone: no pooled connection leads to the relays of the last one
    let http = &reqwest::Client::builder()
        .timeout(semaffore_testhelpers::test_timeout())
        .build()
        .unwrap();
    let (_rig, _dir, [go_base, rs_base]) = start(world, ports, http).await;
    let requests = requests(world);
    for (request, flag, context) in &requests {
        let go = send(http, &go_base, request, None).await;
        let rs = send(http, &rs_base, request, None).await;
        // a flag set that neither relay serves would compare equal and check nothing
        if flag.is_none() && go.status == 401 && rs.status == 401 {
            return Err(format!(
                "neither relay serves the generated set: {}",
                show(&go)
            ));
        }
        if flag.is_some()
            && let Ok(answer) = serde_json::from_slice::<Value>(&go.body)
        {
            let outcome = answer["errorCode"]
                .as_str()
                .or_else(|| answer["reason"].as_str());
            tally.outcomes.extend(outcome.map(str::to_owned));
        }
        tally.requests = tally.requests.saturating_add(1);
        let differ = categories(&go, &rs, &request.path);
        let known = KNOWN_DIFFERENCES.iter().any(|(prefixes, expected, _)| {
            prefixes.iter().any(|p| request.name.starts_with(p)) && differ == *expected
        });
        if !differ.is_empty() && !known {
            let definition = flag.map_or_else(
                || json!(world.flags).to_string(),
                |flag| json!({flag: world.flags.get(flag)}).to_string(),
            );
            return Err(format!(
                "{} differs in {differ:?}\nflags: {definition}\nsegments {SEGMENTS:?}: {:?}\ncontext: {}\ngo:        {}\nsemaffore: {}",
                request.name,
                world.segments,
                json!(context),
                show(&go),
                show(&rs)
            ));
        }
    }
    Ok(())
}

fn from_environment(name: &str) -> Option<u64> {
    let text = std::env::var(name).ok()?;
    Some(
        text.parse()
            .unwrap_or_else(|_| panic!("{name} is not a number")),
    )
}

/// Prints the first world of a seed that fails, before shrinking starts: on a difference, and when dropped by a panic.
struct FirstFailure<'a> {
    seed: u64,
    world: &'a World,
    reported: &'a std::cell::Cell<bool>,
}

impl FirstFailure<'_> {
    fn print(&self, why: &str) {
        if !self.reported.replace(true) {
            println!(
                "random differential: seed {} failed, before shrinking: {why}\nfiles: {:?}\ncontexts: {}",
                self.seed,
                files(self.world),
                json!(self.world.contexts)
            );
        }
    }
}

impl Drop for FirstFailure<'_> {
    fn drop(&mut self) {
        if std::thread::panicking() {
            self.print("a panic");
        }
    }
}

/// Generate the world of `seed`, compare it, and on a difference shrink it to the smallest one that still differs.
fn run_seed(seed: u64, runtime: &tokio::runtime::Runtime, ports: [u16; 2], tally: &mut Tally) {
    let mut bytes = [0_u8; 32];
    for (to, from) in bytes.iter_mut().zip(seed.to_le_bytes()) {
        *to = from;
    }
    let config = Config {
        cases: 1,
        max_shrink_iters: 300,
        // a step that waits for a relay that never becomes ready takes 90 s
        max_shrink_time: 300_000,
        failure_persistence: None,
        ..Config::default()
    };
    let mut runner =
        TestRunner::new_with_rng(config, TestRng::from_seed(RngAlgorithm::ChaCha, &bytes));
    let tally = std::cell::RefCell::new(tally);
    // printed before anything can hang: the seed alone repeats the world
    println!("random differential: seed {seed}");
    let reported = std::cell::Cell::new(false);
    let result = runner.run(&world(), |world| {
        let report = FirstFailure {
            seed,
            world: &world,
            reported: &reported,
        };
        let compared = runtime.block_on(compare(&world, ports, &mut tally.borrow_mut()));
        if let Err(difference) = &compared {
            report.print(difference);
        }
        compared.map_err(TestCaseError::fail)
    });
    if let Err(error) = result {
        panic!(
            "seed {seed} (SEMAFFORE_RANDOM_DIFF_SEED={seed} SEMAFFORE_RANDOM_DIFF_WORLDS=1): the smallest failing case\n{error}"
        );
    }
}

#[rstest]
fn random_flag_sets_answer_alike() {
    if !image_present(GO_RELAY_IMAGE) {
        assert!(
            std::env::var_os("CI").is_none(),
            "the Go relay image is not pulled in CI: {}",
            pulled(GO_RELAY_IMAGE)
        );
        eprintln!(
            "\n*** RANDOM DIFFERENTIAL TEST SKIPPED: docker pull {} ***\n",
            pulled(GO_RELAY_IMAGE)
        );
        return;
    }
    let first = from_environment("SEMAFFORE_RANDOM_DIFF_SEED").unwrap_or(DEFAULT_SEED);
    let worlds = from_environment("SEMAFFORE_RANDOM_DIFF_WORLDS").unwrap_or(DEFAULT_WORLDS);
    let budget = from_environment("SEMAFFORE_RANDOM_DIFF_SECONDS").map(Duration::from_secs);
    let runtime = tokio::runtime::Builder::new_current_thread()
        .enable_all()
        .build()
        .unwrap();
    // the Go relay's port and ours, for every world of the run
    let ports = [free_port(), free_port()];
    let started = Instant::now();
    let (mut done, mut tally) = (0_u64, Tally::default());
    while budget.map_or(done < worlds, |budget| started.elapsed() < budget) {
        run_seed(first.saturating_add(done), &runtime, ports, &mut tally);
        done = done.saturating_add(1);
    }
    let Tally { requests, outcomes } = tally;
    println!(
        "random differential: {done} worlds from seed {first}, {requests} requests compared, answered {outcomes:?}"
    );
    if done >= DEFAULT_WORLDS {
        let missing: Vec<&&str> = OUTCOMES
            .iter()
            .filter(|o| !outcomes.contains(**o))
            .collect();
        assert_eq!(
            missing,
            Vec::<&&str>::new(),
            "answers that were never generated"
        );
    }
}
