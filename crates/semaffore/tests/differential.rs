//! Differential test: the Go relay (semaphore, pinned image) and semaffore (this build) run over the SAME stores (one
//! S3 emulator bucket, one Valkey) with the SAME bootstrap file, get the SAME requests, and their answers are compared:
//! status, headers, body as JSON, body byte for byte. A difference fails the row unless `KNOWN_DIFFERENCES` lists it
//! with a note; a listed row that starts to match fails too, so the table cannot rot.
//! Feature `emulator`. The Go image is pulled by the workflow; locally the test skips, loudly, when it is absent.
#![cfg(feature = "emulator")]
#![cfg(test)]

#[path = "common/random_differential.rs"]
mod random_differential;
#[path = "common/sdkwriter.rs"]
pub mod sdkwriter;

use std::collections::BTreeMap;
use std::fmt::Write as _;
use std::process::{Child, Command, Stdio};
use std::time::Duration;

use base64::Engine as _;
use sdkwriter::SdkWriter;
use semaffore_testhelpers::{
    Fault, GO_RELAY_IMAGE, GOPHERSTACK_IMAGE, StoreProxy, free_port, wait_until,
};
use serde_json::Value;
use tokio::io::{AsyncBufReadExt, AsyncReadExt, AsyncWriteExt};

const VALKEY_IMAGE: &str = "docker.io/valkey/valkey@sha256:92ba8a0e8a8830667bf251bf1784f154bbe9ac3087d80d2c65463ac079f4397e";

/// Base64 of the API keys and of the emulator word, so that no key-shaped literal is in the file.
const TENANT_B64: &str = "dGVuYW50LWtleS1kaWZm";
const WRONG_B64: &str = "d3Jvbmcta2V5LWRpZmY=";
const SECOND_B64: &str = "c2Vjb25kLWtleS1kaWZm";
const THIRD_B64: &str = "dGhpcmQta2V5LWRpZmY=";
const WORD_B64: &str = "dGVzdA==";
const ADMIN_B64: &str = "YWRtaW4ta2V5LWRpZmY=";

/// Headers that are not compared, one reason each. Everything else a client sees is compared.
const IGNORED_HEADERS: &[(&str, &str)] = &[
    ("date", "wall clock"),
    (
        "content-length",
        "the body is compared byte for byte; the framing may differ (chunked)",
    ),
    ("transfer-encoding", "framing"),
    ("connection", "hop by hop"),
    ("keep-alive", "hop by hop"),
    ("server", "names the server software"),
    ("x-request-id", "random per request"),
    ("traceparent", "trace id, random per request"),
];

/// Known differences: (case name prefixes, the categories that differ, note). The first entry that has a prefix of the
/// case name applies. Categories: `status`, `headers`, `body` (JSON deep equality, or bytes when not JSON), `bytes`
/// (JSON equal but the bytes differ: key order, number text). Every listed case must differ in exactly these categories.
/// `random_differential.rs` reads the same table.
const KNOWN_DIFFERENCES: &[(&[&str], &[&str], &str)] = &[
    (
        &["scope/goff-allflags"],
        &["status", "body"],
        "intended: GO Feature Flag native routes (/v1/allflags and the like) are out of scope, semaffore answers 404",
    ),
    (
        &["protocol/control-byte"],
        &["headers", "body"],
        "a control byte in a header: Go answers 400 with `Content-Type: text/plain; charset=utf-8` and the body `400 Bad Request`; hyper answers 400 with no type and no body before any handler runs and has no hook to change it",
    ),
    (
        &["limit/context-depth"],
        &["status", "body"],
        "a context nested deeper than about 125 levels: Go's JSON reader takes 10000 and answers 200; semaffore keeps the limit of its JSON library, which protects the stack, and answers 400 INVALID_CONTEXT",
    ),
    // the cases under `default/` run with the settings left out: `both_relays_differ_in_their_defaults_as_accepted`
    (
        &["default/collector", "default/flag-change"],
        &["status"],
        "accepted by the maintainer (BlackbirdWorks/semaphore#862): the data collector and the flag change route answer 404 unless `server.inProcessEvaluation` is true; v1.16.0 serves both always, semaphore `main` does as this relay (881)",
    ),
    (
        &["default/stream"],
        &["status"],
        "accepted by the maintainer (BlackbirdWorks/semaphore#862, #864): both change streams are off unless their object says `enabled: true`; v1.16.0 serves them unless turned off, semaphore `main` does as this relay (879, 881)",
    ),
    (
        &["default/removed-settings"],
        &["start"],
        "accepted by the maintainer (BlackbirdWorks/semaphore#864): the boolean stream switches and `server.ofrepEventStream` are refused at start with what to write; v1.16.0 takes them, semaphore `main` refuses them too (879)",
    ),
];

fn decode(b64: &str) -> String {
    String::from_utf8(
        base64::engine::general_purpose::STANDARD
            .decode(b64)
            .unwrap(),
    )
    .unwrap()
}

fn docker(args: &[&str]) -> String {
    let out = Command::new("docker").args(args).output().unwrap();
    String::from_utf8_lossy(&out.stdout).trim().to_owned()
}

fn image_present(image: &str) -> bool {
    Command::new("docker")
        .args(["image", "inspect", image])
        .output()
        .is_ok_and(|o| o.status.success())
}

/// Everything the row started; removed on drop (containers by id, the child by handle).
#[derive(Default)]
struct Rig {
    containers: Vec<String>,
    child: Option<Child>,
}

impl Drop for Rig {
    fn drop(&mut self) {
        if let Some(child) = &mut self.child {
            let _ = child.kill();
            let _ = child.wait();
        }
        for id in &self.containers {
            docker(&["rm", "-f", id]);
        }
    }
}

async fn wait_for(what: &str, diag: impl Fn() -> String, ready: impl AsyncFnMut() -> bool) {
    let became = wait_until(Duration::from_millis(200), ready).await;
    assert!(became, "{what} not ready within TEST_TIMEOUT\n{}", diag());
}

const FLAGS: &str = r#"bool-flag:
  variations: {enabled: true, disabled: false}
  targeting:
    - {name: vip, query: 'tier eq "vip"', variation: enabled}
  defaultRule: {name: default, variation: disabled}
  metadata: {team: core, description: a boolean, nested: {depth: 1, list: [1, two]}, ratio: 0.5}
string-flag:
  variations: {a: alpha, b: beta}
  targeting:
    - {name: eu, query: 'region eq "eu"', variation: b}
  defaultRule: {name: default, variation: a}
number-flag:
  variations: {low: 1, high: 42}
  targeting:
    - {name: big, query: 'size gt 10', variation: high}
  defaultRule: {name: default, variation: low}
float-flag:
  variations: {low: 1.5, high: 2.25}
  targeting:
    - {name: big, query: 'size gt 10', variation: high}
  defaultRule: {name: default, variation: low}
json-flag:
  variations:
    on: {name: on, items: [1, 2], nested: {deep: true}}
    off: {name: off}
  targeting:
    - {name: vip, query: 'tier eq "vip"', variation: off}
  defaultRule: {name: default, variation: on}
disabled-flag:
  disable: true
  variations: {a: 1, b: 2}
  defaultRule: {name: default, variation: a}
bucket-flag:
  variations: {a: a, b: b}
  defaultRule:
    name: default
    percentage: {a: 50, b: 50}
nested-flag:
  variations: {pro: pro, other: other}
  targeting:
    - {name: pro, query: 'user.plan eq "pro" and user.address.country eq "NL"', variation: pro}
  defaultRule: {name: default, variation: other}
float-list-flag:
  variations: {on: [3, 1.0, 2.5, 1e21, 1e-7, -0.0], off: []}
  defaultRule: {name: default, variation: on}
float-object-flag:
  variations: {on: {whole: 1.0, half: 1.5, big: 1e21, nested: {list: [2.0, "z"]}}, off: {}}
  defaultRule: {name: default, variation: on}
escape-flag:
  variations: {on: "al\"pha<>&\u2028x\u2029y", off: ""}
  defaultRule: {name: default, variation: on}
multiline-flag:
  variations: {hit: hit, miss: miss}
  targeting:
    - {name: quoted, query: "n eq \"a\nb\"", variation: hit}
  defaultRule: {name: default, variation: miss}
multiline-block-flag:
  variations: {hit: hit, miss: miss}
  targeting:
    - name: quoted
      query: |
        n co "a
        b"
      variation: hit
  defaultRule: {name: default, variation: miss}
multiline-join-flag:
  variations: {hit: hit, miss: miss}
  targeting:
    - {name: joined, query: "x eq 1 and\ny eq 1", variation: hit}
  defaultRule: {name: default, variation: miss}
snap-flag:
  variations: {in: true, out: false}
  targeting:
    - {name: beta, query: 'targetingKey in segment("beta")', variation: in}
  defaultRule: {name: default, variation: out}
look-flag:
  variations: {in: true, out: false}
  targeting:
    - {name: staff, query: 'targetingKey in segment("staff")', variation: in}
  defaultRule: {name: default, variation: out}
lines-flag:
  variations: {in: true, out: false}
  targeting:
    - name: beta
      query: |-
        region eq "eu" or
        targetingKey in segment("beta")
      variation: in
  defaultRule: {name: default, variation: out}
"#;

const SEGMENTS: &str = "apiVersion: semaphore/v1\nkind: Segments\nsegments:\n  - {name: beta, connection: audiences, key: \"semaphore:segment:{beta}\", version: {value: \"1\"}}\n  - {name: staff, connection: audiences, mode: lookup, layout: set, key: \"semaphore:segment:{staff}\"}\n";

/// The segments of the flag set that holds only a flag of a lookup segment: every key that the hash of the definition
/// takes, with durations that are printed in another form than they are written.
const LOOKUP_SEGMENTS: &str = "apiVersion: semaphore/v1\nkind: Segments\nsegments:\n  - {name: vip, connection: audiences, mode: lookup, version: {value: \"7\"}, lru: {maxEntries: 100, shards: 4, ttl: 90s, negativeTtl: 1500ms, enabled: true, hold: false}}\n";
const LOOKUP_FLAGS: &str = "vip-flag:\n  variations: {in: true, out: false}\n  targeting:\n    - {name: vip, query: 'targetingKey in segment(\"vip\")', variation: in}\n  defaultRule: {name: default, variation: out}\n";

/// A flag set of a lookup segment with what a rule, the cacheable keys and a failed bulk item turn on: a segment term
/// that is not reached, one behind a text in place of an object, and a bucketing key that the context does not hold.
const HUNT_SEGMENTS: &str = "apiVersion: semaphore/v1\nkind: Segments\nsegments:\n  - {name: staff, connection: audiences, mode: lookup, layout: set, key: \"semaphore:segment:{staff}\"}\n";
const HUNT_FLAGS: &str = r#"not-reached:
  variations: {old: false, new: true}
  targeting:
    - {query: 'plan eq "pro" and targetingKey in segment("staff")', variation: new}
  defaultRule: {variation: old}
  metadata: {owner: growth, semaphore_cacheable: true, gofeatureflag_cacheable: true}
behind-text:
  variations: {"no": false, "yes": true}
  targeting:
    - {query: 'company.id in segment("staff") or plan eq "free"', variation: "yes"}
  defaultRule: {variation: "no"}
outside:
  variations: {"no": false, "yes": true}
  targeting:
    - {query: '{"!":[{"inSegment":[{"var":"company.id"},"staff"]}]}', variation: "yes"}
  defaultRule: {variation: "no"}
bucketed:
  variations: {a: 1, b: 2}
  bucketingKey: companyId
  defaultRule: {percentage: {a: 50, b: 50}}
  metadata: {owner: growth, ticket: 42}
"#;

fn hunt_key() -> String {
    format!("{}-hunt", decode(TENANT_B64))
}

/// The rows over [`HUNT_FLAGS`].
fn hunt_cases(one: &str, bulk: &str) -> Vec<Case> {
    const CTX: &str = r#"{"context":{"targetingKey":"u1","plan":"free","company":"acme"}}"#;
    let single = |name: &str, flag: &str| {
        case(name, "POST", &format!("{one}{flag}"))
            .key(&hunt_key())
            .json(CTX)
    };
    vec![
        single("hunt/dynamic-segment-not-reached", "not-reached"),
        single("hunt/segment-behind-a-text", "behind-text"),
        single("hunt/segment-behind-a-text-jsonlogic", "outside"),
        case("hunt/bulk-failed-flag-with-metadata", "POST", bulk)
            .key(&hunt_key())
            .json(CTX),
    ]
}

/// Flag files with one invalid flag each: semaphore refuses the whole file, so the flag set that names only it is
/// absent and its key answers 401 (`flagcheck.Error`). The last row is not a finding (`onError` is no key of a flag)
/// and is served.
const SINGLE_FILE_SETS: &[(&str, &str)] = &[
    (
        "default-variation-unknown",
        "bad:\n  variations: {a: 1, b: 2}\n  defaultRule: {variation: zzz}\n",
    ),
    (
        "variations-of-mixed-types",
        "bad:\n  variations: {a: 1, b: x}\n  defaultRule: {variation: a}\n",
    ),
    (
        "query-does-not-parse",
        "bad:\n  variations: {a: 1, b: 2}\n  targeting:\n    - {query: 'size gt 10 and', variation: b}\n  defaultRule: {variation: a}\n",
    ),
    (
        "null-variation",
        "bad:\n  variations: {a: 1, b: ~}\n  defaultRule: {variation: a}\n",
    ),
    (
        "flag-level-on-error-is-no-finding",
        "bad:\n  onError: bogus\n  variations: {a: 1, b: 2}\n  defaultRule: {variation: a}\n",
    ),
];

/// Written once the corpus above has run: a public flag set changes what every request without a key is answered, and
/// those rows are compared without one first. Who may read a flag set is semaphore `validateSetKeys`: it says
/// `public: true` or has keys, never both.
fn public_objects() -> Vec<(String, String)> {
    let flag = |name: &str| {
        format!(
            "{name}-flag:\n  variations: {{on: true}}\n  defaultRule: {{name: default, variation: on}}\n"
        )
    };
    let set = |name: &str, more: String| {
        (
            format!("sets/who-{name}.yaml"),
            format!("name: {name}\n{more}flags:\n  - key: who/{name}.yaml\n"),
        )
    };
    let flags = ["open", "unsaid", "both", "unknown", "same"]
        .map(|name| (format!("who/{name}.yaml"), flag(name)));
    // a second file of the name `open`: it comes after `who-open.yaml` by its object key, so it loses
    let (_, body) = set("same", format!("apiKeys: [{}]\n", who_key("same")));
    let same = (
        "sets/who-zsame.yaml".to_owned(),
        body.replace("name: same", "name: open"),
    );
    // the public flag set is written last: once it is served, every file above has been listed
    let sets = [
        set("unsaid", String::new()),
        set(
            "both",
            format!("public: true\napiKeys: [{}]\n", who_key("both")),
        ),
        set(
            "unknown",
            format!("apiKeys: [{}]\nnope: 1\n", who_key("unknown")),
        ),
        same,
        set("open", "public: true\n".to_owned()),
    ];
    flags.into_iter().chain(sets).collect()
}

/// Two flag set files of one name: the second by object key loses it.
fn clashing_objects() -> Vec<(String, String)> {
    let set = |file: &str, key: &str| {
        (
            format!("sets/lost-{file}.yaml"),
            format!(
                "name: lost\napiKeys: [{}]\nflags:\n  - key: who/lost.yaml\n",
                who_key(key)
            ),
        )
    };
    let flags =
        "lost-flag:\n  variations: {on: true}\n  defaultRule: {name: default, variation: on}\n";
    vec![
        ("who/lost.yaml".to_owned(), flags.to_owned()),
        set("a", "lost-a"),
        set("b", "lost-b"),
    ]
}

/// What a relay's log tells of the flag set file that lost a claim: the file, the reason, the flag set, whether it
/// keeps what it served and what is served of it.
fn lost_claim(log: &str) -> Option<[Value; 5]> {
    log.lines()
        .filter(|line| line.contains("a flag set file lost a name"))
        .find_map(|line| serde_json::from_str::<Value>(line).ok())
        .map(|line| {
            // semaphore writes its fields beside the message, this relay under `fields`
            let fields = line.get("fields").unwrap_or(&line);
            ["file", "reason", "flagSet", "keptPrevious", "serving"]
                .map(|name| fields.get(name).cloned().unwrap_or_default())
        })
}

/// Known differences of the log lines: the key in semaphore's line, the key in this relay's, and why. Levels differ in
/// case only (`warn`, `WARN`), so they are compared in lower case.
const LOG_KEYS: &[(&str, &str, &str)] = &[
    ("level", "level", "upper case here"),
    (
        "ts",
        "timestamp",
        "seconds since the epoch there, RFC 3339 here",
    ),
    ("msg", "message", "the name of the stock formatter"),
    (
        "caller",
        "target",
        "file and line there, the module path here",
    ),
    ("latency", "latency", "the same"),
    ("status", "status", "the same"),
    ("size", "size", "the same"),
];

/// The kinds of access log line of a relay's log at `warn` and above: level, message and status. `key` gives the name
/// that the relay writes for a key of [`LOG_KEYS`]; each line must have all of them.
fn access_kinds(
    log: &str,
    key: fn(&(&'static str, &'static str, &'static str)) -> &'static str,
) -> std::collections::BTreeSet<(String, String, u64)> {
    let named = |want: &str| LOG_KEYS.iter().find(|row| row.0 == want).map_or("", key);
    let (level, message, status) = (named("level"), named("msg"), named("status"));
    log.lines()
        .filter_map(|line| serde_json::from_str::<Value>(line).ok())
        .filter(|line| {
            matches!(
                line[message].as_str(),
                Some("Client error" | "Server error")
            )
        })
        .map(|line| {
            let missing: Vec<&str> = LOG_KEYS
                .iter()
                .map(key)
                .filter(|name| line.get(name).is_none())
                .collect();
            assert_eq!(missing, Vec::<&str>::new(), "{line}");
            (
                line[level].as_str().unwrap_or_default().to_lowercase(),
                line[message].as_str().unwrap_or_default().to_owned(),
                line[status].as_u64().unwrap_or_default(),
            )
        })
        .collect()
}

fn who_key(name: &str) -> String {
    format!("{}-{name}", decode(TENANT_B64))
}

fn public_corpus() -> Vec<Case> {
    const CTX: &str = r#"{"context":{"targetingKey":"u1"}}"#;
    let ev = |name: &str, flag: &str| {
        case(
            name,
            "POST",
            &format!("/ofrep/v1/evaluate/flags/{flag}-flag"),
        )
        .json(CTX)
    };
    let bulk = |name: &str| case(name, "POST", "/ofrep/v1/evaluate/flags").json(CTX);
    vec![
        ev("public/said-public-without-a-key", "open"),
        ev("public/no-keys-and-not-said-public", "unsaid"),
        ev("public/keys-and-said-public", "both"),
        ev("public/keys-and-said-public-with-the-key", "both").key(&who_key("both")),
        ev("public/unknown-field-with-the-key", "unknown").key(&who_key("unknown")),
        bulk("public/bulk-without-a-key"),
        bulk("public/bulk-with-the-key-of-a-refused-file").key(&who_key("both")),
        bulk("public/bulk-with-the-key-of-a-file-that-lost-its-name").key(&who_key("same")),
        case("public/readyz-with-unusable-files", "GET", "/readyz"),
    ]
}

fn single_file_key(index: usize) -> String {
    format!("{}-single-{index}", decode(TENANT_B64))
}

fn lookup_set_key() -> String {
    format!("{}-lookup", decode(TENANT_B64))
}

// The version headers name the build, which differs by design: both relays are told not to send them, so one that sends
// them anyway is a difference.
fn bootstrap(s3_port: u16, valkey_port: u16, api_port: u16) -> String {
    format!(
        "version: 2\nstartTimeout: 60s\nconnections:\n  s3: {{type: s3, region: us-east-1, endpoint: \"http://127.0.0.1:{s3_port}\", pathStyle: true, bucket: diff, credentials: {{type: static, accessKeyId: {{fromEnvB64: DIFF_AK}}, secretAccessKey: {{fromEnvB64: DIFF_SK}}}}}}\n  audiences: {{type: valkey, addresses: [\"127.0.0.1:{valkey_port}\"]}}\nflagSets:\n  jitter: 0\n  sources: [{{connection: s3, prefix: sets/}}]\nserver:\n  versionHeader: false\n  inProcessEvaluation: true\n  collector: {{maxBodySize: 4KiB, maxEvents: 3}}\n  listeners:\n    - {{name: api, address: \"127.0.0.1:{api_port}\"}}\nauth: {{adminKeys: [{admin}]}}\n",
        admin = decode(ADMIN_B64)
    )
}

#[derive(Clone, Copy, PartialEq)]
enum Inm {
    No,
    /// The tag the same relay gave for the same request.
    Fresh,
    Star,
    Wrong,
    /// The fresh tag between two texts.
    Around(&'static str, &'static str),
    /// A value that names no tag, sent as written.
    Text(&'static str),
    /// The fresh tag without its quotes.
    Unquoted,
    /// The tag the same relay gave for this body in place of the body of the case.
    OfBody(&'static str),
}

struct Case {
    name: String,
    method: &'static str,
    path: String,
    headers: Vec<(String, String)>,
    body: Option<Vec<u8>>,
    inm: Inm,
    /// A header line written to the socket as it is: the client refuses to build a header with a control byte.
    raw_header: Option<&'static [u8]>,
    /// The body is sent only when the relay asks for it: one that is refused unread is not written to a closed socket.
    expect_continue: bool,
}

fn case(name: &str, method: &'static str, path: &str) -> Case {
    Case {
        name: name.to_owned(),
        method,
        path: path.to_owned(),
        headers: vec![],
        body: None,
        inm: Inm::No,
        raw_header: None,
        expect_continue: false,
    }
}

impl Case {
    fn key(mut self, key: &str) -> Self {
        self.headers.push(("X-API-Key".into(), key.to_owned()));
        self
    }
    fn header(mut self, k: &str, v: &str) -> Self {
        self.headers.push((k.to_owned(), v.to_owned()));
        self
    }
    fn json(mut self, body: &str) -> Self {
        self.headers
            .push(("Content-Type".into(), "application/json".into()));
        self.body = Some(body.as_bytes().to_vec());
        self
    }
    fn raw(mut self, content_type: Option<&str>, body: &str) -> Self {
        if let Some(ct) = content_type {
            self.headers.push(("Content-Type".into(), ct.to_owned()));
        }
        self.body = Some(body.as_bytes().to_vec());
        self
    }
    fn bytes(mut self, body: &[u8]) -> Self {
        self.headers
            .push(("Content-Type".into(), "application/json".into()));
        self.body = Some(body.to_vec());
        self
    }
    fn raw_header(mut self, line: &'static [u8]) -> Self {
        self.raw_header = Some(line);
        self
    }
    fn expect_continue(mut self) -> Self {
        self.expect_continue = true;
        self
    }
    fn inm(mut self, inm: Inm) -> Self {
        self.inm = inm;
        self
    }
}

const SINGLE_ROUTE: &str = "/ofrep/v1/evaluate/flags/";
const BULK_ROUTE: &str = "/ofrep/v1/evaluate/flags";

/// The single evaluation of `flag` with the context `ctx`, as the holder of the key `key`.
fn flag_case(key: &str, name: &str, flag: &str, ctx: &str) -> Case {
    case(name, "POST", &format!("{SINGLE_ROUTE}{flag}"))
        .key(key)
        .json(&format!("{{\"context\": {ctx}}}"))
}

/// The admin key, and the value of each kind of flag.
fn admin_and_value_cases() -> Vec<Case> {
    let k = decode(TENANT_B64);
    let one = SINGLE_ROUTE;
    let bulk = BULK_ROUTE;
    let ev = |name: &str, flag: &str, ctx: &str| flag_case(&k, name, flag, ctx);
    vec![
        // an admin key is no key of a flag set (Go `wire_test.go`, "admin key")
        case(
            "auth/single-with-the-admin-key",
            "POST",
            &format!("{one}bool-flag"),
        )
        .key(&decode(ADMIN_B64))
        .json(r#"{"context":{"targetingKey":"u1"}}"#),
        case("auth/bulk-with-the-admin-key", "POST", bulk)
            .key(&decode(ADMIN_B64))
            .json(r#"{"context":{"targetingKey":"u1"}}"#),
        ev(
            "bool/match",
            "bool-flag",
            r#"{"targetingKey":"u1","tier":"vip"}"#,
        ),
        ev(
            "bool/no-match",
            "bool-flag",
            r#"{"targetingKey":"u1","tier":"basic"}"#,
        ),
        ev(
            "bool/attribute-absent",
            "bool-flag",
            r#"{"targetingKey":"u1"}"#,
        ),
        ev(
            "bool/attribute-wrong-type",
            "bool-flag",
            r#"{"targetingKey":"u1","tier":7}"#,
        ),
        ev("string/default", "string-flag", r#"{"targetingKey":"u1"}"#),
        ev(
            "string/match",
            "string-flag",
            r#"{"targetingKey":"u1","region":"eu"}"#,
        ),
        ev(
            "int/default",
            "number-flag",
            r#"{"targetingKey":"u1","size":3}"#,
        ),
        ev(
            "int/match",
            "number-flag",
            r#"{"targetingKey":"u1","size":20}"#,
        ),
        ev(
            "int/match-float-context",
            "number-flag",
            r#"{"targetingKey":"u1","size":10.5}"#,
        ),
        ev(
            "int/string-context",
            "number-flag",
            r#"{"targetingKey":"u1","size":"20"}"#,
        ),
        ev(
            "float/default",
            "float-flag",
            r#"{"targetingKey":"u1","size":3}"#,
        ),
        ev(
            "float/match",
            "float-flag",
            r#"{"targetingKey":"u1","size":20}"#,
        ),
        ev("object/default", "json-flag", r#"{"targetingKey":"u1"}"#),
        ev(
            "object/match",
            "json-flag",
            r#"{"targetingKey":"u1","tier":"vip"}"#,
        ),
        ev(
            "metadata/flag-with-metadata",
            "bool-flag",
            r#"{"targetingKey":"u2","tier":"vip"}"#,
        ),
    ]
}

/// A disabled flag, nested values, contexts and segments.
fn rule_and_context_cases() -> Vec<Case> {
    let k = decode(TENANT_B64);
    let one = SINGLE_ROUTE;
    let ev = |name: &str, flag: &str, ctx: &str| flag_case(&k, name, flag, ctx);
    vec![
        ev("disabled/flag", "disabled-flag", r#"{"targetingKey":"u1"}"#),
        ev(
            "nested/match",
            "nested-flag",
            r#"{"targetingKey":"u1","user":{"plan":"pro","address":{"country":"NL"}}}"#,
        ),
        ev(
            "nested/partial",
            "nested-flag",
            r#"{"targetingKey":"u1","user":{"plan":"pro"}}"#,
        ),
        ev(
            "nested/arrays-and-nulls",
            "nested-flag",
            r#"{"targetingKey":"u1","user":{"plan":null,"tags":["a",1,true]},"x":[]}"#,
        ),
        ev(
            "context/empty-targeting-key",
            "bool-flag",
            r#"{"targetingKey":""}"#,
        ),
        ev(
            "context/numeric-targeting-key",
            "bool-flag",
            r#"{"targetingKey":12}"#,
        ),
        ev(
            "context/missing-targeting-key",
            "bool-flag",
            r#"{"tier":"vip"}"#,
        ),
        ev("context/empty-object", "bool-flag", "{}"),
        ev("context/null", "bool-flag", "null"),
        ev(
            "context/unicode-key",
            "string-flag",
            r#"{"targetingKey":"ключ-😀","region":"eu"}"#,
        ),
        case(
            "context/no-context-member",
            "POST",
            &format!("{one}bool-flag"),
        )
        .key(&k)
        .json("{}"),
        ev(
            "segment/snapshot-member",
            "snap-flag",
            r#"{"targetingKey":"alice"}"#,
        ),
        ev(
            "segment/snapshot-non-member",
            "snap-flag",
            r#"{"targetingKey":"zed"}"#,
        ),
        ev(
            "segment/lookup-member",
            "look-flag",
            r#"{"targetingKey":"bob"}"#,
        ),
        ev(
            "segment/lookup-non-member",
            "look-flag",
            r#"{"targetingKey":"zed"}"#,
        ),
    ]
}

/// Refused bodies of the single route, and strings the two could write apart.
fn body_and_string_cases() -> Vec<Case> {
    let k = decode(TENANT_B64);
    let one = SINGLE_ROUTE;
    let ev = |name: &str, flag: &str, ctx: &str| flag_case(&k, name, flag, ctx);
    vec![
        ev("missing/flag", "no-such-flag", r#"{"targetingKey":"u1"}"#),
        case("body/malformed-json", "POST", &format!("{one}bool-flag"))
            .key(&k)
            .json("{\"context\": "),
        case("body/empty", "POST", &format!("{one}bool-flag"))
            .key(&k)
            .json(""),
        case("body/array", "POST", &format!("{one}bool-flag"))
            .key(&k)
            .json("[]"),
        case("body/content-type-text", "POST", &format!("{one}bool-flag"))
            .key(&k)
            .raw(Some("text/plain"), r#"{"context":{"targetingKey":"u1"}}"#),
        case("body/no-content-type", "POST", &format!("{one}bool-flag"))
            .key(&k)
            .raw(None, r#"{"context":{"targetingKey":"u1"}}"#),
        case(
            "body/content-type-charset",
            "POST",
            &format!("{one}bool-flag"),
        )
        .key(&k)
        .raw(
            Some("application/json; charset=utf-8"),
            r#"{"context":{"targetingKey":"u1"}}"#,
        ),
        case("body/too-large", "POST", &format!("{one}bool-flag"))
            .key(&k)
            .json(&format!(
                "{{\"context\":{{\"targetingKey\":\"{}\"}}}}",
                "x".repeat(70_000)
            )),
        ev("float/list", "float-list-flag", r#"{"targetingKey":"u1"}"#),
        ev(
            "float/in-object",
            "float-object-flag",
            r#"{"targetingKey":"u1"}"#,
        ),
        ev(
            "string/html-and-line-separator-escapes",
            "escape-flag",
            r#"{"targetingKey":"u1"}"#,
        ),
        ev(
            "string/newline-in-rule-string-with-newline",
            "multiline-flag",
            r#"{"targetingKey":"u1","n":"a\nb"}"#,
        ),
        ev(
            "string/newline-in-rule-string-with-space",
            "multiline-flag",
            r#"{"targetingKey":"u1","n":"a b"}"#,
        ),
        ev(
            "string/newline-in-block-rule-with-newline",
            "multiline-block-flag",
            r#"{"targetingKey":"u1","n":"xa\nby"}"#,
        ),
        ev(
            "string/newline-in-block-rule-with-space",
            "multiline-block-flag",
            r#"{"targetingKey":"u1","n":"xa by"}"#,
        ),
        ev(
            "string/newline-between-rule-terms",
            "multiline-join-flag",
            r#"{"targetingKey":"u1","x":1,"y":1}"#,
        ),
    ]
}

/// Bodies that the two could read apart, on both routes.
fn body_reading_cases() -> Vec<Case> {
    let k = decode(TENANT_B64);
    let one = SINGLE_ROUTE;
    let bulk = BULK_ROUTE;
    vec![
        case("body/null", "POST", &format!("{one}bool-flag"))
            .key(&k)
            .json("null"),
        case(
            "body/content-type-vnd-api-json",
            "POST",
            &format!("{one}bool-flag"),
        )
        .key(&k)
        .raw(
            Some("application/vnd.api+json"),
            r#"{"context":{"targetingKey":"u1"}}"#,
        ),
        case(
            "body/content-type-capitalised",
            "POST",
            &format!("{one}bool-flag"),
        )
        .key(&k)
        .raw(
            Some("Application/JSON"),
            r#"{"context":{"targetingKey":"u1"}}"#,
        ),
        case("body/array-of-context", "POST", &format!("{one}bool-flag"))
            .key(&k)
            .json(r#"[{"targetingKey":"u1","tier":"vip"}]"#),
        case(
            "body/array-wrapped-context",
            "POST",
            &format!("{one}bool-flag"),
        )
        .key(&k)
        .json(r#"[{"context":{"targetingKey":"u1","tier":"vip"}}]"#),
        case("body/member-name-case", "POST", &format!("{one}bool-flag"))
            .key(&k)
            .json(r#"{"CONTEXT":{"targetingKey":"u1","tier":"vip"}}"#),
        case("body/member-name-dash", "POST", &format!("{one}bool-flag"))
            .key(&k)
            .json(r#"{"con-text":{"targetingKey":"u1","tier":"vip"}}"#),
        case("body/repeated-context", "POST", &format!("{one}bool-flag"))
            .key(&k)
            .json(
                r#"{"context":{"targetingKey":"u1","tier":"vip"},"context":{"targetingKey":"u2"}}"#,
            ),
        case(
            "body/repeated-context-kind",
            "POST",
            &format!("{one}bool-flag"),
        )
        .key(&k)
        .json(r#"{"context":{"targetingKey":"u1","a":{"x":1}},"context":{"a":5}}"#),
        case(
            "body/repeated-context-null",
            "POST",
            &format!("{one}bool-flag"),
        )
        .key(&k)
        .json(r#"{"context":{"targetingKey":"u1","tier":"vip"},"context":null}"#),
        case("body/invalid-utf8", "POST", &format!("{one}bool-flag"))
            .key(&k)
            .bytes(b"{\"context\":{\"targetingKey\":\"u\xff\",\"tier\":\"vip\"}}"),
        case("body/lone-surrogate", "POST", &format!("{one}bool-flag"))
            .key(&k)
            .json(r#"{"context":{"targetingKey":"u\ud800","tier":"vip"}}"#),
        case("bulk/body-null", "POST", bulk).key(&k).json("null"),
        case("bulk/array-wrapped-context", "POST", bulk)
            .key(&k)
            .json(r#"[{"context":{"targetingKey":"u1","tier":"vip"}}]"#),
        case("bulk/member-name-case", "POST", bulk)
            .key(&k)
            .json(r#"{"Context":{"targetingKey":"u1","tier":"vip"}}"#),
        case("bulk/repeated-context", "POST", bulk).key(&k).json(
            r#"{"context":{"targetingKey":"u1","tier":"vip"},"context":{"targetingKey":"u2"}}"#,
        ),
        case("bulk/invalid-utf8", "POST", bulk)
            .key(&k)
            .bytes(b"{\"context\":{\"targetingKey\":\"u\xff\",\"tier\":\"vip\"}}"),
        case("bulk/lone-surrogate", "POST", bulk)
            .key(&k)
            .json(r#"{"context":{"targetingKey":"u\ud800","tier":"vip"}}"#),
    ]
}

/// Keys, on both routes.
fn auth_cases() -> Vec<Case> {
    let k = decode(TENANT_B64);
    let wrong = decode(WRONG_B64);
    let one = SINGLE_ROUTE;
    let bulk = BULK_ROUTE;
    vec![
        case("auth/no-key", "POST", &format!("{one}bool-flag"))
            .json(r#"{"context":{"targetingKey":"u1"}}"#),
        case("auth/wrong-key", "POST", &format!("{one}bool-flag"))
            .key(&wrong)
            .json(r#"{"context":{"targetingKey":"u1"}}"#),
        case("auth/empty-key", "POST", &format!("{one}bool-flag"))
            .key("")
            .json(r#"{"context":{"targetingKey":"u1"}}"#),
        case("auth/bearer", "POST", &format!("{one}bool-flag"))
            .header("Authorization", &format!("Bearer {k}"))
            .json(r#"{"context":{"targetingKey":"u1"}}"#),
        case("auth/bearer-wrong", "POST", &format!("{one}bool-flag"))
            .header("Authorization", &format!("Bearer {wrong}"))
            .json(r#"{"context":{"targetingKey":"u1"}}"#),
        case(
            "auth/wrong-x-api-key-right-bearer",
            "POST",
            &format!("{one}bool-flag"),
        )
        .key(&wrong)
        .header("Authorization", &format!("Bearer {k}"))
        .json(r#"{"context":{"targetingKey":"u1"}}"#),
        case("auth/no-key-on-bulk", "POST", bulk).json(r#"{"context":{"targetingKey":"u1"}}"#),
        case("auth/wrong-key-on-bulk", "POST", bulk)
            .key(&wrong)
            .json(r#"{"context":{"targetingKey":"u1"}}"#),
        case("auth/bearer-wrong-on-bulk", "POST", bulk)
            .header("Authorization", &format!("Bearer {wrong}"))
            .json(r#"{"context":{"targetingKey":"u1"}}"#),
        case("auth/key-without-scheme-on-bulk", "POST", bulk)
            .header("Authorization", &wrong)
            .json(r#"{"context":{"targetingKey":"u1"}}"#),
        case(
            "auth/wrong-key-and-no-body",
            "POST",
            &format!("{one}bool-flag"),
        )
        .key(&wrong),
        case(
            "auth/wrong-key-on-no-route",
            "POST",
            &format!("{one}bool-flag/more"),
        )
        .key(&wrong),
        case("protocol/control-byte-in-a-header", "GET", "/healthz").raw_header(b"X-A: a\x01b"),
    ]
}

/// The bulk route and its `If-None-Match`.
fn bulk_cases() -> Vec<Case> {
    let k = decode(TENANT_B64);
    let bulk = BULK_ROUTE;
    vec![
        case("bulk/basic", "POST", bulk)
            .key(&k)
            .json(r#"{"context":{"targetingKey":"alice","tier":"vip","size":20}}"#),
        case("bulk/no-context", "POST", bulk).key(&k).json("{}"),
        case("bulk/malformed", "POST", bulk).key(&k).json("{"),
        case("bulk/missing-targeting-key", "POST", bulk)
            .key(&k)
            .json(r#"{"context":{"tier":"vip"}}"#),
        case("bulk/if-none-match-fresh", "POST", bulk)
            .key(&k)
            .json(r#"{"context":{"targetingKey":"alice"}}"#)
            .inm(Inm::Fresh),
        case("bulk/if-none-match-star", "POST", bulk)
            .key(&k)
            .json(r#"{"context":{"targetingKey":"alice"}}"#)
            .inm(Inm::Star),
        case("bulk/if-none-match-wrong", "POST", bulk)
            .key(&k)
            .json(r#"{"context":{"targetingKey":"alice"}}"#)
            .inm(Inm::Wrong),
        case("bulk/if-none-match-tag-inside-quotes", "POST", bulk)
            .key(&k)
            .json(r#"{"context":{"targetingKey":"alice"}}"#)
            .inm(Inm::Around("\"x,", ",y\"")),
        case("bulk/if-none-match-star-inside-quotes", "POST", bulk)
            .key(&k)
            .json(r#"{"context":{"targetingKey":"alice"}}"#)
            .inm(Inm::Text("\"a,*,b\"")),
        case("bulk/if-none-match-tag-after-open-quote", "POST", bulk)
            .key(&k)
            .json(r#"{"context":{"targetingKey":"alice"}}"#)
            .inm(Inm::Around("\"open, ", "")),
        case("bulk/if-none-match-star-after-open-quote", "POST", bulk)
            .key(&k)
            .json(r#"{"context":{"targetingKey":"alice"}}"#)
            .inm(Inm::Text("\"open, *")),
        case("bulk/if-none-match-after-non-ascii", "POST", bulk)
            .key(&k)
            .json(r#"{"context":{"targetingKey":"alice"}}"#)
            .inm(Inm::Around("\"é\", ", "")),
        case("bulk/if-none-match-before-non-ascii", "POST", bulk)
            .key(&k)
            .json(r#"{"context":{"targetingKey":"alice"}}"#)
            .inm(Inm::Around("", ", \"é\"")),
        case("bulk/etag-differs-by-context", "POST", bulk)
            .key(&k)
            .json(r#"{"context":{"targetingKey":"zed","tier":"basic"}}"#),
    ]
}

/// The parameters of a bulk call that names what it was told.
fn sync_cases() -> Vec<Case> {
    let k = decode(TENANT_B64);
    let bulk = BULK_ROUTE;
    vec![
        case(
            "bulk/sync-etag-behind",
            "POST",
            &format!("{bulk}?flagConfigEtag=stale"),
        )
        .key(&k)
        .json(r#"{"context":{"targetingKey":"alice"}}"#),
        case(
            "bulk/sync-date-behind",
            "POST",
            &format!("{bulk}?flagConfigLastModified=4102444800"),
        )
        .key(&k)
        .json(r#"{"context":{"targetingKey":"alice"}}"#),
        case(
            "bulk/sync-date-up-to-date",
            "POST",
            &format!("{bulk}?flagConfigLastModified=1"),
        )
        .key(&k)
        .json(r#"{"context":{"targetingKey":"alice"}}"#),
        case(
            "bulk/sync-date-malformed",
            "POST",
            &format!("{bulk}?flagConfigLastModified=not-a-date"),
        )
        .key(&k)
        .json(r#"{"context":{"targetingKey":"alice"}}"#),
        case(
            "bulk/sync-unknown-parameter",
            "POST",
            &format!("{bulk}?other=1"),
        )
        .key(&k)
        .json(r#"{"context":{"targetingKey":"alice"}}"#),
        case(
            "bulk/sync-both-parameters",
            "POST",
            &format!("{bulk}?flagConfigEtag=stale&flagConfigLastModified=4102444800"),
        )
        .key(&k)
        .json(r#"{"context":{"targetingKey":"alice"}}"#),
        case(
            "bulk/sync-escaped-name",
            "POST",
            &format!("{bulk}?%66lagConfigEtag=stale"),
        )
        .key(&k)
        .json(r#"{"context":{"targetingKey":"alice"}}"#),
        case(
            "bulk/sync-single-digit-hour",
            "POST",
            &format!("{bulk}?flagConfigLastModified=2100-01-01T1:20:01Z"),
        )
        .key(&k)
        .json(r#"{"context":{"targetingKey":"alice"}}"#),
        case(
            "bulk/sync-etag-empty",
            "POST",
            &format!("{bulk}?flagConfigEtag="),
        )
        .key(&k)
        .json(r#"{"context":{"targetingKey":"alice"}}"#),
    ]
}

/// Routes, methods, paths and probes.
fn route_cases() -> Vec<Case> {
    let k = decode(TENANT_B64);
    let one = SINGLE_ROUTE;
    let bulk = BULK_ROUTE;
    vec![
        case("route/unknown", "GET", "/nope").key(&k),
        case("route/unknown-no-key", "GET", "/nope"),
        case(
            "route/trailing-slash-single",
            "POST",
            &format!("{one}bool-flag/"),
        )
        .key(&k)
        .json("{}"),
        case("route/encoded-flag-key", "POST", &format!("{one}a%20b"))
            .key(&k)
            .json(r#"{"context":{"targetingKey":"u1"}}"#),
        case("method/get-single", "GET", &format!("{one}bool-flag")).key(&k),
        case("method/get-bulk", "GET", bulk).key(&k),
        case("method/put-bulk", "PUT", bulk).key(&k).json("{}"),
        case("method/delete-health", "DELETE", "/health"),
        case("method/post-readyz", "POST", "/readyz"),
        case("method/options-preflight", "OPTIONS", bulk)
            .header("Origin", "https://app.example")
            .header("Access-Control-Request-Method", "POST")
            .header("Access-Control-Request-Headers", "content-type,x-api-key"),
        case("cors/origin-on-post", "POST", &format!("{one}bool-flag"))
            .key(&k)
            .header("Origin", "https://app.example")
            .json(r#"{"context":{"targetingKey":"u1"}}"#),
        case("probe/health", "GET", "/health"),
        case("probe/livez", "GET", "/livez"),
        case("probe/readyz", "GET", "/readyz"),
        case("probe/startupz", "GET", "/startupz"),
        case("path/doubled-slash-bulk", "POST", &format!("/{bulk}"))
            .key(&k)
            .json(r#"{"context":{"targetingKey":"u1"}}"#),
        case("path/doubled-slash-no-key", "POST", &format!("/{bulk}"))
            .json(r#"{"context":{"targetingKey":"u1"}}"#),
        case(
            "path/dot-segments-single",
            "POST",
            "/ofrep/./x/../v1//evaluate/flags/bool-flag",
        )
        .key(&k)
        .json(r#"{"context":{"targetingKey":"u1"}}"#),
        case("path/trailing-slash-bulk", "POST", &format!("{bulk}/"))
            .key(&k)
            .json(r#"{"context":{"targetingKey":"u1"}}"#),
        case("path/trailing-slash-no-key", "POST", &format!("{bulk}/"))
            .json(r#"{"context":{"targetingKey":"u1"}}"#),
        case("path/doubled-slash-probe", "GET", "//startupz"),
        case("probe/head-readyz", "HEAD", "/readyz"),
        case("scope/info-not-on-main", "GET", "/info"),
        case("scope/metrics-not-on-main", "GET", "/metrics"),
        case("scope/goff-allflags", "POST", "/v1/allflags")
            .key(&k)
            .json(r#"{"evaluationContext":{"key":"u1"}}"#),
    ]
}

fn corpus() -> Vec<Case> {
    let k = decode(TENANT_B64);
    let wrong = decode(WRONG_B64);
    let one = SINGLE_ROUTE;
    let bulk = BULK_ROUTE;
    let ev = |name: &str, flag: &str, ctx: &str| flag_case(&k, name, flag, ctx);
    let mut v = admin_and_value_cases();
    v.extend(rule_and_context_cases());
    v.extend(body_and_string_cases());
    v.extend(body_reading_cases());
    v.extend(auth_cases());
    v.extend(bulk_cases());
    v.extend(sync_cases());
    v.extend(route_cases());
    for (index, (name, _)) in SINGLE_FILE_SETS.iter().enumerate() {
        v.push(
            case(&format!("refused-file/{name}"), "POST", bulk)
                .key(&single_file_key(index))
                .json(r#"{"context":{"targetingKey":"alice"}}"#),
        );
        v.push(
            case(
                &format!("refused-file/{name}-single"),
                "POST",
                &format!("{one}bad"),
            )
            .key(&single_file_key(index))
            .json(r#"{"context":{"targetingKey":"alice"}}"#),
        );
    }
    v.extend(wire_cases(&k, one, bulk));
    v.extend(hunt_cases(one, bulk));
    v.extend(collector_cases(&k, &wrong));
    v.extend(in_process_cases(&k));
    // a flag key that is not UTF-8: authentication first, then one U+FFFD per bad byte
    let bad = format!("{one}a%ff%e2%82");
    let context = r#"{"context":{"targetingKey":"u1"}}"#;
    v.extend([
        case("route/flag-key-not-utf8-no-key", "POST", &bad).json(context),
        case("route/flag-key-not-utf8-wrong-key", "POST", &bad)
            .key(&wrong)
            .json(context),
        case("route/flag-key-not-utf8", "POST", &bad)
            .key(&k)
            .json(context),
        case("route/flag-key-not-utf8-bad-body", "POST", &bad)
            .key(&k)
            .json("{"),
        case("route/flag-key-not-utf8-no-context", "POST", &bad)
            .key(&k)
            .json("{}"),
    ]);
    v.push(ev(
        "limit/context-depth",
        "bool-flag",
        &format!(
            r#"{{"targetingKey":"u1","deep":{}{}}}"#,
            "[".repeat(200),
            "]".repeat(200)
        ),
    ));
    for i in 0..50 {
        v.push(ev(
            &format!("rollout/key-{i:02}"),
            "bucket-flag",
            &format!("{{\"targetingKey\":\"user-{i:02}\"}}"),
        ));
    }
    v
}

/// The rows of the wire and bulk `ETag` tables of semaphore's OFREP conformance suite that the corpus above did not
/// have.
fn wire_cases(k: &str, one: &str, bulk: &str) -> Vec<Case> {
    const CTX: &str = r#"{"context":{"targetingKey":"alice"}}"#;
    let single = format!("{one}bool-flag");
    let body = r#"{"context":{"targetingKey":"u1"}}"#;
    let mut v = vec![];
    for (route, path) in [("single", single.as_str()), ("bulk", bulk)] {
        for (name, text) in [
            (
                "unknown-top-level-member",
                r#"{"context":{"targetingKey":"u"},"extra":{"a":1}}"#,
            ),
            ("context-string", r#"{"context":"x"}"#),
            ("context-array", r#"{"context":[]}"#),
        ] {
            v.push(
                case(&format!("wire/{route}-{name}"), "POST", path)
                    .key(k)
                    .json(text),
            );
        }
    }
    v.extend([
        case("wire/bulk-content-type-charset", "POST", bulk)
            .key(k)
            .raw(Some("application/json; charset=utf-8"), body),
        case("wire/bulk-content-type-text", "POST", bulk)
            .key(k)
            .raw(Some("text/plain"), body),
        case("wire/bulk-empty-body", "POST", bulk).key(k).json(""),
        case("wire/bulk-null-context", "POST", bulk)
            .key(k)
            .json(r#"{"context":null}"#),
        case("wire/bulk-too-large", "POST", bulk)
            .key(k)
            .json(&format!(
                "{{\"context\":{{\"targetingKey\":\"{}\"}}}}",
                "x".repeat(70_000)
            )),
        case(
            "wire/key-with-escapes",
            "POST",
            &format!("{one}no%20such%2Fflag%3F"),
        )
        .key(k)
        .json(body),
        case("wire/put-single", "PUT", &single).key(k).json(body),
        case("wire/delete-single", "DELETE", &single).key(k),
        case("wire/bearer-lower-case", "POST", &single)
            .header("Authorization", &format!("bearer {k}"))
            .json(body),
        case("wire/authorization-without-bearer", "POST", &single)
            .header("Authorization", k)
            .json(body),
        case("wire/flag-list-with-an-unknown-flag", "POST", bulk)
            .key(k)
            .json(r#"{"context":{"targetingKey":"u","gofeatureflag":{"flagList":["no_such_flag","bool-flag"]}}}"#),
        case("wire/flag-list-of-no-flag", "POST", bulk)
            .key(k)
            .json(r#"{"context":{"targetingKey":"u","gofeatureflag":{"flagList":["no_such_flag"]}}}"#),
        case("wire/sync-iso-date", "POST", &format!("{bulk}?flagConfigLastModified=2026-02-20T21%3A28%3A18Z"))
            .key(k)
            .json(CTX),
    ]);
    for (name, inm) in [
        ("weak", Inm::Around("W/", "")),
        ("list-tag-last", Inm::Around("\"a\", ", "")),
        ("list-tag-in-the-middle", Inm::Around("\"a\",", ",\"b\"")),
        ("list-weak-tag", Inm::Around("\"a\" , W/", "")),
        ("list-without-the-tag", Inm::Text("\"a\", \"b\"")),
        (
            "tag-of-another-context",
            Inm::OfBody(
                r#"{"context":{"targetingKey":"alice","gofeatureflag":{"flagList":["string-flag"]}}}"#,
            ),
        ),
        ("tag-without-quotes", Inm::Unquoted),
    ] {
        v.push(
            case(&format!("wire/if-none-match-{name}"), "POST", bulk)
                .key(k)
                .json(CTX)
                .inm(inm),
        );
    }
    v.push(
        case("wire/if-none-match-on-the-second-line", "POST", bulk)
            .key(k)
            .header("If-None-Match", "\"a\"")
            .json(CTX)
            .inm(Inm::Fresh),
    );
    v
}

/// The data collector. Both relays have the limits that [`bootstrap`] sets: a body of 4096 bytes, 3 events.
fn collector_cases(k: &str, wrong: &str) -> Vec<Case> {
    const PATH: &str = "/v1/data/collector";
    const EVENT: &str = r#"{"kind":"feature","contextKind":"user","userKey":"u","creationDate":1680246000,"key":"bool-flag","variation":"enabled","value":true,"default":false,"version":"1","source":"PROVIDER_CACHE"}"#;
    let list = |events: &[&str]| format!(r#"{{"meta":{{}},"events":[{}]}}"#, events.join(","));
    let mut v: Vec<Case> = [
        ("feature", list(&[EVENT])),
        (
            "tracking",
            list(&[r#"{"kind":"tracking","key":"k","trackingEventDetails":{"value":1.5}}"#]),
        ),
        (
            "foreign-flag",
            list(&[r#"{"kind":"feature","key":"no-such-flag"}"#]),
        ),
        (
            "wrong-type-of-a-member",
            list(&[r#"{"kind":"feature","key":"bool-flag","userKey":5}"#]),
        ),
        ("null-event", list(&["null"])),
        ("no-event", list(&[])),
        ("at-the-limit-of-events", list(&[EVENT; 3])),
        ("over-the-limit-of-events", list(&[EVENT; 4])),
        ("number-as-an-event", list(&["5"])),
        ("events-null", r#"{"events":null}"#.to_owned()),
        ("no-events-member", "{}".to_owned()),
        (
            "names-in-another-case",
            r#"{"EVENTS":[],"Meta":{}}"#.to_owned(),
        ),
        (
            "metadata-that-is-a-number",
            r#"{"meta":5,"events":[]}"#.to_owned(),
        ),
        (
            "metadata-of-two-kinds",
            r#"{"meta":{"a":1},"meta":{"a":"x"},"events":[]}"#.to_owned(),
        ),
        ("number-out-of-range", list(&[r#"{"value":1e999}"#])),
        (
            "number-out-of-range-in-an-unknown-member",
            r#"{"x":1e999,"events":[]}"#.to_owned(),
        ),
        ("not-json", "{\"events\":[".to_owned()),
        ("empty-body", String::new()),
        (
            "over-the-limit-of-the-body",
            format!(r#"{{"events":[],"x":"{}"}}"#, "x".repeat(4096)),
        ),
    ]
    .into_iter()
    .map(|(name, body)| {
        case(&format!("collector/{name}"), "POST", PATH)
            .key(k)
            .json(&body)
    })
    .collect();
    v.extend([
        case("collector/content-type-text", "POST", PATH)
            .key(k)
            .raw(Some("text/plain"), &list(&[])),
        case("collector/no-content-type", "POST", PATH)
            .key(k)
            .raw(None, &list(&[])),
        case("collector/no-key", "POST", PATH).json(&list(&[EVENT])),
        case("collector/wrong-key", "POST", PATH)
            .key(wrong)
            .json(&list(&[EVENT])),
        case("collector/get", "GET", PATH).key(k),
        case("collector/trailing-slash", "POST", "/v1/data/collector/")
            .key(k)
            .json(&list(&[])),
    ]);
    v
}

/// The routes that the in-process providers poll.
fn in_process_cases(k: &str) -> Vec<Case> {
    const CHANGE: &str = "/v1/flag/change";
    const CONFIG: &str = "/v1/flag/configuration";
    // the flag set of the last single file: it is served, and none of its flags uses a segment
    let plain = single_file_key(SINGLE_FILE_SETS.len().saturating_sub(1));
    let config = |name: &str, body: &str| case(name, "POST", CONFIG).key(k).json(body);
    let over = format!("{{}}{}", " ".repeat(1 << 20));
    let mut v = vec![
        case("inprocess/change", "GET", CHANGE).key(&plain),
        case("inprocess/change-head", "HEAD", CHANGE).key(&plain),
        case("inprocess/change-of-snapshot-segment", "GET", CHANGE).key(k),
        case("inprocess/change-post", "POST", CHANGE).key(k),
        case("inprocess/change-no-key", "GET", CHANGE),
        case("inprocess/every-flag", "POST", CONFIG)
            .key(&plain)
            .json("{}"),
        config("inprocess/snapshot-segment", r#"{"flags":["snap-flag"]}"#),
        config(
            "inprocess/segment-rule-over-lines",
            r#"{"flags":["lines-flag"]}"#,
        ),
        config("inprocess/every-flag-with-segments", "{}"),
        config("inprocess/lookup-segment", r#"{"flags":["look-flag"]}"#),
        config(
            "inprocess/list",
            r#"{"flags":["json-flag","bool-flag","nope","bool-flag","escape-flag","float-list-flag"]}"#,
        ),
        config("inprocess/unknown-only", r#"{"flags":["nope"]}"#),
        config("inprocess/list-of-another-type", r#"{"flags":3}"#),
        config("inprocess/bad-body", "{"),
        config("inprocess/over-the-limit", &over).expect_continue(),
        case("inprocess/content-type", "POST", CONFIG)
            .key(k)
            .raw(Some("text/plain"), "{}"),
        case("inprocess/no-key", "POST", CONFIG).json("{}"),
        case("inprocess/get", "GET", CONFIG).key(k),
        case("inprocess/change-of-lookup-segment", "GET", CHANGE).key(&lookup_set_key()),
        case("inprocess/configuration-of-lookup-segment", "POST", CONFIG)
            .key(&lookup_set_key())
            .json("{}"),
        config(
            "inprocess/long-list",
            &serde_json::json!({ "flags": vec!["bool-flag"; 20_000] }).to_string(),
        ),
    ];
    for (name, inm) in [
        ("fresh", Inm::Fresh),
        ("weak", Inm::Around("W/", "")),
        ("star", Inm::Star),
        ("wrong", Inm::Wrong),
    ] {
        v.push(
            case(&format!("inprocess/change-tag-{name}"), "GET", CHANGE)
                .key(&plain)
                .inm(inm),
        );
        v.push(
            config(
                &format!("inprocess/tag-{name}"),
                r#"{"flags":["bool-flag"]}"#,
            )
            .inm(inm),
        );
    }
    v
}

#[derive(Debug)]
struct Reply {
    status: u16,
    headers: BTreeMap<String, String>,
    body: Vec<u8>,
}

async fn send(http: &reqwest::Client, base: &str, c: &Case, inm: Option<&str>) -> Reply {
    let method = reqwest::Method::from_bytes(c.method.as_bytes()).unwrap();
    let mut req = http.request(method, format!("{base}{}", c.path));
    for (k, v) in &c.headers {
        req = req.header(k, v);
    }
    if let Some(tag) = inm {
        // from the bytes: the text conversion of the client refuses a value that is not ASCII
        let value = reqwest::header::HeaderValue::from_bytes(tag.as_bytes()).unwrap();
        req = req.header("If-None-Match", value);
    }
    if let Some(body) = &c.body {
        req = req.body(body.clone());
    }
    // a request with no answer names itself: the address tells the relay, the error what became of the connection
    let lost = |error: reqwest::Error| -> ! { panic!("{} at {base}: {error:?}", c.name) };
    let resp = req.send().await.unwrap_or_else(|error| lost(error));
    let status = resp.status().as_u16();
    let mut headers: BTreeMap<String, String> = BTreeMap::new();
    for (name, value) in resp.headers() {
        let name = name.as_str().to_owned();
        if IGNORED_HEADERS.iter().any(|(h, _)| *h == name) {
            continue;
        }
        let value = String::from_utf8_lossy(value.as_bytes()).into_owned();
        headers
            .entry(name)
            .and_modify(|old| {
                old.push_str(", ");
                old.push_str(&value);
            })
            .or_insert(value);
    }
    let body = resp
        .bytes()
        .await
        .unwrap_or_else(|error| lost(error))
        .to_vec();
    Reply {
        status,
        headers,
        body,
    }
}

async fn fresh_tag(http: &reqwest::Client, base: &str, c: &Case) -> String {
    let first = send(http, base, c, None).await;
    first.headers.get("etag").cloned().unwrap_or_default()
}

/// The answer to a bodiless request that carries `line`, read off the socket until the relay closes it.
async fn send_raw(base: &str, c: &Case, line: &[u8]) -> Reply {
    let address = base.strip_prefix("http://").unwrap();
    // as `send`: a request with no answer names the case and the relay
    let lost = |error: std::io::Error| -> ! { panic!("{} at {base}: {error:?}", c.name) };
    let mut stream = tokio::net::TcpStream::connect(address)
        .await
        .unwrap_or_else(|error| lost(error));
    let mut request =
        format!("{} {} HTTP/1.1\r\nHost: {address}\r\n", c.method, c.path).into_bytes();
    request.extend_from_slice(line);
    request.extend_from_slice(b"\r\nConnection: close\r\n\r\n");
    stream
        .write_all(&request)
        .await
        .unwrap_or_else(|error| lost(error));
    let mut answer = vec![];
    tokio::time::timeout(Duration::from_secs(10), stream.read_to_end(&mut answer))
        .await
        .unwrap_or_else(|_| panic!("{} at {base}: no answer", c.name))
        .unwrap_or_else(|error| lost(error));
    parse_answer(&answer)
}

/// The answer to a request that asks before it sends its body (`Expect: 100-continue`), read off the socket until the
/// relay closes it. A client that writes a body over the limit at once can find the socket closed before it has read
/// the refusal.
async fn send_expecting(base: &str, c: &Case) -> Reply {
    let address = base.strip_prefix("http://").unwrap();
    let stream = tokio::net::TcpStream::connect(address).await.unwrap();
    let mut stream = tokio::io::BufReader::new(stream);
    let body = c.body.as_deref().unwrap_or_default();
    let headers = c
        .headers
        .iter()
        .fold(String::new(), |mut all, (name, value)| {
            all.extend([name, ": ", value, "\r\n"]);
            all
        });
    let head = format!(
        "{} {} HTTP/1.1\r\nHost: {address}\r\n{headers}Content-Length: {}\r\nExpect: 100-continue\r\n\
         Connection: close\r\n\r\n",
        c.method,
        c.path,
        body.len()
    );
    stream.write_all(head.as_bytes()).await.unwrap();
    let answer = tokio::time::timeout(Duration::from_secs(10), async {
        let mut answer = vec![];
        while !answer.ends_with(b"\r\n\r\n") {
            assert_ne!(stream.read_until(b'\n', &mut answer).await.unwrap(), 0);
        }
        if answer.starts_with(b"HTTP/1.1 100 ") {
            answer.clear();
            // the relay may answer before it has read the last byte: what it answers is what is compared
            let _ = stream.write_all(body).await;
        }
        stream.read_to_end(&mut answer).await.unwrap();
        answer
    })
    .await
    .unwrap();
    parse_answer(&answer)
}

fn parse_answer(answer: &[u8]) -> Reply {
    let end = answer.windows(4).position(|w| w == b"\r\n\r\n").unwrap();
    let (head, body) = answer.split_at(end);
    let head = String::from_utf8_lossy(head);
    let mut lines = head.split("\r\n");
    let status = lines
        .next()
        .and_then(|l| l.split(' ').nth(1))
        .unwrap()
        .parse()
        .unwrap();
    let headers = lines
        .filter_map(|l| l.split_once(':'))
        .map(|(n, v)| (n.to_ascii_lowercase(), v.trim().to_owned()))
        .filter(|(n, _)| IGNORED_HEADERS.iter().all(|(h, _)| h != n))
        .collect();
    Reply {
        status,
        headers,
        body: body.get(4..).unwrap().to_vec(),
    }
}

/// One relay's answer to a case, with the tag it gave for the same request when the case sends `If-None-Match`.
async fn ask(http: &reqwest::Client, base: &str, c: &Case) -> Reply {
    if let Some(line) = c.raw_header {
        return send_raw(base, c, line).await;
    }
    if c.expect_continue {
        return send_expecting(base, c).await;
    }
    let tag = match c.inm {
        Inm::No => None,
        Inm::Star => Some("*".to_owned()),
        Inm::Wrong => Some("\"not-the-tag\"".to_owned()),
        Inm::Fresh => Some(fresh_tag(http, base, c).await),
        Inm::Around(before, after) => {
            Some(format!("{before}{}{after}", fresh_tag(http, base, c).await))
        }
        Inm::Text(text) => Some(text.to_owned()),
        Inm::Unquoted => Some(fresh_tag(http, base, c).await.trim_matches('"').to_owned()),
        Inm::OfBody(body) => {
            let other = case(&c.name, c.method, &c.path);
            let other = Case {
                headers: c.headers.clone(),
                body: Some(body.as_bytes().to_vec()),
                ..other
            };
            Some(fresh_tag(http, base, &other).await)
        }
    };
    send(http, base, c, tag.as_deref()).await
}

fn json_eq(a: &Value, b: &Value) -> bool {
    match (a, b) {
        (Value::Number(x), Value::Number(y)) => x.as_f64() == y.as_f64(),
        (Value::Array(x), Value::Array(y)) => {
            x.len() == y.len() && x.iter().zip(y).all(|(p, q)| json_eq(p, q))
        }
        (Value::Object(x), Value::Object(y)) => {
            x.len() == y.len()
                && x.iter()
                    .all(|(k, p)| y.get(k).is_some_and(|q| json_eq(p, q)))
        }
        _ => a == b,
    }
}

fn categories(go: &Reply, rs: &Reply) -> Vec<&'static str> {
    let mut out = vec![];
    if go.status != rs.status {
        out.push("status");
    }
    if go.headers != rs.headers {
        out.push("headers");
    }
    let parsed = (
        serde_json::from_slice::<Value>(&go.body),
        serde_json::from_slice::<Value>(&rs.body),
    );
    match parsed {
        (Ok(a), Ok(b)) => {
            if !json_eq(&a, &b) {
                out.push("body");
            } else if go.body != rs.body {
                out.push("bytes");
            }
        }
        _ => {
            if go.body != rs.body {
                out.push("body");
            }
        }
    }
    out
}

fn show(r: &Reply) -> String {
    let text = String::from_utf8_lossy(&r.body);
    let cut: String = text
        .chars()
        .take(400)
        .collect::<String>()
        .escape_debug()
        .to_string();
    format!("{} headers={:?} body={cut}", r.status, r.headers)
}

#[tokio::test]
async fn the_go_relay_and_semaffore_answer_alike() {
    if !image_present(GO_RELAY_IMAGE) {
        assert!(
            std::env::var_os("CI").is_none(),
            "the Go relay image is not pulled in CI: {GO_RELAY_IMAGE}"
        );
        eprintln!(
            "\n*** DIFFERENTIAL TEST SKIPPED: the Go relay image is not in the local docker: docker pull {GO_RELAY_IMAGE} ***\n"
        );
        return;
    }
    let mut rig = Rig::default();
    let dir = tempfile::tempdir().unwrap();
    // the Go image runs as a non-root user: it must be able to read the bootstrap file
    std::fs::set_permissions(
        dir.path(),
        std::os::unix::fs::PermissionsExt::from_mode(0o755),
    )
    .unwrap();

    // stores
    let s3_port = start_s3(&mut rig);
    let (valkey_port, valkey_id) = start_valkey(&mut rig);
    let http = reqwest::Client::builder()
        .redirect(reqwest::redirect::Policy::none())
        .timeout(Duration::from_secs(10))
        .build()
        .unwrap();
    let s3_base = format!("http://127.0.0.1:{s3_port}");
    stores_ready(&http, &s3_base, &valkey_id, valkey_port).await;
    write_segments(valkey_port);
    let admin = filled_bucket(&s3_base).await;

    // one bootstrap file for both relays; only the listen address differs (`--listen` on the Go relay)
    let rs_port = free_port();
    let go_port = free_port();
    let file = dir.path().join("bootstrap.yaml");
    std::fs::write(&file, bootstrap(s3_port, valkey_port, rs_port)).unwrap();
    std::fs::set_permissions(&file, std::os::unix::fs::PermissionsExt::from_mode(0o644)).unwrap();

    let go_id = start_go(&mut rig, dir.path(), go_port);
    let log = dir.path().join("semaffore.log");
    start_ours(&mut rig, &file, &log);
    let both = Both {
        http,
        go_base: format!("http://127.0.0.1:{go_port}"),
        rs_base: format!("http://127.0.0.1:{rs_port}"),
        go_id,
        log,
    };
    both.ready().await;
    both.warm_up().await;

    let mut cases = corpus();
    let public_from = cases.len();
    cases.extend(public_corpus());
    let mut tally = Tally::new();
    for (index, c) in cases.iter().enumerate() {
        if index == public_from {
            lose_a_claim_and_open_a_set(&admin, &both).await;
        }
        let go = ask(&both.http, &both.go_base, c).await;
        let rs = ask(&both.http, &both.rs_base, c).await;
        tally.record(c, &go, &rs);
    }
    tally.note_unmatched();
    both.assert_access_logs_alike();
    tally.conclude(cases.len(), &both.log);
}

/// The S3 emulator in a container, at the port that is returned.
fn start_s3(rig: &mut Rig) -> u16 {
    let s3_id = docker(&[
        "run",
        "--label",
        &semaffore_testhelpers::containers::owned(),
        "--rm",
        "-d",
        "-p",
        "127.0.0.1::8000",
        GOPHERSTACK_IMAGE,
    ]);
    assert!(!s3_id.is_empty(), "no s3 emulator container");
    rig.containers.push(s3_id.clone());
    docker(&["port", &s3_id, "8000/tcp"])
        .lines()
        .next()
        .unwrap()
        .rsplit(':')
        .next()
        .unwrap()
        .parse()
        .unwrap()
}

/// A Valkey server in a container: its port and the container.
fn start_valkey(rig: &mut Rig) -> (u16, String) {
    let valkey_port = free_port();
    let valkey_id = docker(&[
        "run",
        "--label",
        &semaffore_testhelpers::containers::owned(),
        "--rm",
        "-d",
        "--network",
        "host",
        VALKEY_IMAGE,
        "valkey-server",
        "--bind",
        "127.0.0.1",
        "--port",
        &valkey_port.to_string(),
    ]);
    assert!(!valkey_id.is_empty(), "no valkey container");
    rig.containers.push(valkey_id.clone());
    (valkey_port, valkey_id)
}

async fn stores_ready(http: &reqwest::Client, s3_base: &str, valkey_id: &str, valkey_port: u16) {
    wait_for("s3 emulator", String::new, async || {
        http.get(format!("{s3_base}/_gopherstack/health"))
            .send()
            .await
            .is_ok_and(|r| r.status().is_success())
    })
    .await;
    let vp = valkey_port.to_string();
    wait_for("valkey", String::new, async || {
        docker(&["exec", valkey_id, "valkey-cli", "-p", &vp, "PING"]) == "PONG"
    })
    .await;
}

/// The segments as the Go SDK writes them.
fn write_segments(valkey_port: u16) {
    let written = SdkWriter::build().run(
        valkey_port,
        &[
            serde_json::json!({"op": "set", "segment": "beta", "mode": "snapshot", "members": ["alice", "carol"]}),
            serde_json::json!({"op": "set", "segment": "staff", "mode": "lookup", "members": ["bob", "dave"]}),
        ],
    );
    assert_eq!(written.len(), 2, "one answer for each step");
}

/// The objects of the flag sets that both relays read, by key.
fn bucket_objects() -> Vec<(String, String)> {
    let tenant = decode(TENANT_B64);
    let set = format!(
        "name: diff\napiKeys: [{tenant}]\nflags:\n  - key: flags/main.yaml\nsegments:\n  - key: segs/segments.yaml\n"
    );
    let mut objects: Vec<(String, String)> = vec![
        ("sets/diff.yaml".to_owned(), set),
        ("flags/main.yaml".to_owned(), FLAGS.to_owned()),
        ("segs/segments.yaml".to_owned(), SEGMENTS.to_owned()),
    ];
    objects.extend([
        (
            "sets/lookup.yaml".to_owned(),
            format!(
                "name: lookup\napiKeys: [{}]\nflags:\n  - key: lookup/flags.yaml\nsegments:\n  - key: lookup/segments.yaml\n",
                lookup_set_key()
            ),
        ),
        ("lookup/flags.yaml".to_owned(), LOOKUP_FLAGS.to_owned()),
        ("lookup/segments.yaml".to_owned(), LOOKUP_SEGMENTS.to_owned()),
        (
            "sets/hunt.yaml".to_owned(),
            format!(
                "name: hunt\napiKeys: [{}]\nflags:\n  - key: hunt/flags.yaml\nsegments:\n  - key: hunt/segments.yaml\n",
                hunt_key()
            ),
        ),
        ("hunt/flags.yaml".to_owned(), HUNT_FLAGS.to_owned()),
        ("hunt/segments.yaml".to_owned(), HUNT_SEGMENTS.to_owned()),
    ]);
    for (index, (name, body)) in SINGLE_FILE_SETS.iter().enumerate() {
        objects.push((
            format!("sets/single-{index}.yaml"),
            format!(
                "name: single-{index}\napiKeys: [{}]\nflags:\n  - key: single/{name}.yaml\n",
                single_file_key(index)
            ),
        ));
        objects.push((format!("single/{name}.yaml"), (*body).to_owned()));
    }
    objects
}

/// The bucket of the emulator with the objects in it, made through the SDK as the other emulator rows do.
async fn filled_bucket(s3_base: &str) -> aws_sdk_s3::Client {
    let word = decode(WORD_B64);
    let admin = aws_sdk_s3::Client::from_conf(
        aws_sdk_s3::Config::builder()
            .behavior_version(aws_sdk_s3::config::BehaviorVersion::latest())
            .region(aws_sdk_s3::config::Region::new("us-east-1"))
            .endpoint_url(s3_base)
            .force_path_style(true)
            .credentials_provider(aws_sdk_s3::config::Credentials::new(
                &word, &word, None, None, "diff",
            ))
            .build(),
    );
    admin.create_bucket().bucket("diff").send().await.unwrap();
    for (key, body) in &bucket_objects() {
        put(&admin, key, body).await;
    }
    admin
}

/// The Go relay in its container, over the bootstrap file of `dir`; the container.
fn start_go(rig: &mut Rig, dir: &std::path::Path, go_port: u16) -> String {
    let go_listen = format!("127.0.0.1:{go_port}");
    let mount = format!("{}:/cfg:ro", dir.display());
    let out = Command::new("docker")
        .args([
            "run",
            "--label",
            &semaffore_testhelpers::containers::owned(),
            "-d",
            "--network",
            "host",
            "-e",
            "DIFF_AK",
            "-e",
            "DIFF_SK",
            "-v",
            &mount,
            GO_RELAY_IMAGE,
            "--config",
            "/cfg/bootstrap.yaml",
            "--listen",
            &go_listen,
        ])
        .env("DIFF_AK", WORD_B64)
        .env("DIFF_SK", WORD_B64)
        .output()
        .unwrap();
    let go_id = String::from_utf8_lossy(&out.stdout).trim().to_owned();
    assert!(!go_id.is_empty(), "the Go relay container did not start");
    rig.containers.push(go_id.clone());
    go_id
}

/// semaffore over the bootstrap file `file`, its output in `log`.
fn start_ours(rig: &mut Rig, file: &std::path::Path, log: &std::path::Path) {
    let log = std::fs::File::create(log).unwrap();
    rig.child = Some(
        Command::new(env!("CARGO_BIN_EXE_semaffore"))
            .env("SEMAPHORE_CONFIG", file)
            .env("DIFF_AK", WORD_B64)
            .env("DIFF_SK", WORD_B64)
            .stdout(Stdio::from(log.try_clone().unwrap()))
            .stderr(Stdio::from(log))
            .spawn()
            .unwrap(),
    );
}

/// The two running relays of the request comparison.
struct Both {
    http: reqwest::Client,
    go_base: String,
    rs_base: String,
    go_id: String,
    /// The output of semaffore.
    log: std::path::PathBuf,
}

impl Both {
    fn sides(&self) -> [(&'static str, &str); 2] {
        [("go", &self.go_base), ("semaffore", &self.rs_base)]
    }

    async fn ready(&self) {
        for (who, base) in self.sides() {
            let diag = || {
                if who == "go" {
                    let out = Command::new("docker")
                        .args(["logs", "--tail", "30", &self.go_id])
                        .output()
                        .unwrap();
                    format!(
                        "{}{}",
                        String::from_utf8_lossy(&out.stdout),
                        String::from_utf8_lossy(&out.stderr)
                    )
                } else {
                    std::fs::read_to_string(&self.log).unwrap_or_default()
                }
            };
            wait_for(&format!("{who} relay /readyz"), diag, async || {
                self.http
                    .get(format!("{base}/readyz"))
                    .send()
                    .await
                    .is_ok_and(|r| r.status().is_success())
            })
            .await;
        }
    }

    /// The snapshot segment loads off the request path.
    async fn warm_up(&self) {
        let warm = case("warm", "POST", "/ofrep/v1/evaluate/flags/snap-flag")
            .key(&decode(TENANT_B64))
            .json(r#"{"context":{"targetingKey":"alice"}}"#);
        for (who, base) in self.sides() {
            wait_for(
                &format!("{who} snapshot segment"),
                String::new,
                async || {
                    let r = send(&self.http, base, &warm, None).await;
                    String::from_utf8_lossy(&r.body).contains("\"value\":true")
                },
            )
            .await;
        }
    }

    fn assert_access_logs_alike(&self) {
        let logs = Command::new("docker")
            .args(["logs", &self.go_id])
            .output()
            .unwrap();
        let go_log = [logs.stdout, logs.stderr].concat();
        let go_lines = access_kinds(&String::from_utf8_lossy(&go_log), |row| row.0);
        let rs_lines = access_kinds(
            &std::fs::read_to_string(&self.log).unwrap_or_default(),
            |row| row.1,
        );
        assert!(!go_lines.is_empty(), "no access log line was compared");
        assert_eq!(rs_lines, go_lines, "access log levels and statuses");
    }
}

async fn lose_a_claim_and_open_a_set(admin: &aws_sdk_s3::Client, both: &Both) {
    // a flag set file that loses a claim: both relays tell it alike and `/readyz` answers alike (the unusable
    // single-file sets above keep both `degraded` already)
    for (key, body) in clashing_objects() {
        put(admin, &key, &body).await;
    }
    let go_told = || {
        let logs = Command::new("docker")
            .args(["logs", &both.go_id])
            .output()
            .unwrap();
        let all = [logs.stdout, logs.stderr].concat();
        lost_claim(&String::from_utf8_lossy(&all))
    };
    let rs_told = || lost_claim(&std::fs::read_to_string(&both.log).unwrap_or_default());
    wait_for("go lost claim", String::new, async || go_told().is_some()).await;
    wait_for("semaffore lost claim", String::new, async || {
        rs_told().is_some()
    })
    .await;
    assert_eq!(rs_told(), go_told(), "lost/log");
    let ready = case("lost/readyz", "GET", "/readyz");
    let go = ask(&both.http, &both.go_base, &ready).await;
    let rs = ask(&both.http, &both.rs_base, &ready).await;
    let cats = categories(&go, &rs);
    assert!(
        cats.is_empty(),
        "lost/readyz differs in {cats:?}\ngo: {}\nsemaffore: {}",
        show(&go),
        show(&rs)
    );
    for (key, body) in public_objects() {
        put(admin, &key, &body).await;
    }
    let open = public_corpus().remove(0);
    for (who, base) in both.sides() {
        wait_for(&format!("{who} public flag set"), String::new, async || {
            send(&both.http, base, &open, None)
                .await
                .body
                .starts_with(b"{\"key\":\"open-flag\"")
        })
        .await;
    }
}

/// What the cases of the comparison came to.
struct Tally {
    equal: usize,
    known: usize,
    unexpected: String,
    table: String,
    /// Which entries of [`KNOWN_DIFFERENCES`] matched a case that differs.
    seen: Vec<bool>,
}

impl Tally {
    fn new() -> Self {
        Self {
            equal: 0,
            known: 0,
            unexpected: String::new(),
            table: String::new(),
            seen: vec![false; KNOWN_DIFFERENCES.len()],
        }
    }

    fn record(&mut self, c: &Case, go: &Reply, rs: &Reply) {
        let cats = categories(go, rs);
        let entry = KNOWN_DIFFERENCES
            .iter()
            .position(|(prefixes, _, _)| prefixes.iter().any(|p| c.name.starts_with(p)));
        let detail = format!(
            "case {}\n  go:        {}\n  semaffore: {}\n",
            c.name,
            show(go),
            show(rs)
        );
        match (cats.is_empty(), entry) {
            (true, None) => self.equal = self.equal.saturating_add(1),
            (true, Some(i)) => {
                let _ = writeln!(
                    self.unexpected,
                    "KNOWN DIFFERENCE NOW MATCHES ({}): remove it from the table\n{detail}",
                    KNOWN_DIFFERENCES[i].0[0]
                );
            }
            (false, None) => {
                let _ = writeln!(self.unexpected, "DIFFERS in {cats:?}\n{detail}");
            }
            (false, Some(i)) => {
                self.seen[i] = true;
                if cats == KNOWN_DIFFERENCES[i].1 {
                    self.known = self.known.saturating_add(1);
                    let _ = writeln!(self.table, "KNOWN {cats:?}\n{detail}");
                } else {
                    let _ = writeln!(
                        self.unexpected,
                        "KNOWN DIFFERENCE CHANGED: expected {:?}, got {cats:?}\n{detail}",
                        KNOWN_DIFFERENCES[i].1
                    );
                }
            }
        }
    }

    fn note_unmatched(&mut self) {
        for (i, (prefixes, _, _)) in KNOWN_DIFFERENCES.iter().enumerate() {
            if !self.seen[i] && !prefixes.iter().all(|p| p.starts_with("default/")) {
                let _ = writeln!(
                    self.unexpected,
                    "known difference {prefixes:?} matched no differing case"
                );
            }
        }
    }

    /// Print the known differences; an unexpected one fails the test.
    fn conclude(self, cases: usize, log: &std::path::Path) {
        let Self {
            equal,
            known,
            unexpected,
            table,
            ..
        } = self;
        println!("{table}");
        println!("differential: {cases} cases, {equal} equal, {known} known differences");
        if !unexpected.is_empty() {
            let relay_log = std::fs::read_to_string(log).unwrap_or_default();
            let tail: Vec<&str> = relay_log.lines().rev().take(10).collect();
            panic!("{unexpected}\nsemaffore log tail: {tail:?}");
        }
    }
}

async fn put(admin: &aws_sdk_s3::Client, key: &str, body: &str) {
    admin
        .put_object()
        .bucket("diff")
        .key(key)
        .body(aws_sdk_s3::primitives::ByteStream::from(
            body.as_bytes().to_vec(),
        ))
        .send()
        .await
        .unwrap();
}

/// The categories that [`KNOWN_DIFFERENCES`] lists for a case.
fn listed(name: &str) -> &'static [&'static str] {
    KNOWN_DIFFERENCES
        .iter()
        .find(|(prefixes, _, _)| prefixes.iter().any(|p| name.starts_with(p)))
        .map_or(&[], |(_, categories, _)| categories)
}

/// With the settings of the routes and streams left out, both relays run over the same file and differ only as
/// [`KNOWN_DIFFERENCES`] lists. The setting forms that semaphore has and this relay removed start the Go relay alone.
#[tokio::test]
async fn both_relays_differ_in_their_defaults_as_accepted() {
    if !image_present(GO_RELAY_IMAGE) {
        assert!(
            std::env::var_os("CI").is_none(),
            "the Go relay image is not pulled in CI: {GO_RELAY_IMAGE}"
        );
        eprintln!("\n*** DIFFERENTIAL TEST SKIPPED: docker pull {GO_RELAY_IMAGE} ***\n");
        return;
    }
    let key = decode(TENANT_B64);
    let ports = [free_port(), free_port()];
    let dir = default_files(ports, "");
    let (_rig, _id, http, bases) = stream_pair(dir.path(), ports).await;
    // (case, method, path, the status of the Go relay, which serves the route)
    for (name, method, path, served) in [
        (
            "default/collector",
            reqwest::Method::POST,
            "/v1/data/collector",
            200,
        ),
        (
            "default/flag-change",
            reqwest::Method::GET,
            "/v1/flag/change",
            200,
        ),
        (
            "default/stream-sse",
            reqwest::Method::GET,
            "/stream/v1/sse/flag/change",
            200,
        ),
        (
            "default/stream-websocket",
            reqwest::Method::GET,
            "/stream/v1/ws/flag/change",
            400,
        ),
    ] {
        let mut statuses = Vec::new();
        for base in &bases {
            let request = http
                .request(method.clone(), format!("{base}{path}"))
                .header("X-API-Key", &key)
                .header("content-type", "application/json")
                .body(if method == reqwest::Method::POST {
                    r#"{"events":[]}"#
                } else {
                    ""
                });
            // the status alone: a stream has no end
            statuses.push(request.send().await.unwrap().status().as_u16());
        }
        assert_eq!(statuses, [served, 404], "{name}");
        assert_eq!(listed(name), ["status"], "{name}");
    }

    // the Go relay is ready on the removed forms; this relay refuses the same file
    let ports = [free_port(), free_port()];
    let old = default_files(
        ports,
        "  streams: {sse: true, websocket: true}\n  ofrepEventStream: {baseUrl: \"https://flags.example.com\"}\n",
    );
    let _pair = stream_pair(old.path(), ports).await;
    let taken = std::fs::read_to_string(old.path().join("go.yaml")).unwrap();
    let refused = semaffore_testhelpers::bootstrap(&taken).expect_err("the removed forms");
    assert_eq!(
        refused.to_string(),
        "server.ofrepEventStream: this key is removed: write server.streams.sse.publicUrl (and inactivityDelaySec beside it), with server.streams.sse.enabled: true\n\
         server.streams.sse: invalid YAML: expected a mapping, the true or false form is removed: write sse: {enabled: true} or {enabled: false}\n\
         server.streams.websocket: invalid YAML: expected a mapping, the true or false form is removed: write websocket: {enabled: true} or {enabled: false}",
        "default/removed-settings"
    );
    assert_eq!(listed("default/removed-settings"), ["start"]);
}

/// A directory with one flag set and a `go.yaml` and `semaffore.yaml` that leave the routes and streams out, at
/// `ports`; `go_extra` ends the `server` block of the Go relay alone.
fn default_files(ports: [u16; 2], go_extra: &str) -> tempfile::TempDir {
    let dir = tempfile::tempdir().unwrap();
    // the Go image runs as a non-root user
    std::fs::set_permissions(
        dir.path(),
        std::os::unix::fs::PermissionsExt::from_mode(0o755),
    )
    .unwrap();
    for folder in ["flagsets", "flags"] {
        std::fs::create_dir(dir.path().join(folder)).unwrap();
        std::fs::set_permissions(
            dir.path().join(folder),
            std::os::unix::fs::PermissionsExt::from_mode(0o755),
        )
        .unwrap();
    }
    replace_file(
        &dir.path().join("flagsets/diff.yaml"),
        &format!(
            "name: diff\napiKeys: [{}]\nflags:\n  - key: flags/main.yaml\n",
            decode(TENANT_B64)
        ),
    );
    replace_file(&dir.path().join("flags/main.yaml"), FLAGS);
    let host = dir.path().display().to_string();
    for (name, root, port, extra) in [
        ("go.yaml", "/cfg", ports[0], go_extra),
        ("semaffore.yaml", host.as_str(), ports[1], ""),
    ] {
        replace_file(
            &dir.path().join(name),
            &format!(
                "version: 2\nconnections:\n  c: {{type: file, path: {root}}}\nflagSets:\n  sources:\n    - {{connection: c, prefix: flagsets/}}\nserver:\n  listeners:\n    - {{name: api, address: \"127.0.0.1:{port}\"}}\n{extra}"
            ),
        );
    }
    dir
}

/// `server.ofrepEventStream.baseUrl` values that the two relays judge differently: (the URL, whether the Go relay is the
/// one that refuses it, note). A listed URL that starts to match fails the row, as in [`KNOWN_DIFFERENCES`].
const KNOWN_URL_DIFFERENCES: &[(&str, bool, &str)] = &[
    (
        "http://h/%zz",
        true,
        "URL validity follows the `url` library (owner's decision): it takes a `%` in a path that starts no escape",
    ),
    (
        "https://:80",
        false,
        "URL validity follows the `url` library (owner's decision): it has no http URL without a host",
    ),
];

/// A refusal with the paths of this relay's stream settings written as semaphore's. The text of the URL that is given
/// while its stream is off is each relay's own, so only its place is compared.
fn in_semaphore_words(line: &str) -> String {
    let line = [
        ("server.streams.sse.enabled:", "server.streams.sse:"),
        (
            "server.streams.websocket.enabled:",
            "server.streams.websocket:",
        ),
        (
            "server.streams.sse.publicUrl:",
            "server.ofrepEventStream.baseUrl:",
        ),
        (
            "server.streams.sse.inactivityDelaySec:",
            "server.ofrepEventStream.inactivityDelaySec:",
        ),
    ]
    .iter()
    .fold(line.to_owned(), |line, (ours, theirs)| {
        line.replace(ours, theirs)
    });
    match line.split_once(": must not be set while") {
        Some((path, _)) => format!("{path}: must not be set while the stream is off"),
        None => line,
    }
}

/// The server blocks of bad stream settings, each as the Go relay reads it and as this relay does: the same settings in
/// its own form.
fn bad_stream_files() -> &'static [(&'static str, &'static str)] {
    &[
        (
            "  streams: {sse: true, maxConnections: -1, reconnectMin: 20s, allowedOrigins: [\"https://a.example.com/\", \"nope\"]}\n  ofrepEventStream: {inactivityDelaySec: -1}\n  collector: {maxEvents: -1}\n  inProcessEvaluation: {maxInlinedSegmentSize: {ids: 0, bytes: 2MiB}, maxInlinedFlagBytes: 5MiB, maxInlinedFlagSetBytes: 65MiB}\n",
            "  streams: {sse: {enabled: true, inactivityDelaySec: -1}, maxConnections: -1, reconnectMin: 20s, allowedOrigins: [\"https://a.example.com/\", \"nope\"]}\n  collector: {maxEvents: -1}\n  inProcessEvaluation: {maxInlinedSegmentSize: {ids: 0, bytes: 2MiB}, maxInlinedFlagBytes: 5MiB, maxInlinedFlagSetBytes: 65MiB}\n",
        ),
        (
            "  streams: {sse: false, websocket: true, maxConnectionsPerKey: -1, maxAnonymousConnections: -1, reconnectMax: 11m}\n  ofrepEventStream: {baseUrl: \"https://flags.example.com\"}\n",
            "  streams: {sse: {enabled: false, publicUrl: \"https://flags.example.com\"}, websocket: {enabled: true}, maxConnectionsPerKey: -1, maxAnonymousConnections: -1, reconnectMax: 11m}\n",
        ),
        (
            "  streams: {sse: true}\n  ofrepEventStream: {baseUrl: \"ftp://flags.example.com\"}\n",
            "  streams: {sse: {enabled: true, publicUrl: \"ftp://flags.example.com\"}}\n",
        ),
        (
            "  streams: {sse: true}\n  ofrepEventStream: {baseUrl: \"https://flags.example.com/?a=b\"}\n",
            "  streams: {sse: {enabled: true, publicUrl: \"https://flags.example.com/?a=b\"}}\n",
        ),
        (
            "  inProcessEvaluation: yes please\n",
            "  inProcessEvaluation: yes please\n",
        ),
        // values that do not read: an unknown key, a repeated key, and several bad values told at once
        (
            "  streams: {zzqqbanana: 1}\n",
            "  streams: {zzqqbanana: 1}\n",
        ),
        (
            "  streams: {sse: true, sse: false}\n",
            "  streams: {sse: {enabled: true}, sse: {enabled: false}}\n",
        ),
        (
            "  streams: {sse: true, ? [a] : 1}\n",
            "  streams: {sse: {enabled: true}, ? [a] : 1}\n",
        ),
        (
            "  streams: {sse: 1, ? [a] : 1}\n",
            "  streams: {sse: {enabled: 1}, ? [a] : 1}\n",
        ),
        (
            "  collector: {banana: 1, maxBodySize: abc}\n  streams:\n    sse: 1\n    maxConnections: a\n    reconnectMin: 5\n    allowedOrigins: [1, ~]\n  inProcessEvaluation: {maxInlinedSegmentSize: {count: 1}}\n",
            "  collector: {banana: 1, maxBodySize: abc}\n  streams:\n    sse: {enabled: 1}\n    maxConnections: a\n    reconnectMin: 5\n    allowedOrigins: [1, ~]\n  inProcessEvaluation: {maxInlinedSegmentSize: {count: 1}}\n",
        ),
        ("  inProcessEvaluation: []\n", "  inProcessEvaluation: []\n"),
        // URLs that both `url.Parse` of Go and the `url` library refuse
        (
            "  streams: {sse: true}\n  ofrepEventStream: {baseUrl: \"http://[::1\"}\n",
            "  streams: {sse: {enabled: true, publicUrl: \"http://[::1\"}}\n",
        ),
        (
            "  streams: {sse: true}\n  ofrepEventStream: {baseUrl: \"http://[x]\"}\n",
            "  streams: {sse: {enabled: true, publicUrl: \"http://[x]\"}}\n",
        ),
        (
            "  streams: {sse: true}\n  ofrepEventStream: {baseUrl: \"http://%zz\"}\n",
            "  streams: {sse: {enabled: true, publicUrl: \"http://%zz\"}}\n",
        ),
    ]
}

/// Unknown keys of these files. The Go relay prints each one (`unknown key: "name"`, the name in the path too, an empty
/// one for a key that is a list); semaffore never prints an unknown key, since a secret can be typed there, and gives
/// its line and column instead. Each pair is the Go line and the one of semaffore.
const KNOWN_NAME_DIFFERENCES: &[(&str, &str)] = &[
    (
        r#"server.streams.zzqqbanana: unknown key: "zzqqbanana""#,
        r#"server.streams.<name on line 8 column 13>: unknown key: "<name on line 8 column 13>""#,
    ),
    (
        r#"server.streams.: unknown key: """#,
        r#"server.streams.<name on line 8 column 37>: unknown key: "<name on line 8 column 37>""#,
    ),
    (
        r#"server.streams.: unknown key: """#,
        r#"server.streams.<name on line 8 column 34>: unknown key: "<name on line 8 column 34>""#,
    ),
    (
        r#"server.collector.banana: unknown key: "banana""#,
        r#"server.collector.<name on line 8 column 15>: unknown key: "<name on line 8 column 15>""#,
    ),
    (
        r#"server.inProcessEvaluation.maxInlinedSegmentSize.count: unknown key: "count""#,
        r#"server.inProcessEvaluation.maxInlinedSegmentSize.<name on line 14 column 49>: unknown key: "<name on line 14 column 49>""#,
    ),
];

/// Take each pair of [`KNOWN_NAME_DIFFERENCES`] that the two refusals have out of both, and mark it as used.
fn take_known_names(go: &mut Vec<String>, ours: &mut Vec<String>, used: &mut [bool]) {
    for (&(theirs, own), used) in KNOWN_NAME_DIFFERENCES.iter().zip(used) {
        let at = (
            go.iter().position(|line| line == theirs),
            ours.iter().position(|line| line == own),
        );
        if let (Some(go_at), Some(ours_at)) = at {
            go.remove(go_at);
            ours.remove(ours_at);
            *used = true;
        }
    }
}

/// Bad settings of streams, in-process evaluation and the collector: the Go relay refuses each file, and semaffore
/// refuses it at the same paths with the same texts.
#[tokio::test]
async fn both_relays_refuse_bad_stream_settings_with_the_same_text() {
    const HEAD: &str = "version: 2\nconnections:\n  c: {type: file, path: /cfg}\nflagSets:\n  sources:\n    - {connection: c, prefix: flagsets/}\nserver:\n";
    if !image_present(GO_RELAY_IMAGE) {
        assert!(
            std::env::var_os("CI").is_none(),
            "the Go relay image is not pulled in CI: {GO_RELAY_IMAGE}"
        );
        eprintln!("DIFFERENTIAL TEST SKIPPED: {GO_RELAY_IMAGE} is not present");
        return;
    }
    // the delay makes both relays refuse the file of a URL that only one of them refuses, so both list their faults
    let differing = KNOWN_URL_DIFFERENCES.iter().map(|&(url, go_refuses, _)| {
        let server = format!(
            "  streams: {{sse: true}}\n  ofrepEventStream: {{inactivityDelaySec: -1, baseUrl: \"{url}\"}}\n"
        );
        let ours = format!(
            "  streams: {{sse: {{enabled: true, inactivityDelaySec: -1, publicUrl: \"{url}\"}}}}\n"
        );
        (server, ours, Some(go_refuses))
    });
    let files = bad_stream_files()
        .iter()
        .map(|&(server, ours)| (server.to_owned(), ours.to_owned(), None));
    let mut used = vec![false; KNOWN_NAME_DIFFERENCES.len()];
    for (server, ours, only_go) in files.chain(differing) {
        let text = format!("{HEAD}{server}");
        let dir = tempfile::tempdir().unwrap();
        // the Go image runs as a non-root user: it must be able to read the file
        std::fs::set_permissions(
            dir.path(),
            std::os::unix::fs::PermissionsExt::from_mode(0o755),
        )
        .unwrap();
        std::fs::write(dir.path().join("bootstrap.yaml"), &text).unwrap();
        let mut rig = Rig::default();
        let id = docker(&[
            "run",
            "--label",
            &semaffore_testhelpers::containers::owned(),
            "-d",
            "-v",
            &format!("{}:/cfg:ro", dir.path().display()),
            GO_RELAY_IMAGE,
            "--config",
            "/cfg/bootstrap.yaml",
        ]);
        assert!(!id.is_empty(), "the Go relay container did not start");
        rig.containers.push(id.clone());
        let stopped = || async { docker(&["inspect", "-f", "{{.State.Running}}", &id]) == "false" };
        wait_for("the refusal of the Go relay", || server.clone(), stopped).await;
        let out = Command::new("docker").args(["logs", &id]).output().unwrap();
        let log = [out.stdout, out.stderr].concat();
        let go = String::from_utf8_lossy(&log)
            .lines()
            .filter_map(|line| serde_json::from_str::<Value>(line).ok())
            .find_map(|line| line["error"].as_str().map(str::to_owned))
            .unwrap_or_else(|| panic!("the Go relay gave no error for {server}"));
        // semaphore adds the line and the class of the error, which are not part of the text
        let mut go: Vec<String> = go
            .lines()
            .map(|line| {
                let (path, rest) = line.split_once(" (line ").unwrap_or((line, ""));
                let told = rest.split_once("): ").map_or("", |(_, told)| told);
                let reason = told.strip_prefix("invalid value: ").unwrap_or(told);
                format!("{path}: {reason}")
            })
            .collect();
        let refused = semaffore_testhelpers::bootstrap(&format!("{HEAD}{ours}")).expect_err(&ours);
        // the log of the Go relay hides what looks like a URL, also in this fixed text
        let mut ours: Vec<String> = refused
            .to_string()
            .lines()
            .map(|line| {
                // a reading fault has the relay's own frame: `yaml:` and the place, which are not part of the text
                let line = line.strip_prefix("yaml: ").unwrap_or(line);
                let line = line.split_once(" at line ").map_or(line, |(line, _)| line);
                in_semaphore_words(&line.replace("scheme://host[:port", "[REDACTED]"))
            })
            .collect();
        if let Some(go_refuses) = only_go {
            let side = if go_refuses { &mut go } else { &mut ours };
            let at = side
                .iter()
                .position(|line| {
                    line == "server.ofrepEventStream.baseUrl: expected an http or https URL"
                })
                .unwrap_or_else(|| panic!("no refusal of the URL where one is listed: {server}"));
            side.remove(at);
        }
        let mut go: Vec<String> = go.iter().map(|line| in_semaphore_words(line)).collect();
        go.sort_unstable();
        ours.sort_unstable();
        take_known_names(&mut go, &mut ours, &mut used);
        assert_eq!(ours, go, "{server}");
    }
    // a pair whose lines are not told any more is taken off the list
    let unused: Vec<_> = KNOWN_NAME_DIFFERENCES
        .iter()
        .zip(&used)
        .filter(|(_, used)| !**used)
        .collect();
    assert!(unused.is_empty(), "no refusal has these lines: {unused:?}");
}

/// How the first read of the `flags` block goes: the two ways a relay with that block alone ends ready, `degraded`.
#[derive(Clone, Copy)]
enum BlockRead {
    /// Nothing listens at the store: the first listing fails at once.
    Refused,
    /// The store takes the connection and never answers, until the start bound.
    Silent,
}

/// One bootstrap file with the `flags` block alone for each relay, `go.yaml` and `semaffore.yaml`: they differ in the
/// ports of their `ports` (api, ops).
fn write_block_only(dir: &std::path::Path, start: &str, store_port: u16, ports: [(u16, u16); 2]) {
    for (name, (api, ops)) in ["go.yaml", "semaffore.yaml"].iter().zip(ports) {
        let text = format!(
            "version: 2\n{start}connections:\n  s: {{type: s3, region: us-east-1, endpoint: \"http://127.0.0.1:{store_port}\", pathStyle: true, bucket: diff, credentials: {{type: static, accessKeyId: {{fromEnvB64: DIFF_AK}}, secretAccessKey: {{fromEnvB64: DIFF_SK}}}}}}\nflags: {{sources: [{{connection: s, key: flags.yaml}}]}}\nserver:\n  listeners:\n    - {{name: api, address: \"127.0.0.1:{api}\"}}\n    - {{name: ops, role: ops, address: \"127.0.0.1:{ops}\"}}\n"
        );
        let file = dir.join(name);
        std::fs::write(&file, text).unwrap();
        std::fs::set_permissions(&file, std::os::unix::fs::PermissionsExt::from_mode(0o644))
            .unwrap();
    }
}

/// What `/info` says once the start bound passed, which a wait for it looks for.
#[derive(Clone, Copy)]
enum Bound {
    /// The relay says `startTimedOut`.
    Said,
    /// The read that the bound cut is named. semaphore says `startTimedOut` only when its timer comes before the pass
    /// that the same deadline ended (`Consumer.expire` returns once that pass made the relay ready), so it may never.
    Cut,
}

/// Is the relay ready, and with a `bound` does `/info` show that it passed? At that bound a relay can answer ready
/// before `/info` says so. `seen` keeps the answers, for the message of a wait that fails.
async fn block_only_ready(
    http: &reqwest::Client,
    url: &str,
    ops: u16,
    bound: Option<Bound>,
    seen: &std::sync::Mutex<String>,
) -> bool {
    let answer = async |url: &str| match http.get(url).send().await {
        Ok(r) => (r.status().is_success(), r.status().as_u16(), r.text().await),
        Err(e) => (false, 0, Err(e)),
    };
    let ready = answer(url).await;
    *seen.lock().unwrap() = format!("/readyz: {} {:?}", ready.1, ready.2);
    if !ready.0 {
        return false;
    }
    let Some(bound) = bound else {
        return true;
    };
    let info = answer(&format!("http://127.0.0.1:{ops}/info")).await;
    let info = info.2.unwrap_or_default();
    let info: Value = serde_json::from_str(&info).unwrap_or_default();
    let sources = &info["config"]["flagSources"];
    let said = seen.lock().unwrap().clone();
    *seen.lock().unwrap() = format!("{said} /info flagSources: {sources}");
    match bound {
        Bound::Said => sources["startTimedOut"] == true,
        Bound::Cut => sources["invalid"][0]["reason"]
            .as_str()
            .is_some_and(|reason| reason.ends_with(semaffore_core::START_CUT)),
    }
}

/// What both relays say of one run: the `/readyz` status and body, and the `/info` fields an operator reads.
async fn block_only_answers(read: BlockRead) -> [(u16, String, Value); 2] {
    // never accepted: the handshake ends in the backlog, and no request gets an answer
    let silent = std::net::TcpListener::bind("127.0.0.1:0").unwrap();
    let (store_port, start) = match read {
        BlockRead::Refused => (free_port(), ""),
        BlockRead::Silent => (silent.local_addr().unwrap().port(), "startTimeout: 4s\n"),
    };
    let dir = tempfile::tempdir().unwrap();
    // the Go image runs as a non-root user: it must be able to read the file
    std::fs::set_permissions(
        dir.path(),
        std::os::unix::fs::PermissionsExt::from_mode(0o755),
    )
    .unwrap();
    let ports = [(free_port(), free_port()), (free_port(), free_port())];
    write_block_only(dir.path(), start, store_port, ports);
    let mut rig = Rig::default();
    let id = docker(&[
        "run",
        "--label",
        &semaffore_testhelpers::containers::owned(),
        "-d",
        "--network",
        "host",
        "-e",
        &format!("DIFF_AK={WORD_B64}"),
        "-e",
        &format!("DIFF_SK={WORD_B64}"),
        "-v",
        &format!("{}:/cfg:ro", dir.path().display()),
        GO_RELAY_IMAGE,
        "--config",
        "/cfg/go.yaml",
    ]);
    assert!(!id.is_empty(), "the Go relay container did not start");
    rig.containers.push(id.clone());
    let log = std::fs::File::create(dir.path().join("semaffore.log")).unwrap();
    rig.child = Some(
        Command::new(env!("CARGO_BIN_EXE_semaffore"))
            .env("SEMAPHORE_CONFIG", dir.path().join("semaffore.yaml"))
            .env("DIFF_AK", WORD_B64)
            .env("DIFF_SK", WORD_B64)
            .stdout(Stdio::from(log.try_clone().unwrap()))
            .stderr(Stdio::from(log))
            .spawn()
            .unwrap(),
    );
    let http = reqwest::Client::builder()
        .timeout(Duration::from_secs(10))
        .build()
        .unwrap();
    let mut answers = Vec::new();
    for (who, (api, ops)) in ["go", "semaffore"].into_iter().zip(ports) {
        let url = format!("http://127.0.0.1:{api}/readyz");
        let seen = std::sync::Mutex::new(String::new());
        let diag = || {
            let out = Command::new("docker").args(["logs", &id]).output().unwrap();
            format!(
                "last answers: {}\ngo: {}{}\nsemaffore: {}",
                seen.lock().unwrap(),
                String::from_utf8_lossy(&out.stdout),
                String::from_utf8_lossy(&out.stderr),
                std::fs::read_to_string(dir.path().join("semaffore.log")).unwrap_or_default()
            )
        };
        let bound = matches!(read, BlockRead::Silent).then_some(if who == "go" {
            Bound::Cut
        } else {
            Bound::Said
        });
        wait_for(&format!("{who} relay /readyz"), diag, async || {
            block_only_ready(&http, &url, ops, bound, &seen).await
        })
        .await;
        let ready = http.get(&url).send().await.unwrap();
        let status = ready.status().as_u16();
        let body = ready.text().await.unwrap();
        let info = http
            .get(format!("http://127.0.0.1:{ops}/info"))
            .send()
            .await
            .unwrap()
            .text()
            .await
            .unwrap();
        let info: Value = serde_json::from_str(&info).unwrap();
        let sources = &info["config"]["flagSources"];
        answers.push((
            status,
            body,
            serde_json::json!({
                "startTimedOut": sources["startTimedOut"],
                "restoredUnconfirmed": sources["restoredUnconfirmed"],
                "waitingFor": sources["waitingFor"],
                "invalidCount": sources["invalidCount"],
                "flags": sources["flags"],
            }),
        ));
    }
    answers.try_into().unwrap()
}

/// Takes `startTimedOut` out of what `/info` says of the flag sources. A relay says `true` or leaves it out (semaphore:
/// `omitzero`); anything else is no answer of a relay.
fn said_timed_out(sources: &mut Value) -> bool {
    match sources.as_object_mut().unwrap().remove("startTimedOut") {
        // `block_only_answers` writes null for a field that `/info` left out
        None | Some(Value::Null) => false,
        Some(Value::Bool(true)) => true,
        Some(other) => panic!("startTimedOut: {other}"),
    }
}

#[test]
#[should_panic(expected = "startTimedOut: false")]
fn a_start_timed_out_that_no_relay_writes_is_refused() {
    said_timed_out(&mut serde_json::json!({"startTimedOut": false}));
}

/// A relay with a `flags` block alone whose first read fails, or never answers: both relays are ready, `degraded`, and
/// say the same of it on `/info`. Not compared, all older than the rule and no part of it: the name and reason of the
/// `invalid` entry of a failed listing (semaphore names the section of the bootstrap file, semaffore the flag set), and
/// the pass counts and `lastError`, which semaphore takes from the read it cuts at the start bound while semaffore
/// leaves that read running.
#[tokio::test]
async fn both_relays_are_ready_degraded_with_a_flags_block_that_cannot_be_read() {
    if !image_present(GO_RELAY_IMAGE) {
        assert!(
            std::env::var_os("CI").is_none(),
            "the Go relay image is not pulled in CI: {GO_RELAY_IMAGE}"
        );
        eprintln!("DIFFERENTIAL TEST SKIPPED: {GO_RELAY_IMAGE} is not present");
        return;
    }
    for (name, read, timed_out) in [
        ("the first listing fails", BlockRead::Refused, false),
        ("the read never answers", BlockRead::Silent, true),
    ] {
        let [mut go, mut semaffore] = block_only_answers(read).await;
        // semaphore may leave it out, see `Bound::Cut`
        let [theirs, ours] = [&mut go, &mut semaffore].map(|answer| said_timed_out(&mut answer.2));
        assert_eq!(ours, timed_out, "{name}");
        assert!(timed_out || !theirs, "{name}");
        assert_eq!(semaffore, go, "{name}");
        assert_eq!(go.0, 200, "{name}");
        assert_eq!(go.1, r#"{"state":"degraded","ready":true}"#, "{name}");
        assert_eq!(go.2["invalidCount"], 1, "{name}");
    }
}

/// The blocks of an event stream as they arrive, each ended by an empty line.
struct Blocks {
    response: reqwest::Response,
    held: String,
}

impl Blocks {
    /// The next block; the wait is for the block itself, up to a far bound.
    async fn next(&mut self, what: &str) -> String {
        let read = async {
            loop {
                if let Some(end) = self.held.find("\n\n") {
                    let rest = self.held.split_off(end.saturating_add(2));
                    return Some(std::mem::replace(&mut self.held, rest));
                }
                let chunk = self.response.chunk().await.ok()??;
                self.held.push_str(&String::from_utf8_lossy(&chunk));
            }
        };
        tokio::time::timeout(Duration::from_secs(90), read)
            .await
            .unwrap_or_else(|_| panic!("{what}: no block"))
            .unwrap_or_else(|| panic!("{what}: the stream ended"))
    }

    /// The next block that is no heartbeat.
    async fn next_event(&mut self, what: &str) -> String {
        first_event(what, async || self.next(what).await).await
    }
}

/// The first block of `next` that is no heartbeat. The bound is on the whole wait: heartbeats do not renew it.
async fn first_event(what: &str, mut next: impl AsyncFnMut() -> String) -> String {
    let event = async {
        loop {
            let block = next().await;
            if block != HEARTBEAT {
                return block;
            }
        }
    };
    tokio::time::timeout(Duration::from_secs(90), event)
        .await
        .unwrap_or_else(|_| panic!("{what}: heartbeats alone"))
}

/// On the paused clock: the heartbeats come every 30 s of it and never end.
#[tokio::test(start_paused = true)]
#[should_panic(expected = "quiet stream: heartbeats alone")]
async fn a_stream_of_heartbeats_alone_ends_the_wait_for_an_event() {
    let mut beats = tokio::time::interval(Duration::from_secs(30));
    let endless = first_event("quiet stream", async || {
        beats.tick().await;
        HEARTBEAT.to_owned()
    });
    tokio::time::timeout(Duration::from_secs(3600), endless)
        .await
        .expect("the wait has no bound");
}

/// The block that keeps a quiet stream open.
const HEARTBEAT: &str = ": heartbeat\n\n";

/// Whether the stream ends with nothing more on it, up to a far bound.
async fn ends(mut blocks: Blocks) -> bool {
    let rest = async { while let Ok(Some(_)) = blocks.response.chunk().await {} };
    tokio::time::timeout(Duration::from_secs(60), rest)
        .await
        .is_ok()
}

/// The headers of an answer that a client of the stream acts on.
fn stream_headers(response: &reqwest::Response) -> Vec<(&'static str, Vec<String>)> {
    [
        "content-type",
        "cache-control",
        "vary",
        "x-content-type-options",
        "retry-after",
    ]
    .into_iter()
    .map(|name| {
        let values = response.headers().get_all(name).iter();
        let values = values.map(|v| String::from_utf8_lossy(v.as_bytes()).into_owned());
        (name, values.collect())
    })
    .collect()
}

/// Put a file in place in one step, readable by the user of the Go image.
fn replace_file(path: &std::path::Path, text: &str) {
    let next = path.with_extension("next");
    std::fs::write(&next, text).unwrap();
    std::fs::set_permissions(&next, std::os::unix::fs::PermissionsExt::from_mode(0o644)).unwrap();
    std::fs::rename(next, path).unwrap();
}

/// The next event of the stream of each relay, the same on both: its id.
async fn sse_alike(streams: &mut [Blocks], what: &str) -> String {
    let [go, ours] = [
        streams[0].next_event(what).await,
        streams[1].next_event(what).await,
    ];
    assert_eq!(ours, go, "{what}");
    assert!(go.contains("refetchEvaluation"), "{what}: {go}");
    go.lines()
        .find_map(|line| line.strip_prefix("id: "))
        .unwrap()
        .to_owned()
}

/// The next message of each socket, the same from both relays.
async fn sockets_alike(sockets: &mut [WebSocket], what: &str) {
    sockets_told(sockets, what, "f").await;
}

/// The next message of each socket, the same from both relays, and about `flag`.
async fn sockets_told(sockets: &mut [WebSocket], what: &str, flag: &str) {
    let mut told = Vec::new();
    for socket in sockets {
        told.push(web_socket_text(socket, what).await);
    }
    assert_eq!(told[1], told[0], "{what}");
    assert!(
        told[0].contains(&format!("\"{flag}\"")),
        "{what}: {}",
        told[0]
    );
}

/// Both relays over one folder of files: the frames of the SSE stream for a change and for a scheduled date, the
/// catch-up, the refusals, the heartbeat and `eventStreams` of a bulk answer, byte for byte.
#[tokio::test]
async fn both_relays_stream_changes_alike() {
    stream_changes_alike(false).await;
}

/// How far ahead the scheduled step of a comparison lies: the limit for both relays to load the file that holds it.
const SCHEDULE_LEAD_SECS: i64 = 30;

/// The same with in-process evaluation on: a WebSocket message holds the definitions, in the form such a client gets
/// them, also of a flag with a segment and of one with a number that it would read wrongly.
#[tokio::test]
async fn both_relays_stream_definitions_alike() {
    stream_changes_alike(true).await;
}

/// A Valkey server whose snapshot segment `snap` the Go SDK writes.
struct Audience {
    // held for its container
    _rig: Rig,
    port: u16,
    writer: SdkWriter,
}

impl Audience {
    async fn start() -> Self {
        let mut rig = Rig::default();
        let port = free_port();
        let id = docker(&[
            "run",
            "--label",
            &semaffore_testhelpers::containers::owned(),
            "--rm",
            "-d",
            "--network",
            "host",
            VALKEY_IMAGE,
            "valkey-server",
            "--bind",
            "127.0.0.1",
            "--port",
            &port.to_string(),
        ]);
        assert!(!id.is_empty(), "no valkey container");
        rig.containers.push(id.clone());
        let audience = Self {
            _rig: rig,
            port,
            writer: SdkWriter::build(),
        };
        // the client of the writer connects once the server answers
        wait_for("valkey", String::new, async || {
            docker(&["exec", &id, "valkey-cli", "-p", &port.to_string(), "PING"]) == "PONG"
        })
        .await;
        audience.put(&["alice"]);
        audience
    }

    fn put(&self, members: &[&str]) {
        let step = serde_json::json!(
            {"op": "set", "segment": "snap", "mode": "snapshot", "members": members}
        );
        assert_eq!(self.writer.run(self.port, &[step]).len(), 1, "one answer");
    }
}

/// The Go relay in its container and semaffore, both ready, over the `go.yaml` and `semaffore.yaml` of `dir`, at
/// `ports`: the processes, the container of the Go relay, a client and the two base URLs.
async fn stream_pair(
    dir: &std::path::Path,
    ports: [u16; 2],
) -> (Rig, String, reqwest::Client, [String; 2]) {
    let mut rig = Rig::default();
    let id = docker(&[
        "run",
        "--label",
        &semaffore_testhelpers::containers::owned(),
        "-d",
        "--network",
        "host",
        "-v",
        &format!("{}:/cfg:ro", dir.display()),
        GO_RELAY_IMAGE,
        "--config",
        "/cfg/go.yaml",
    ]);
    assert!(!id.is_empty(), "the Go relay container did not start");
    rig.containers.push(id.clone());
    let log = std::fs::File::create(dir.join("semaffore.log")).unwrap();
    rig.child = Some(
        Command::new(env!("CARGO_BIN_EXE_semaffore"))
            .env("SEMAPHORE_CONFIG", dir.join("semaffore.yaml"))
            .stdout(Stdio::from(log.try_clone().unwrap()))
            .stderr(Stdio::from(log))
            .spawn()
            .unwrap(),
    );
    let http = reqwest::Client::new();
    let bases = ports.map(|port| format!("http://127.0.0.1:{port}"));
    for base in &bases {
        let seen = std::sync::Mutex::new(String::new());
        let diag = || {
            let out = Command::new("docker").args(["logs", &id]).output().unwrap();
            format!(
                "last answers: {}\ngo: {}{}\nsemaffore: {}",
                seen.lock().unwrap(),
                String::from_utf8_lossy(&out.stdout),
                String::from_utf8_lossy(&out.stderr),
                std::fs::read_to_string(dir.join("semaffore.log")).unwrap_or_default()
            )
        };
        wait_for(&format!("{base}/readyz"), diag, async || {
            let ready = http.get(format!("{base}/readyz")).send().await;
            ready.is_ok_and(|r| r.status().is_success())
        })
        .await;
    }
    (rig, id, http, bases)
}

/// What a stream still gets until it ends, its heartbeats left out.
async fn rest_of(mut blocks: Blocks, what: &str) -> String {
    let read = async {
        while let Ok(Some(chunk)) = blocks.response.chunk().await {
            blocks.held.push_str(&String::from_utf8_lossy(&chunk));
        }
        blocks.held.replace(": heartbeat\n\n", "")
    };
    tokio::time::timeout(Duration::from_secs(90), read)
        .await
        .unwrap_or_else(|_| panic!("{what}: the stream stays open"))
}

/// The messages a socket still gets until the relay closes it, and the code it closes it with.
///
/// The relays ping every second and drop the connection right after their close frame. A client that reads late answers
/// the pings it finds to a connection that is gone, and that write fails ahead of the close frame it has already
/// received. So nothing is answered here: the bytes are read until the relay closes the connection, then decoded.
async fn rest_of_socket(mut socket: WebSocket, what: &str) -> (Vec<String>, Option<u16>) {
    use futures_util::StreamExt as _;
    use tokio::io::AsyncReadExt as _;
    use tokio_tungstenite::WebSocketStream;
    use tokio_tungstenite::tungstenite::Message;
    use tokio_tungstenite::tungstenite::protocol::Role;
    let read = async {
        let mut sent = Vec::new();
        // a reset leaves what arrived before it in `sent`
        let _ = socket.get_mut().read_to_end(&mut sent).await;
        let replay = tokio::io::join(std::io::Cursor::new(sent), tokio::io::sink());
        let mut replay = WebSocketStream::from_raw_socket(replay, Role::Client, None).await;
        let mut texts = Vec::new();
        loop {
            match replay.next().await {
                Some(Ok(Message::Text(text))) => texts.push(text.to_string()),
                Some(Ok(Message::Close(frame))) => {
                    return (texts, frame.map(|frame| u16::from(frame.code)));
                }
                Some(Ok(_)) => {}
                _ => return (texts, None),
            }
        }
    };
    tokio::time::timeout(Duration::from_secs(90), read)
        .await
        .unwrap_or_else(|_| panic!("{what}: the socket stays open"))
}

/// The request for the SSE stream of `key`, with no key for a public flag set.
fn subscription(http: &reqwest::Client, base: &str, key: &str) -> reqwest::RequestBuilder {
    let request = http.get(format!("{base}/stream/v1/sse/flag/change"));
    if key.is_empty() {
        request
    } else {
        request.header("X-API-Key", key)
    }
}

/// An SSE stream, past its first two blocks, and a socket of each relay.
async fn subscribed(
    http: &reqwest::Client,
    (bases, ports): (&[String; 2], [u16; 2]),
    key: &str,
    what: &str,
) -> (Vec<Blocks>, Vec<WebSocket>) {
    let mut streams = Vec::new();
    let mut sockets = Vec::new();
    for (base, port) in bases.iter().zip(ports) {
        let answer = subscription(http, base, key).send().await.unwrap();
        assert!(answer.status().is_success(), "{what}: {}", answer.status());
        let mut blocks = Blocks {
            response: answer,
            held: String::new(),
        };
        blocks.next(what).await;
        blocks.next(what).await;
        streams.push(blocks);
        sockets.push(web_socket(port, key, None).await.expect("connected"));
    }
    (streams, sockets)
}

/// Both relays over one folder: a removed key, a removed flag set and a withdrawn public set end the streams they held,
/// with the same bytes on both, and a socket is closed with the code of a relay that goes away.
#[tokio::test]
async fn both_relays_end_the_streams_of_what_is_withdrawn_alike() {
    if !image_present(GO_RELAY_IMAGE) {
        assert!(
            std::env::var_os("CI").is_none(),
            "the Go relay image is not pulled in CI: {GO_RELAY_IMAGE}"
        );
        eprintln!("DIFFERENTIAL TEST SKIPPED: {GO_RELAY_IMAGE} is not present");
        return;
    }
    let [tenant, second, third] = [TENANT_B64, SECOND_B64, THIRD_B64].map(decode);
    let dir = tempfile::tempdir().unwrap();
    let readable: std::fs::Permissions = std::os::unix::fs::PermissionsExt::from_mode(0o755);
    for folder in ["", "flagsets", "flags"] {
        let folder = dir.path().join(folder);
        std::fs::create_dir_all(&folder).unwrap();
        std::fs::set_permissions(&folder, readable.clone()).unwrap();
    }
    replace_file(
        &dir.path().join("flags/main.yaml"),
        "f:\n  variations: {a: 1, b: 2}\n  defaultRule: {variation: a}\n",
    );
    let set = |name: &str, keys: &str| {
        replace_file(
            &dir.path().join(format!("flagsets/{name}.yaml")),
            &format!("name: {name}\n{keys}flags:\n  - key: flags/main.yaml\n"),
        );
    };
    set("diff", &format!("apiKeys: [{tenant}, {second}]\n"));
    set("gone", &format!("apiKeys: [{third}]\n"));
    set("open", "public: true\n");
    let ports = [free_port(), free_port()];
    let host = dir.path().display().to_string();
    for (name, root, port, switches) in [
        ("go.yaml", "/cfg", ports[0], "sse: true, websocket: true"),
        (
            "semaffore.yaml",
            host.as_str(),
            ports[1],
            "sse: {enabled: true}, websocket: {enabled: true}",
        ),
    ] {
        replace_file(
            &dir.path().join(name),
            &format!(
                "version: 2\nconnections:\n  c: {{type: file, path: {root}}}\nflagSets:\n  pollInterval: 1s\n  jitter: 0\n  sources:\n    - {{connection: c, prefix: flagsets/}}\nserver:\n  versionHeader: false\n  streams: {{{switches}, reconnectMin: 2s, reconnectMax: 2s}}\n  listeners:\n    - {{name: api, address: \"127.0.0.1:{port}\"}}\n"
            ),
        );
    }
    let (_rig, _id, http, bases) = stream_pair(dir.path(), ports).await;
    for (what, key) in [
        ("removed key", second.as_str()),
        ("removed flag set", third.as_str()),
        ("withdrawn public set", ""),
    ] {
        let mut attempt = 1;
        loop {
            let (streams, sockets) = subscribed(&http, (&bases, ports), key, what).await;
            match what {
                "removed key" => set("diff", &format!("apiKeys: [{tenant}]\n")),
                "removed flag set" => {
                    std::fs::remove_file(dir.path().join("flagsets/gone.yaml")).unwrap();
                }
                _ => set("open", &format!("apiKeys: [{third}]\n")),
            }
            let mut told = Vec::new();
            for (blocks, socket) in streams.into_iter().zip(sockets) {
                told.push((
                    rest_of(blocks, what).await,
                    rest_of_socket(socket, what).await,
                ));
            }
            let [(go_events, (go_texts, go_code)), (events, (texts, code))] = &told[..] else {
                panic!("{what}: two relays");
            };
            assert_eq!((events, texts), (go_events, go_texts), "{what}");
            assert_eq!(*code, Some(1001), "{what}: the close code");
            // semaphore `threadSafeConn.Close` sends the close frame only when no write is in progress, and it pings
            // every second: a Go socket that met a ping ends with no code, and the withdrawal is made once more
            if go_code.is_some() || attempt == CLOSE_ATTEMPTS {
                assert_eq!(code, go_code, "{what}: the close code");
                break;
            }
            attempt += 1;
            match what {
                "removed key" => set("diff", &format!("apiKeys: [{tenant}, {second}]\n")),
                "removed flag set" => set("gone", &format!("apiKeys: [{third}]\n")),
                _ => set("open", "public: true\n"),
            }
            for base in &bases {
                wait_for(
                    &format!("{what}: again at {base}"),
                    String::new,
                    async || {
                        let answer = subscription(&http, base, key).send().await;
                        answer.is_ok_and(|answer| answer.status().is_success())
                    },
                )
                .await;
            }
        }
    }
}

/// How often a withdrawal is made until the Go relay has sent its close frame.
const CLOSE_ATTEMPTS: u32 = 5;

async fn stream_changes_alike(in_process: bool) {
    if skipped_without_the_go_image() {
        return;
    }
    let tenant = decode(TENANT_B64);
    let dir = stream_folder();
    let flags = dir.path().join("flags/main.yaml");
    let (ports, audience) = stream_files(dir.path(), &tenant, in_process).await;
    let (mut rig, id, http, bases) = stream_pair(dir.path(), ports).await;

    let (mut streams, mut sockets) = subscribe_alike(&http, &bases, ports, &tenant).await;
    let last_id = change_and_date_alike(
        &flags,
        &other_flags(in_process, 2),
        &mut streams,
        &mut sockets,
    )
    .await;
    catch_up_alike(&http, &bases, &tenant, &last_id).await;
    // other members of the snapshot segment are a change on both (semaphore `SnapshotChanged`)
    if let Some(audience) = &audience {
        members_alike(audience, &mut streams, &mut sockets).await;
    }
    bulk_alike(&http, &bases, &tenant).await;
    heartbeat_alike(&mut streams).await;
    stop_ends_both(&mut rig, &id, streams).await;
}

/// Whether the image of the Go relay is not there, which fails the test in CI.
fn skipped_without_the_go_image() -> bool {
    if image_present(GO_RELAY_IMAGE) {
        return false;
    }
    assert!(
        std::env::var_os("CI").is_none(),
        "the Go relay image is not pulled in CI: {GO_RELAY_IMAGE}"
    );
    eprintln!("DIFFERENTIAL TEST SKIPPED: {GO_RELAY_IMAGE} is not present");
    true
}

/// The stream and the WebSocket of each relay; both refuse and open alike.
async fn subscribe_alike(
    http: &reqwest::Client,
    bases: &[String; 2],
    ports: [u16; 2],
    tenant: &str,
) -> (Vec<Blocks>, Vec<WebSocket>) {
    refusals_alike(http, bases).await;
    let streams = open_alike(http, bases, tenant).await;
    let sockets = connect_alike(ports, tenant).await;
    (streams, sockets)
}

/// The files of both relays in `dir`: their ports, and the Valkey server of the snapshot segment.
async fn stream_files(
    dir: &std::path::Path,
    tenant: &str,
    in_process: bool,
) -> ([u16; 2], Option<Audience>) {
    let flags = dir.join("flags/main.yaml");
    replace_file(&flags, STREAM_FLAG);
    // with in-process evaluation on, also a snapshot segment, whose members a Valkey server holds
    let audience = if in_process {
        Some(Audience::start().await)
    } else {
        None
    };
    write_stream_set(dir, tenant, in_process);
    replace_file(
        &flags,
        &format!("{STREAM_FLAG}{}", other_flags(in_process, 1)),
    );
    let ports = [free_port(), free_port()];
    write_stream_bootstraps(dir, ports, audience.as_ref(), in_process);
    (ports, audience)
}

/// The flag that both relays stream changes of.
const STREAM_FLAG: &str = "f:\n  variations: {a: 1, b: 2}\n  defaultRule: {variation: a}\n";

/// A folder of files that the user of the Go image can read.
fn stream_folder() -> tempfile::TempDir {
    let dir = tempfile::tempdir().unwrap();
    let readable: std::fs::Permissions = std::os::unix::fs::PermissionsExt::from_mode(0o755);
    for folder in ["", "flagsets", "flags"] {
        let folder = dir.path().join(folder);
        std::fs::create_dir_all(&folder).unwrap();
        std::fs::set_permissions(&folder, readable.clone()).unwrap();
    }
    dir
}

/// The flag set `diff` of `tenant` in `dir`, with its segments.
fn write_stream_set(dir: &std::path::Path, tenant: &str, in_process: bool) {
    let snapshot = if in_process {
        "  - {name: snap, connection: audiences, mode: snapshot}\n"
    } else {
        ""
    };
    replace_file(
        &dir.join("flags/segments.yaml"),
        &format!(
            "apiVersion: semaphore/v1\nkind: Segments\nsegments:\n  - {{name: beta, members: [u1, u2]}}\n{snapshot}"
        ),
    );
    replace_file(
        &dir.join("flagsets/diff.yaml"),
        &format!(
            "name: diff\napiKeys: [{tenant}]\nflags:\n  - key: flags/main.yaml\nsegments:\n  - key: flags/segments.yaml\n"
        ),
    );
}

/// A flag with a segment and one with a number of more than 32 bits, which change with each step of the comparison.
fn other_flags(in_process: bool, value: u8) -> String {
    if !in_process {
        return String::new();
    }
    format!(
        "z:\n  variations: {{a: 1, b: 2}}\n  targeting:\n    - query: targetingKey in segment(\"snap\")\n      variation: b\n  defaultRule: {{variation: a}}\ns:\n  variations: {{a: {value}, b: 2}}\n  targeting:\n    - query: targetingKey in segment(\"beta\")\n      variation: b\n  defaultRule: {{variation: a}}\nw:\n  variations: {{a: 500000000{value}}}\n  defaultRule: {{variation: a}}\n"
    )
}

/// `go.yaml` and `semaffore.yaml` in `dir`, at `ports`.
fn write_stream_bootstraps(
    dir: &std::path::Path,
    ports: [u16; 2],
    audience: Option<&Audience>,
    in_process: bool,
) {
    let audiences = audience.map_or_else(String::new, |audience| {
        let port = audience.port;
        format!("  audiences: {{type: valkey, addresses: [\"127.0.0.1:{port}\"]}}\n")
    });
    let extra = if in_process {
        "  inProcessEvaluation: true\n"
    } else {
        ""
    };
    let host = dir.display().to_string();
    for (name, root, port, streaming) in [
        (
            "go.yaml",
            "/cfg",
            ports[0],
            "  streams: {sse: true, websocket: true, reconnectMin: 2s, reconnectMax: 2s}\n  ofrepEventStream: {baseUrl: \"https://flags.example.com\", inactivityDelaySec: 9}\n",
        ),
        (
            "semaffore.yaml",
            host.as_str(),
            ports[1],
            "  streams: {sse: {enabled: true, publicUrl: \"https://flags.example.com\", inactivityDelaySec: 9}, websocket: {enabled: true}, reconnectMin: 2s, reconnectMax: 2s}\n",
        ),
    ] {
        replace_file(
            &dir.join(name),
            &format!(
                "version: 2\nconnections:\n  c: {{type: file, path: {root}}}\n{audiences}flagSets:\n  pollInterval: 1s\n  jitter: 0\n  sources:\n    - {{connection: c, prefix: flagsets/}}\nserver:\n  versionHeader: false\n{extra}{streaming}  listeners:\n    - {{name: api, address: \"127.0.0.1:{port}\"}}\n"
            ),
        );
    }
}

/// Ask for the SSE stream of the relay at `base`, after the event `last` when given.
async fn open_stream(
    http: &reqwest::Client,
    base: &str,
    key: &str,
    last: Option<&str>,
) -> reqwest::Response {
    let path = "/stream/v1/sse/flag/change";
    let request = http.get(format!("{base}{path}")).header("X-API-Key", key);
    let request = last
        .into_iter()
        .fold(request, |request, id| request.header("Last-Event-ID", id));
    request.send().await.unwrap()
}

/// Both relays refuse no key and a wrong one with the same answer.
async fn refusals_alike(http: &reqwest::Client, bases: &[String; 2]) {
    let mut refusals = Vec::new();
    for base in bases {
        let mut told = Vec::new();
        for key in [String::new(), decode(WRONG_B64)] {
            let answer = open_stream(http, base, &key, None).await;
            let head = (answer.status().as_u16(), stream_headers(&answer));
            told.push((head, answer.text().await.unwrap()));
        }
        refusals.push(told);
    }
    assert_eq!(refusals[1], refusals[0], "refusals");
}

/// The stream of each relay, both opened alike: the headers and the first two blocks.
async fn open_alike(http: &reqwest::Client, bases: &[String; 2], tenant: &str) -> Vec<Blocks> {
    let mut streams = Vec::new();
    let mut opened = Vec::new();
    for base in bases {
        let answer = open_stream(http, base, tenant, None).await;
        let head = (answer.status().as_u16(), stream_headers(&answer));
        let mut blocks = Blocks {
            response: answer,
            held: String::new(),
        };
        opened.push((head, [blocks.next("open").await, blocks.next("open").await]));
        streams.push(blocks);
    }
    assert_eq!(opened[1], opened[0], "open");
    streams
}

/// A WebSocket to each relay; both refuse the same requests in the same way.
async fn connect_alike(ports: [u16; 2], tenant: &str) -> Vec<WebSocket> {
    let mut sockets = Vec::new();
    let mut refusals = Vec::new();
    for port in ports {
        let refused = [
            (String::new(), None),
            (decode(WRONG_B64), None),
            (tenant.to_owned(), Some("https://other.example")),
        ];
        let mut seen = Vec::new();
        for (key, origin) in refused {
            seen.push(web_socket(port, &key, origin).await.expect_err("refused"));
        }
        sockets.push(web_socket(port, tenant, None).await.expect("connected"));
        refusals.push(seen);
    }
    assert_eq!(refusals[1], refusals[0], "WebSocket refusals");
    sockets
}

/// A change of the file and the date of its scheduled step, told alike; the id of the event of the date.
async fn change_and_date_alike(
    flags: &std::path::Path,
    others: &str,
    streams: &mut [Blocks],
    sockets: &mut [WebSocket],
) -> String {
    // the one step that depends on the wall clock: both relays are processes of their own, so no date can be given to
    // them. Each step below is waited for as its message; the date only has to lie ahead when both relays load the file
    let due = jiff::Timestamp::from_second(
        jiff::Timestamp::now()
            .as_second()
            .saturating_add(SCHEDULE_LEAD_SECS),
    )
    .unwrap();
    replace_file(
        flags,
        &format!(
            "f:\n  variations: {{a: 1, b: 2}}\n  defaultRule: {{variation: a}}\n  scheduledRollout:\n    - date: {due}\n      defaultRule: {{variation: b}}\n{others}"
        ),
    );
    // a relay that loads the file after its date stamps the change itself and has no step left to tell
    let change = sse_alike(streams, "change").await;
    assert!(
        !change.contains('~'),
        "the file was not loaded ahead of its date"
    );
    sockets_alike(sockets, "change").await;
    let last_id = sse_alike(streams, "scheduled date").await;
    assert!(last_id.contains('~'), "the date has a stamp: {last_id}");
    sockets_alike(sockets, "scheduled date").await;
    last_id
}

/// What a client that comes back gets, behind the last event or not.
async fn catch_up_alike(http: &reqwest::Client, bases: &[String; 2], tenant: &str, last_id: &str) {
    for (what, last, count) in [("catch-up with stamp", "0", 3), ("not behind", last_id, 2)] {
        let mut told = Vec::new();
        for base in bases {
            let mut blocks = Blocks {
                response: open_stream(http, base, tenant, Some(last)).await,
                held: String::new(),
            };
            let mut seen = Vec::new();
            for _ in 0..count {
                seen.push(blocks.next(what).await);
            }
            told.push(seen);
        }
        assert_eq!(told[1], told[0], "{what}");
    }
}

async fn members_alike(audience: &Audience, streams: &mut [Blocks], sockets: &mut [WebSocket]) {
    audience.put(&["alice", "bob"]);
    let mut told = Vec::new();
    for blocks in streams {
        told.push(blocks.next_event("snapshot members").await);
    }
    assert_eq!(told[1], told[0], "snapshot members");
    assert!(told[0].contains("refetchEvaluation"), "{}", told[0]);
    sockets_told(sockets, "snapshot members", "z").await;
}

/// The bulk answer of each relay, its `eventStreams` and the 304 for its tag.
async fn bulk_alike(http: &reqwest::Client, bases: &[String; 2], tenant: &str) {
    let mut bulks = Vec::new();
    for base in bases {
        let request = http
            .post(format!("{base}/ofrep/v1/evaluate/flags"))
            .header("X-API-Key", tenant)
            .header("Content-Type", "application/json")
            .body("{\"context\": {\"targetingKey\": \"a\"}}");
        let again = request.try_clone().unwrap();
        let answer = request.send().await.unwrap();
        let tag = answer.headers()["etag"].clone();
        let body = answer.text().await.unwrap();
        let not_modified = again.header("If-None-Match", &tag).send().await.unwrap();
        bulks.push((tag, body, not_modified.status().as_u16()));
    }
    assert_eq!(bulks[1], bulks[0], "bulk");
    assert!(bulks[0].1.contains("eventStreams"), "{}", bulks[0].1);
    assert_eq!(bulks[0].2, 304);
}

async fn heartbeat_alike(streams: &mut [Blocks]) {
    let go = streams[0].next("heartbeat").await;
    let ours = streams[1].next("heartbeat").await;
    assert_eq!(ours, go, "heartbeat");
    assert_eq!(go, ": heartbeat\n\n");
}

/// A stop ends the open streams of both.
async fn stop_ends_both(rig: &mut Rig, id: &str, streams: Vec<Blocks>) {
    docker(&["kill", "--signal=TERM", id]);
    if let Some(child) = &rig.child {
        let pid = child.id().to_string();
        let sent = Command::new("kill").args(["-TERM", &pid]).status().unwrap();
        assert!(sent.success());
    }
    for (who, blocks) in ["go", "semaffore"].into_iter().zip(streams) {
        assert!(ends(blocks).await, "{who}: the stream stays open at a stop");
    }
    let stopped = rig.child.as_mut().unwrap().wait().unwrap();
    assert!(stopped.success(), "semaffore: {stopped}");
}

type WebSocket =
    tokio_tungstenite::WebSocketStream<tokio_tungstenite::MaybeTlsStream<tokio::net::TcpStream>>;

/// Open the WebSocket: the socket, or the status and body of the refusal.
async fn web_socket(
    port: u16,
    key: &str,
    origin: Option<&str>,
) -> Result<WebSocket, (u16, String)> {
    use tokio_tungstenite::tungstenite::client::IntoClientRequest as _;
    let mut request = format!("ws://127.0.0.1:{port}/stream/v1/ws/flag/change")
        .into_client_request()
        .unwrap();
    let headers = request.headers_mut();
    for (name, value) in [("x-api-key", Some(key)), ("origin", origin)] {
        if let Some(value) = value.filter(|value| !value.is_empty()) {
            headers.insert(name, value.parse().unwrap());
        }
    }
    match tokio_tungstenite::connect_async(request).await {
        Ok((mut socket, _)) => {
            registered(&mut socket).await;
            Ok(socket)
        }
        Err(tokio_tungstenite::tungstenite::Error::Http(answer)) => {
            let body = answer.body().clone().unwrap_or_default();
            let body = String::from_utf8_lossy(&body).into_owned();
            Err((answer.status().as_u16(), body))
        }
        Err(other) => panic!("{other}"),
    }
}

/// The first ping of a socket. A relay answers the upgrade before it has registered the client, so a change made right
/// after that answer may pass the client by; both ping only once it is registered.
async fn registered(socket: &mut WebSocket) {
    let ping = async {
        loop {
            match futures_util::StreamExt::next(socket).await {
                Some(Ok(message)) if message.is_ping() => return true,
                Some(Ok(_)) => {}
                _ => return false,
            }
        }
    };
    let ping = tokio::time::timeout(Duration::from_secs(60), ping).await;
    assert_eq!(ping, Ok(true), "no ping of the socket");
}

/// The next text of the socket; the wait is for the message itself, up to a far bound.
async fn web_socket_text(socket: &mut WebSocket, what: &str) -> String {
    let read = async {
        loop {
            let message = futures_util::StreamExt::next(socket).await?.ok()?;
            if message.is_text() {
                return message
                    .into_text()
                    .ok()
                    .map(|text| text.as_str().to_owned());
            }
        }
    };
    let text = tokio::time::timeout(Duration::from_secs(60), read).await;
    text.ok().flatten().unwrap_or_else(|| panic!("no {what}"))
}

/// What a relay answers from its engine: whether `/readyz` is 200, and the value of the flag of the block.
#[derive(Debug, PartialEq, Eq)]
struct Shows {
    ready: bool,
    value: Option<u64>,
}

/// Ready, with the flag of `BLOCK_FLAGS` as it is put first.
const SERVES_A: Shows = Shows {
    ready: true,
    value: Some(1),
};

/// The two relays over one store behind a proxy that can hang or refuse one request: each has a bootstrap file and a
/// cache directory of its own in `dir`, and they are run one after the other.
struct Behind {
    rig: Rig,
    proxy: StoreProxy,
    admin: aws_sdk_s3::Client,
    http: reqwest::Client,
}

/// One of the two relays of a [`Behind`].
struct Side {
    /// The container of the Go relay, none for this one.
    go: Option<String>,
    dir: std::path::PathBuf,
    api: u16,
    ops: u16,
}

/// The places of a bootstrap file: the `flags` block alone, or one flag set source alone.
const THE_BLOCK: &str = "flags: {sources: [{connection: s, key: flags.yaml}]}\n";
const ONE_SOURCE: &str = "flagSets: {sources: [{connection: s, prefix: sets/}]}\n";
/// The same two, polled every 5 s.
const THE_BLOCK_POLLED: &str = "flagSets: {pollInterval: 5s, jitter: 0}\nflags: {sources: [{connection: s, key: flags.yaml}]}\n";
const THE_PREFIX_BLOCK_POLLED: &str =
    "flagSets: {pollInterval: 5s, jitter: 0}\nflags: {sources: [{connection: s, prefix: blk/}]}\n";
const ONE_SOURCE_POLLED: &str =
    "flagSets: {pollInterval: 5s, jitter: 0, sources: [{connection: s, prefix: sets/}]}\n";

const BLOCK_FLAGS: &str = "f:\n  variations: {a: 1, b: 2}\n  defaultRule: {variation: a}\n";

impl Behind {
    async fn start() -> Self {
        let mut rig = Rig::default();
        let id = docker(&[
            "run",
            "--label",
            &semaffore_testhelpers::containers::owned(),
            "--rm",
            "-d",
            "-p",
            "127.0.0.1::8000",
            GOPHERSTACK_IMAGE,
        ]);
        assert!(!id.is_empty(), "no s3 emulator container");
        rig.containers.push(id.clone());
        let port: u16 = docker(&["port", &id, "8000/tcp"])
            .lines()
            .next()
            .and_then(|line| line.rsplit(':').next())
            .and_then(|port| port.parse().ok())
            .unwrap();
        let http = reqwest::Client::builder()
            .timeout(Duration::from_secs(10))
            .build()
            .unwrap();
        let base = format!("http://127.0.0.1:{port}");
        wait_for("s3 emulator", String::new, async || {
            http.get(format!("{base}/_gopherstack/health"))
                .send()
                .await
                .is_ok_and(|r| r.status().is_success())
        })
        .await;
        let word = decode(WORD_B64);
        let admin = aws_sdk_s3::Client::from_conf(
            aws_sdk_s3::Config::builder()
                .behavior_version(aws_sdk_s3::config::BehaviorVersion::latest())
                .region(aws_sdk_s3::config::Region::new("us-east-1"))
                .endpoint_url(&base)
                .force_path_style(true)
                .credentials_provider(aws_sdk_s3::config::Credentials::new(
                    &word, &word, None, None, "diff",
                ))
                .build(),
        );
        admin.create_bucket().bucket("diff").send().await.unwrap();
        let proxy = StoreProxy::start(port).await.unwrap();
        Self {
            rig,
            proxy,
            admin,
            http,
        }
    }

    /// The bootstrap file of a relay with these `settings`, its places among them, and the relay itself, not started.
    fn side(&mut self, dir: &std::path::Path, go: bool, settings: &str) -> Side {
        let (api, ops) = (free_port(), free_port());
        let name = if go { "go" } else { "semaffore" };
        let cache = if go {
            format!("/cfg/{name}-cache")
        } else {
            dir.join(format!("{name}-cache")).display().to_string()
        };
        std::fs::create_dir(dir.join(format!("{name}-cache"))).unwrap();
        let text = format!(
            "version: 2\n{settings}cacheDir: {cache}\nconnections:\n  s: {{type: s3, region: us-east-1, endpoint: \"http://127.0.0.1:{}\", pathStyle: true, bucket: diff, credentials: {{type: static, accessKeyId: {{fromEnvB64: DIFF_AK}}, secretAccessKey: {{fromEnvB64: DIFF_SK}}}}}}\nserver:\n  listeners:\n    - {{name: api, address: \"127.0.0.1:{api}\"}}\n    - {{name: ops, role: ops, address: \"127.0.0.1:{ops}\"}}\n",
            self.proxy.port()
        );
        std::fs::write(dir.join(format!("{name}.yaml")), text).unwrap();
        let go = go.then(|| {
            // the user of this process, so that what the Go relay writes into the cache directory can be removed
            let user = Command::new("id").arg("-u").output().unwrap().stdout;
            let id = docker(&[
                "create",
                "--label",
                &semaffore_testhelpers::containers::owned(),
                "--network",
                "host",
                "--user",
                String::from_utf8_lossy(&user).trim(),
                "-e",
                &format!("DIFF_AK={WORD_B64}"),
                "-e",
                &format!("DIFF_SK={WORD_B64}"),
                "-v",
                &format!("{}:/cfg", dir.display()),
                GO_RELAY_IMAGE,
                "--config",
                "/cfg/go.yaml",
            ]);
            assert!(!id.is_empty(), "the Go relay container was not made");
            self.rig.containers.push(id.clone());
            id
        });
        Side {
            go,
            dir: dir.to_owned(),
            api,
            ops,
        }
    }

    fn run(&mut self, side: &Side) {
        if let Some(id) = &side.go {
            docker(&["start", id]);
            return;
        }
        let log = std::fs::File::create(side.dir.join("semaffore.log")).unwrap();
        self.rig.child = Some(
            Command::new(env!("CARGO_BIN_EXE_semaffore"))
                .env("SEMAPHORE_CONFIG", side.dir.join("semaffore.yaml"))
                .env("DIFF_AK", WORD_B64)
                .env("DIFF_SK", WORD_B64)
                .stdout(Stdio::from(log.try_clone().unwrap()))
                .stderr(Stdio::from(log))
                .spawn()
                .unwrap(),
        );
    }

    /// A stop that lets the relay end its last save.
    fn halt(&mut self, side: &Side) {
        if let Some(id) = &side.go {
            docker(&["stop", id]);
        } else if let Some(mut child) = self.rig.child.take() {
            Command::new("kill")
                .args(["-TERM", &child.id().to_string()])
                .status()
                .unwrap();
            child.wait().unwrap();
        }
    }

    /// `config.flagSources` of `/info`, null while the relay does not answer.
    async fn sources(&self, side: &Side) -> Value {
        let url = format!("http://127.0.0.1:{}/info", side.ops);
        let Ok(reply) = self.http.get(url).send().await else {
            return Value::Null;
        };
        let text = reply.text().await.unwrap_or_default();
        let info: Value = serde_json::from_str(&text).unwrap_or_default();
        info["config"]["flagSources"].clone()
    }

    async fn until(&self, side: &Side, what: &str, met: impl Fn(&Value) -> bool + Send + Sync) {
        wait_for(what, String::new, async || met(&self.sources(side).await)).await;
    }

    /// The status of the answer for the flag of the block, and the answer.
    async fn flag(&self, side: &Side) -> (u16, Value) {
        let url = format!("http://127.0.0.1:{}/ofrep/v1/evaluate/flags/f", side.api);
        let eval = self
            .http
            .post(url)
            .header("content-type", "application/json")
            .body(r#"{"context":{"targetingKey":"u"}}"#)
            .send()
            .await
            .unwrap();
        let answered = eval.status().as_u16();
        let value = serde_json::from_str(&eval.text().await.unwrap()).unwrap_or_default();
        (answered, value)
    }

    /// Waits until `/info` says `counted` and the relay shows it: `/readyz` is 200 exactly if `ready`, and the flag of
    /// the block is answered with `value`, or not at all. Both relays tell `/info` of a restored copy, a pass or a slow
    /// read before their engine has built what that brings, so what `/info` says alone is too early to look.
    async fn settled(
        &self,
        side: &Side,
        what: &str,
        counted: impl Fn(&Value) -> bool + Send + Sync,
        expected: impl Fn(&Value) -> Shows + Send + Sync,
    ) {
        let url = format!("http://127.0.0.1:{}/readyz", side.api);
        wait_for(what, String::new, async || {
            let sources = self.sources(side).await;
            if !counted(&sources) {
                return false;
            }
            let ready = self.http.get(&url).send().await;
            let (status, answer) = self.flag(side).await;
            let value = answer["value"].as_u64().filter(|_| status == 200);
            let shown = Shows {
                ready: ready.is_ok_and(|r| r.status().is_success()),
                value,
            };
            shown == expected(&sources)
        })
        .await;
    }

    /// `/readyz`, the answer for the flag of the block, and the named `/info` fields.
    async fn seen(&self, side: &Side, fields: &[&str]) -> Value {
        let base = format!("http://127.0.0.1:{}", side.api);
        let ready = self
            .http
            .get(format!("{base}/readyz"))
            .send()
            .await
            .unwrap();
        let status = ready.status().as_u16();
        let body = ready.text().await.unwrap();
        let (answered, value) = self.flag(side).await;
        let sources = self.sources(side).await;
        let info: serde_json::Map<String, Value> = fields
            .iter()
            .map(|&field| {
                let value = sources[field].clone();
                // a time: whether there is one is compared
                let value = if field == "lastPass" {
                    Value::Bool(!value.is_null())
                } else {
                    value
                };
                (field.to_owned(), value)
            })
            .collect();
        serde_json::json!({
            "readyz": status, "body": body, "eval": answered, "value": value["value"], "info": info,
        })
    }
}

/// The level and message of each line the relay of `side` wrote of a failed pass or of its end.
fn lines_of(side: &Side, wanted: impl Fn(&str) -> bool) -> Vec<(String, String)> {
    let text = side.go.as_ref().map_or_else(
        || std::fs::read_to_string(side.dir.join("semaffore.log")).unwrap_or_default(),
        |id| {
            let out = Command::new("docker").args(["logs", id]).output().unwrap();
            String::from_utf8_lossy(&[out.stdout, out.stderr].concat()).into_owned()
        },
    );
    text.lines()
        .filter_map(|line| serde_json::from_str::<Value>(line).ok())
        .filter_map(|line| {
            // semaphore names the message `msg`, this relay `message`
            let message = line.get("msg").or_else(|| line.get("message"))?;
            let message = message.as_str()?;
            wanted(message).then(|| {
                // semaphore writes the level in lower case
                let level = line["level"].as_str().unwrap_or_default();
                (level.to_ascii_uppercase(), message.to_owned())
            })
        })
        .collect()
}

fn pass_lines(side: &Side) -> Vec<(String, String)> {
    lines_of(side, |message| {
        message.starts_with("flag source: part of the pass failed")
            || message.starts_with("flag source: the pass failed")
            || message == "flag source recovered"
    })
}

/// A directory that the Go image can use.
fn shared_dir() -> tempfile::TempDir {
    let dir = tempfile::tempdir().unwrap();
    std::fs::set_permissions(
        dir.path(),
        std::os::unix::fs::PermissionsExt::from_mode(0o755),
    )
    .unwrap();
    dir
}

/// How the store of a restored or cold `flags` block fails.
#[derive(Clone)]
struct StoreCase {
    name: &'static str,
    cached: bool,
    fault: Fault,
    places: &'static str,
}

/// What the relay of `side` shows at each moment of the case.
async fn under_fault(behind: &mut Behind, side: &Side, case: &StoreCase) -> Vec<Value> {
    const SETTLED: &[&str] = &[
        "passes",
        "failures",
        "generation",
        "lastError",
        "incompleteSources",
        "invalid",
        "invalidCount",
        "flags",
        "restoredUnconfirmed",
    ];
    if case.cached {
        behind.proxy.set(Fault::None);
        behind.run(side);
        behind
            .settled(side, "the first run", |s| s["flagSets"] == 1, |_| SERVES_A)
            .await;
        behind.halt(side);
    }
    behind.proxy.set(case.fault.clone());
    behind.run(side);
    let seen = if matches!(case.fault, Fault::Hang(_)) {
        hung_start(behind, side, case).await
    } else {
        behind
            .settled(
                side,
                "the first pass",
                |s| s["passes"] == 1 || s["failures"] == 1,
                passed,
            )
            .await;
        vec![behind.seen(side, SETTLED).await]
    };
    behind.halt(side);
    seen
}

/// Ready, and serving the flag if the pass that `/info` counts found it.
fn passed(s: &Value) -> Shows {
    Shows {
        ready: true,
        value: (s["flags"].as_u64() > Some(0)).then_some(1),
    }
}

/// What the relay of `side` shows when its store hangs at the start, over the cut pass and after the next one.
async fn hung_start(behind: &Behind, side: &Side, case: &StoreCase) -> Vec<Value> {
    // what a pass that the start bound cut leaves, and the one after it. Not `startTimedOut`: the image in use says it
    // only when its timer is read before the cut pass
    const HUNG: &[&str] = &[
        "passes",
        "failures",
        "lastError",
        "lastPass",
        "incompleteSources",
        "invalid",
        "invalidCount",
        "flags",
        "flagSets",
        "restoredUnconfirmed",
    ];
    let restored = u64::from(case.cached);
    behind
        .settled(
            side,
            "the hung start",
            |s| !s.is_null() && s["restoredUnconfirmed"].as_u64().unwrap_or_default() == restored,
            // the restored copy is served before a pass counts it
            |_| Shows {
                ready: false,
                value: case.cached.then_some(1),
            },
        )
        .await;
    let mut seen = vec![
        behind
            .seen(
                side,
                &["restoredUnconfirmed", "invalidCount", "flagSets", "flags"],
            )
            .await,
    ];
    behind
        .settled(side, "the cut pass", |s| s["passesSeen"] == 1, passed)
        .await;
    // a restored flag set source moves it at its first pass here (README)
    let mut fields = HUNG.to_vec();
    if case.places == THE_BLOCK_POLLED {
        fields.push("generation");
    }
    seen.push(behind.seen(side, &fields).await);
    behind.proxy.set(Fault::None);
    behind
        .settled(side, "the next pass", |s| s["passesSeen"] == 2, passed)
        .await;
    seen.push(behind.seen(side, &fields).await);
    seen
}

/// The case of a restored `flags` block whose read hangs: the one in which semaphore has two answers.
const RESTORED_HUNG_BLOCK: &str = "restored, the read hangs";

/// The semaphore image that is known to have semaphore#858: it may drop the restored copy.
const IMAGE_WITH_858: &str = "ghcr.io/blackbirdworks/semaphore@sha256:d6d54c50de9d7b78ef93099bddc36914c869b881950ec601c3926f8da4f6d27b";

/// What a relay shows of a restored `flags` block whose read hangs: before the start bound, after the pass that the
/// bound cut, and after the next pass. With `kept`, the restored copy is still served after the cut pass.
fn restored_hung_block(kept: bool) -> Vec<Value> {
    const WAITING: &str = r#"{"reason":"waiting-for-flag-sets","ready":false}"#;
    const DEGRADED: &str = r#"{"state":"degraded","ready":true}"#;
    const SERVING: &str = r#"{"state":"serving","ready":true}"#;
    let cut = |eval: u16, value: Option<u64>, sets: u64, generation: u64| {
        serde_json::json!({
            "readyz": 200, "body": DEGRADED, "eval": eval, "value": value,
            "info": {
                "passes": 1, "failures": 1, "lastPass": true, "incompleteSources": null,
                "lastError": "polling: pass failed: cannot read the connection \"s\": no read answered before its \
                              deadline (1 objects took too long)",
                "invalid": [{
                    "file": "the flags section of the bootstrap file", "keptPrevious": kept,
                    "reason": "flags s/flags.yaml: the read took longer than the start deadline allowed",
                }],
                "invalidCount": 1, "flags": sets, "flagSets": sets, "restoredUnconfirmed": null,
                "generation": generation,
            },
        })
    };
    // the copy that stayed is what the next pass reads: the same generation. A dropped one comes back as a new one
    let (at_bound, generation) = if kept {
        (cut(200, Some(1), 1, 1), 1)
    } else {
        (cut(401, None, 0, 2), 3)
    };
    vec![
        serde_json::json!({
            "readyz": 503, "body": WAITING, "eval": 200, "value": 1,
            "info": {"restoredUnconfirmed": 1, "invalidCount": 0, "flagSets": 0, "flags": 0},
        }),
        at_bound,
        serde_json::json!({
            "readyz": 200, "body": SERVING, "eval": 200, "value": 1,
            "info": {
                "passes": 2, "failures": 1, "lastPass": true, "incompleteSources": null, "lastError": null,
                "invalid": [], "invalidCount": 0, "flags": 1, "flagSets": 1, "restoredUnconfirmed": null,
                "generation": generation,
            },
        }),
    ]
}

/// A restored `flags` block whose read hangs, semaphore#858. semaphore `main` keeps the restored copy at the start
/// bound (#873), as this relay does. The pinned image predates that: with the timer of the bound handled first its
/// `decide` finds nothing incomplete and drops the copy, the usual order; with the cut pass handled first it keeps it.
fn compare_restored_hung_block(go: &[Value], ours: &[Value]) {
    let kept = restored_hung_block(true);
    assert_eq!(ours, kept, "{RESTORED_HUNG_BLOCK}: this relay");
    if go == kept {
        return;
    }
    assert_eq!(
        go,
        restored_hung_block(false),
        "{RESTORED_HUNG_BLOCK}: semaphore gave neither of its two answers of semaphore#858"
    );
    assert_eq!(
        GO_RELAY_IMAGE, IMAGE_WITH_858,
        "{RESTORED_HUNG_BLOCK}: this semaphore image should keep the restored copy (semaphore#873)"
    );
}

fn without_go_image() -> bool {
    let missing = !image_present(GO_RELAY_IMAGE);
    if missing {
        assert!(
            std::env::var_os("CI").is_none(),
            "the Go relay image is not pulled in CI: {GO_RELAY_IMAGE}"
        );
        eprintln!("DIFFERENTIAL TEST SKIPPED: {GO_RELAY_IMAGE} is not present");
    }
    missing
}

/// Issue #278: a `flags` block, restored from `cacheDir` or cold, whose store hangs on the flag file or refuses every
/// request.
#[tokio::test]
async fn both_relays_show_the_same_of_a_flags_block_whose_store_hangs_or_refuses() {
    if without_go_image() {
        return;
    }
    let mut behind = Behind::start().await;
    put(&behind.admin, "flags.yaml", BLOCK_FLAGS).await;
    put(&behind.admin, "blk/flags.yaml", BLOCK_FLAGS).await;
    put(
        &behind.admin,
        "sets/s.yaml",
        "name: s\npublic: true\nflags:\n  - key: flags.yaml\n",
    )
    .await;
    let case = |name, cached, fault| StoreCase {
        name,
        cached,
        fault,
        places: THE_BLOCK_POLLED,
    };
    let source = |name, marker| StoreCase {
        name,
        cached: true,
        fault: Fault::Hang(marker),
        places: ONE_SOURCE_POLLED,
    };
    for case in [
        case(RESTORED_HUNG_BLOCK, true, Fault::Hang("/diff/flags.yaml")),
        case("restored, the store refuses", true, Fault::Refuse("/diff")),
        case(
            "cold, the read hangs",
            false,
            Fault::Hang("/diff/flags.yaml"),
        ),
        case("cold, the store refuses", false, Fault::Refuse("/diff")),
        case(
            "cold, the GET hangs",
            false,
            Fault::Hang("/diff/flags.yaml?x-id=GetObject"),
        ),
        StoreCase {
            name: "cold, the listing of a prefix hangs",
            cached: false,
            fault: Fault::Hang("list-type=2"),
            places: THE_PREFIX_BLOCK_POLLED,
        },
        StoreCase {
            name: "restored, the listing of a prefix is refused",
            cached: true,
            fault: Fault::Refuse("list-type=2"),
            places: THE_PREFIX_BLOCK_POLLED,
        },
        StoreCase {
            name: "cold, the listing of a prefix is refused",
            cached: false,
            fault: Fault::Refuse("list-type=2"),
            places: THE_PREFIX_BLOCK_POLLED,
        },
        source("restored source, the set file hangs", "/diff/sets/s.yaml"),
        source("restored source, a flag file hangs", "/diff/flags.yaml"),
    ] {
        let mut answers = Vec::new();
        for go in [true, false] {
            let dir = shared_dir();
            let side = behind.side(
                dir.path(),
                go,
                &format!("startTimeout: 10s\n{}", case.places),
            );
            answers.push(under_fault(&mut behind, &side, &case).await);
        }
        if case.name == RESTORED_HUNG_BLOCK {
            compare_restored_hung_block(&answers[0], &answers[1]);
        } else {
            assert_eq!(answers[1], answers[0], "{}", case.name);
        }
    }
}

/// Issue #261: a store that fails the read of a named flag file, then answers again, is told by both relays with the
/// same level and message.
#[tokio::test]
async fn both_relays_tell_a_failed_pass_and_its_recovery_alike() {
    if without_go_image() {
        return;
    }
    let mut behind = Behind::start().await;
    put(&behind.admin, "flags.yaml", BLOCK_FLAGS).await;
    let mut told = Vec::new();
    for go in [true, false] {
        let dir = shared_dir();
        let side = behind.side(dir.path(), go, THE_BLOCK_POLLED);
        behind.proxy.set(Fault::None);
        behind.run(&side);
        behind
            .until(&side, "the first run", |s| s["flagSets"] == 1)
            .await;
        behind.proxy.set(Fault::Fail("/diff/flags.yaml"));
        wait_for("the failed pass", String::new, async || {
            !pass_lines(&side).is_empty()
        })
        .await;
        behind.proxy.set(Fault::None);
        wait_for("the recovery", String::new, async || {
            pass_lines(&side).len() >= 2
        })
        .await;
        told.push(pass_lines(&side));
        behind.halt(&side);
    }
    assert_eq!(told[1], told[0]);
}

/// semaphore `noteIncomplete`: a place that could never be listed is an error, not the warning of one that was.
#[tokio::test]
async fn both_relays_tell_a_source_that_was_never_read_as_an_error() {
    if without_go_image() {
        return;
    }
    let mut behind = Behind::start().await;
    put(
        &behind.admin,
        "sets/a.yaml",
        "public: true\nflags: [{key: flags.yaml}]\n",
    )
    .await;
    // the listing is refused; the listing works and the read of the only flag set file is refused
    for fault in ["prefix=sets", "/diff/sets/a.yaml"] {
        let mut told = Vec::new();
        for go in [true, false] {
            let dir = shared_dir();
            let side = behind.side(dir.path(), go, ONE_SOURCE_POLLED);
            behind.proxy.set(Fault::Refuse(fault));
            behind.run(&side);
            let unlisted = || {
                lines_of(&side, |message| {
                    message.starts_with("flag data: a flag source cannot be read")
                        || message.starts_with("flag data: a source could not be listed")
                })
            };
            wait_for("the refused source", String::new, async || {
                !unlisted().is_empty()
            })
            .await;
            told.push(unlisted());
            behind.halt(&side);
        }
        assert_eq!(told[1], told[0], "{fault}");
    }
}

/// Issue #250: a read past its bound is counted in `slowReads`, the last good content serves, and the late answer is
/// applied.
#[tokio::test]
async fn both_relays_count_a_read_past_its_bound_and_apply_its_late_answer() {
    const FIELDS: &[&str] = &[
        "slowReads",
        "invalid",
        "invalidCount",
        "flags",
        "generation",
    ];
    if without_go_image() {
        return;
    }
    let mut behind = Behind::start().await;
    let mut answers = Vec::new();
    // the GET alone, and every request for the object, its `HeadObject` included
    let held = ["/diff/flags.yaml?x-id=GetObject", "/diff/flags.yaml"];
    for (marker, go) in held
        .into_iter()
        .flat_map(|marker| [(marker, true), (marker, false)])
    {
        behind.proxy.set(Fault::None);
        put(&behind.admin, "flags.yaml", BLOCK_FLAGS).await;
        let dir = shared_dir();
        let side = behind.side(
            dir.path(),
            go,
            &format!("flagSets: {{pollInterval: 5s, jitter: 0}}\n{THE_BLOCK}"),
        );
        behind.run(&side);
        behind
            .until(&side, "the first run", |s| s["flagSets"] == 1)
            .await;
        behind.proxy.set(Fault::Hang(marker));
        let changed = BLOCK_FLAGS.replace("variation: a", "variation: b");
        put(&behind.admin, "flags.yaml", &changed).await;
        // the pass counts the read as slow before what it keeps of the object is listed
        behind
            .settled(
                &side,
                "the slow read",
                |s| s["slowReads"] == 1 && s["invalidCount"] == 1,
                |_| SERVES_A,
            )
            .await;
        let slow = behind.seen(&side, FIELDS).await;
        behind.proxy.set(Fault::None);
        behind
            .settled(
                &side,
                "the late answer",
                |s| s["slowReads"].is_null() && s["invalidCount"] == 0 && s["generation"] == 2,
                |_| Shows {
                    ready: true,
                    value: Some(2),
                },
            )
            .await;
        let late = behind.seen(&side, FIELDS).await;
        behind.halt(&side);
        answers.push([slow, late]);
    }
    for (marker, pair) in held.iter().zip(answers.chunks(2)) {
        assert_eq!(pair.last(), pair.first(), "{marker}");
    }
}

/// Issue #250: a flag file named by its key, which `HeadObject` stops describing: it is read, the answer of the read
/// dates it, and unchanged content changes nothing.
#[tokio::test]
async fn both_relays_keep_the_date_of_a_named_object_that_is_not_described() {
    if without_go_image() {
        return;
    }
    let mut behind = Behind::start().await;
    put(&behind.admin, "flags.yaml", BLOCK_FLAGS).await;
    let mut answers = Vec::new();
    for go in [true, false] {
        behind.proxy.set(Fault::None);
        let dir = shared_dir();
        let side = behind.side(dir.path(), go, THE_BLOCK_POLLED);
        // the date is served by the flag configuration route, which the in process evaluation turns on
        let file = dir
            .path()
            .join(if go { "go.yaml" } else { "semaffore.yaml" });
        let text = std::fs::read_to_string(&file).unwrap();
        let text = text.replacen("server:\n", "server:\n  inProcessEvaluation: true\n", 1);
        std::fs::write(&file, text).unwrap();
        behind.run(&side);
        behind
            .settled(&side, "the first run", |s| s["flagSets"] == 1, |_| SERVES_A)
            .await;
        let url = format!("http://127.0.0.1:{}/v1/flag/configuration", side.api);
        let http = behind.http.clone();
        let date = async || {
            let request = http.post(&url).header("content-type", "application/json");
            let response = request.body("{}").send().await.unwrap();
            assert_eq!(response.status().as_u16(), 200, "go: {go}");
            let date = response.headers().get("last-modified").cloned();
            date.and_then(|date| date.to_str().ok().map(str::to_owned))
        };
        let first = date().await;
        assert!(first.is_some(), "a date is served, go: {go}");
        let described = behind.seen(&side, &["generation", "flags"]).await;
        let _ = behind.proxy.take_requests();
        behind.proxy.set(Fault::FailHead("/diff/"));
        // two more passes: the first of them may have begun before the fault
        let passes = behind.sources(&side).await["passes"].as_u64().unwrap();
        behind
            .until(&side, "two passes", |s| {
                s["passes"].as_u64().is_some_and(|n| n >= passes + 2)
            })
            .await;
        let asked = behind.proxy.take_requests();
        assert!(
            asked.iter().any(|request| request.starts_with("HEAD ")),
            "{asked:?}"
        );
        assert_eq!(date().await, first, "go: {go}");
        let after = behind.seen(&side, &["generation", "flags"]).await;
        assert_eq!(after, described, "go: {go}");
        behind.halt(&side);
        answers.push(after);
    }
    assert_eq!(answers[1], answers[0]);
}

/// Issue #278: a flag set source restored from `cacheDir` whose first pass fails is ready at once, long before the
/// start bound.
#[tokio::test]
async fn both_relays_are_ready_at_once_with_a_restored_source_whose_first_pass_fails() {
    if without_go_image() {
        return;
    }
    let mut behind = Behind::start().await;
    put(&behind.admin, "flags.yaml", BLOCK_FLAGS).await;
    put(
        &behind.admin,
        "sets/s.yaml",
        "name: s\npublic: true\nflags:\n  - key: flags.yaml\n",
    )
    .await;
    let mut answers = Vec::new();
    for go in [true, false] {
        behind.proxy.set(Fault::None);
        let dir = shared_dir();
        // a bound that no wait of this test reaches: ready before it is ready at once
        let side = behind.side(dir.path(), go, &format!("startTimeout: 10m\n{ONE_SOURCE}"));
        behind.run(&side);
        behind
            .settled(&side, "the first run", |s| s["flagSets"] == 1, |_| SERVES_A)
            .await;
        behind.halt(&side);
        behind.proxy.set(Fault::Refuse("/diff"));
        behind.run(&side);
        let url = format!("http://127.0.0.1:{}/readyz", side.api);
        wait_for("ready", String::new, async || {
            behind
                .http
                .get(&url)
                .send()
                .await
                .is_ok_and(|r| r.status().is_success())
        })
        .await;
        answers.push(
            behind
                .seen(&side, &["restoredUnconfirmed", "startTimedOut"])
                .await,
        );
        behind.halt(&side);
    }
    assert_eq!(answers[1], answers[0]);
}

/// semaphore `normalize`: a source with neither `prefix` nor `key` is the whole connection.
#[tokio::test]
async fn both_relays_read_the_whole_connection_of_a_source_with_no_prefix() {
    if without_go_image() {
        return;
    }
    let mut behind = Behind::start().await;
    put(&behind.admin, "flags.yaml", BLOCK_FLAGS).await;
    put(
        &behind.admin,
        "s.yaml",
        "name: s\npublic: true\nflags:\n  - key: flags.yaml\n",
    )
    .await;
    let mut answers = Vec::new();
    for go in [true, false] {
        let dir = shared_dir();
        let side = behind.side(dir.path(), go, "flagSets: {sources: [{connection: s}]}\n");
        behind.run(&side);
        behind
            .settled(&side, "the first run", |s| s["flagSets"] == 1, |_| SERVES_A)
            .await;
        // the flag file is read as a set file too, and is none
        answers.push(behind.seen(&side, &["flagSets", "invalidCount"]).await);
        behind.halt(&side);
    }
    assert_eq!(answers[1], answers[0]);
    assert_eq!(answers[0]["info"]["invalidCount"], 1, "{:?}", answers[0]);
}

/// The requests for the objects of `names` among `requests`, sorted: a listing by its prefix, else the method and path.
fn asked_of(requests: &[String], names: &[&str]) -> Vec<String> {
    let mut asked: Vec<String> = requests
        .iter()
        .filter(|request| names.iter().any(|name| request.contains(name)))
        .map(|request| match request.split_once("prefix=") {
            Some((_, rest)) => {
                let prefix = rest.split('&').next().unwrap_or_default();
                format!("LIST {}", prefix.replace("%2F", "/"))
            }
            None => request.split('?').next().unwrap_or_default().to_owned(),
        })
        .collect();
    asked.sort();
    asked
}

/// semaphore `probe`, `confirmAbsent`: what a `flags` block of named keys asks a store that refuses a key or a listing,
/// and what `/info` then says. A refused listing also stands for an identity that may not list the bucket.
#[tokio::test]
async fn both_relays_ask_the_same_of_named_keys_and_count_the_same() {
    struct Case {
        name: &'static str,
        sources: &'static str,
        present: &'static [&'static str],
        fault: Fault,
        asked: &'static [&'static str],
    }
    if without_go_image() {
        return;
    }
    let cases = [
        Case {
            name: "the first key refused, the second missing",
            sources: "{connection: s, key: a1.yaml}, {connection: s, key: a2.yaml}",
            present: &["a1.yaml"],
            fault: Fault::Refuse("/diff/a1.yaml"),
            asked: &["a1.yaml", "a2.yaml"],
        },
        Case {
            name: "two missing keys, listing refused",
            sources: "{connection: s, key: b1.yaml}, {connection: s, key: b2.yaml}",
            present: &[],
            fault: Fault::Refuse("list-type=2"),
            asked: &["b1.yaml", "b2.yaml"],
        },
        Case {
            name: "a refused key and a missing one, each in a folder of its own",
            sources: "{connection: s, key: r1/e1.yaml}, {connection: s, key: r2/e2.yaml}",
            present: &["r1/e1.yaml"],
            fault: Fault::Refuse("/diff/r1/e1.yaml"),
            asked: &["e1.yaml", "e2.yaml"],
        },
        Case {
            name: "two missing keys in two folders, listing refused",
            sources: "{connection: s, key: d1/f1.yaml}, {connection: s, key: d2/f2.yaml}",
            present: &[],
            fault: Fault::Refuse("list-type=2"),
            asked: &["f1.yaml", "f2.yaml"],
        },
        Case {
            name: "two keys, listing refused",
            sources: "{connection: s, key: c1.yaml}, {connection: s, key: c2.yaml}",
            present: &["c1.yaml", "c2.yaml"],
            fault: Fault::Refuse("list-type=2"),
            asked: &["c1.yaml", "c2.yaml"],
        },
    ];
    let mut behind = Behind::start().await;
    for case in cases {
        for key in case.present {
            put(&behind.admin, key, BLOCK_FLAGS).await;
        }
        let mut answers = Vec::new();
        for go in [true, false] {
            behind.proxy.set(case.fault.clone());
            drop(behind.proxy.take_requests());
            let dir = shared_dir();
            let places = format!("flags: {{sources: [{}]}}\n", case.sources);
            let side = behind.side(dir.path(), go, &places);
            behind.run(&side);
            behind
                .settled(
                    &side,
                    case.name,
                    |s| s["passes"] == 1 || s["failures"] == 1,
                    |s| Shows {
                        ready: true,
                        value: (s["flags"].as_u64() > Some(0)).then_some(1),
                    },
                )
                .await;
            let seen = behind
                .seen(
                    &side,
                    &[
                        "passes",
                        "failures",
                        "invalid",
                        "invalidCount",
                        "incompleteSources",
                        "flags",
                    ],
                )
                .await;
            let asked = asked_of(&behind.proxy.take_requests(), case.asked);
            answers.push((seen, asked));
            behind.halt(&side);
        }
        assert_eq!(answers[1], answers[0], "{}", case.name);
    }
}

/// semaphore `readBound`: a source that a reload adds after the start deadline has the read bound at its first pass.
#[tokio::test]
async fn both_relays_count_a_slow_read_of_a_source_added_by_a_reload() {
    if without_go_image() {
        return;
    }
    let mut behind = Behind::start().await;
    put(&behind.admin, "flags.yaml", BLOCK_FLAGS).await;
    put(&behind.admin, "slow.yaml", BLOCK_FLAGS).await;
    for (key, name, file) in [
        ("sets/s.yaml", "s", "flags.yaml"),
        ("more/t.yaml", "t", "slow.yaml"),
    ] {
        let set = format!("name: {name}\npublic: true\nflags:\n  - key: {file}\n");
        put(&behind.admin, key, &set).await;
    }
    let mut answers = Vec::new();
    for go in [true, false] {
        behind.proxy.set(Fault::None);
        let dir = shared_dir();
        let side = behind.side(
            dir.path(),
            go,
            &format!("startTimeout: 3s\n{ONE_SOURCE_POLLED}"),
        );
        behind.run(&side);
        // the second pass is 5 s after the first: the start deadline has passed
        behind
            .until(&side, "the second pass", |s| {
                s["passes"].as_u64().unwrap_or_default() >= 2
            })
            .await;
        behind
            .proxy
            .set(Fault::Hang("/diff/slow.yaml?x-id=GetObject"));
        let file = dir
            .path()
            .join(if go { "go.yaml" } else { "semaffore.yaml" });
        let text = std::fs::read_to_string(&file).unwrap().replace(
            "prefix: sets/}",
            "prefix: sets/}, {connection: s, prefix: more/}",
        );
        std::fs::write(&file, text).unwrap();
        if let Some(id) = &side.go {
            docker(&["kill", "--signal", "HUP", id]);
        } else {
            let pid = behind.rig.child.as_ref().unwrap().id().to_string();
            Command::new("kill").args(["-HUP", &pid]).status().unwrap();
        }
        // the pass counts the read as slow before the file is listed
        behind
            .until(&side, "the slow read", |s| {
                s["slowReads"] == 1 && s["invalidCount"] == 1
            })
            .await;
        let sources = behind.sources(&side).await;
        answers.push((sources["slowReads"].clone(), sources["invalid"].clone()));
        behind.halt(&side);
    }
    assert_eq!(answers[1], answers[0]);
}

/// A `prefix:` is a folder in both relays: what a sibling whose name starts with it holds is no part of it, for a flag
/// set source, for an entry of a flag set file and for the `flags` block.
#[tokio::test]
async fn both_relays_take_a_prefix_for_a_folder() {
    if without_go_image() {
        return;
    }
    let mut behind = Behind::start().await;
    let flag = |key: &str| BLOCK_FLAGS.replacen("f:", &format!("{key}:"), 1);
    for (key, text) in [
        ("blk/f.yaml", flag("f")),
        ("blk-secret/g.yaml", flag("g")),
        ("in/h.yaml", flag("h")),
        ("in-secret/i.yaml", flag("i")),
        (
            "team/s.yaml",
            "name: s\npublic: true\nflags:\n  - prefix: in\n".to_owned(),
        ),
        (
            "team-secret/t.yaml",
            "name: t\npublic: true\nflags:\n  - key: in-secret/i.yaml\n".to_owned(),
        ),
    ] {
        put(&behind.admin, key, &text).await;
    }
    let places = "flagSets: {jitter: 0, sources: [{connection: s, prefix: team}]}\nflags: {sources: [{connection: s, prefix: blk}]}\n";
    let mut answers = Vec::new();
    for go in [true, false] {
        let dir = shared_dir();
        let side = behind.side(dir.path(), go, places);
        behind.run(&side);
        behind
            // one pass for the source and one for the block
            .settled(
                &side,
                "the first passes",
                |s| s["passes"].as_u64().unwrap_or_default() >= 2,
                |_| SERVES_A,
            )
            .await;
        let fields = ["flagSets", "flags", "invalidCount", "incompleteSources"];
        answers.push(behind.seen(&side, &fields).await);
        behind.halt(&side);
    }
    assert_eq!(answers[1], answers[0]);
}

/// Two files of one source name one flag set. The one that lost the name served before; when the winner goes while the
/// flag file of the other does not parse, both relays serve what the other served (semaphore keeps the last good content
/// of each file): a public loser without a key, a keyed loser under its key, whether the winner was public or keyed.
#[tokio::test]
async fn both_relays_serve_again_what_a_file_that_lost_its_name_served() {
    if without_go_image() {
        return;
    }
    let flag = |value: &str| {
        format!("f:\n  variations: {{v: {value}}}\n  defaultRule: {{variation: v}}\n")
    };
    let set = |file: &str, key: Option<&str>| {
        let access = key.map_or_else(
            || "public: true".to_owned(),
            |key| format!("apiKeys: [{key}]"),
        );
        format!("name: s\n{access}\nflags:\n  - key: f/{file}.yaml\n")
    };
    let mut behind = Behind::start().await;
    put(&behind.admin, "f/hi.yaml", &flag("hi")).await;
    let loser_key = lookup_set_key();
    let winner_key = decode(SECOND_B64);
    let mut answers = Vec::new();
    let (public, keyed) = (None, Some(loser_key.as_str()));
    let rows = [
        (public, None),
        (keyed, None),
        (public, Some(winner_key.as_str())),
        (keyed, Some(winner_key.as_str())),
    ];
    for (loser, winner, go) in rows
        .into_iter()
        .flat_map(|(loser, winner)| [(loser, winner, true), (loser, winner, false)])
    {
        put(&behind.admin, "f/lo.yaml", &flag("lo")).await;
        put(&behind.admin, "sets/b.yaml", &set("lo", loser)).await;
        let dir = shared_dir();
        let side = behind.side(dir.path(), go, ONE_SOURCE_POLLED);
        behind.run(&side);
        behind.serves(&side, "the only file", loser, "lo").await;
        put(&behind.admin, "sets/a.yaml", &set("hi", winner)).await;
        behind.serves(&side, "the winner", winner, "hi").await;
        put(&behind.admin, "f/lo.yaml", "f: [").await;
        let passes = behind.sources(&side).await["passes"]
            .as_u64()
            .unwrap_or_default();
        behind
            .until(&side, "the broken file is seen", |s| {
                s["passes"].as_u64().unwrap_or_default() >= passes + 2
            })
            .await;
        behind
            .admin
            .delete_object()
            .bucket("diff")
            .key("sets/a.yaml")
            .send()
            .await
            .unwrap();
        let gone = behind
            .serves(&side, "the winner is gone", loser, "lo")
            .await;
        // what was read under a key is not served without one
        let open = match loser {
            Some(_) => Some(behind.flag_f(&side, None).await),
            None => None,
        };
        // the key of the file that went is asked again; it does not open a keyed loser (a public loser is open anyway)
        let went = match winner {
            Some(key) => Some(behind.flag_f(&side, Some(key)).await),
            None => None,
        };
        if let (Some(_), Some(went)) = (loser, &went) {
            assert_ne!(
                went.1, "lo",
                "go {go}: the key of the file that went: {went:?}"
            );
        }
        answers.push((gone, open, went));
        behind.halt(&side);
    }
    for pair in answers.chunks(2) {
        assert_eq!(pair.first(), pair.get(1));
    }
}

impl Behind {
    /// Waits until the flag has the value behind the key, or without one, and gives the status and the value.
    async fn serves(
        &self,
        side: &Side,
        what: &str,
        key: Option<&str>,
        value: &str,
    ) -> (u16, Value) {
        let mut got = (0, Value::Null);
        let met = wait_until(Duration::from_millis(200), async || {
            got = self.flag_f(side, key).await;
            got.1 == value
        })
        .await;
        assert!(met, "{what}: {got:?}, want {value}");
        got
    }

    /// The status and the value of the flag `f`; status 0 while nothing listens.
    async fn flag_f(&self, side: &Side, key: Option<&str>) -> (u16, Value) {
        let url = format!("http://127.0.0.1:{}/ofrep/v1/evaluate/flags/f", side.api);
        let mut request = self
            .http
            .post(url)
            .header("content-type", "application/json");
        if let Some(key) = key {
            request = request.header("x-api-key", key);
        }
        let sent = request.body(r#"{"context":{"targetingKey":"u"}}"#).send();
        let Ok(reply) = sent.await else {
            return (0, Value::Null);
        };
        let status = reply.status().as_u16();
        let body: Value =
            serde_json::from_str(&reply.text().await.unwrap_or_default()).unwrap_or_default();
        (status, body["value"].clone())
    }
}

/// What a relay shows of the segment names defined twice: `conflictCount` and `conflicts`, null when `/info` has none.
fn conflicts_of(info: &Value) -> Value {
    match info {
        Value::Object(fields) => fields.get("conflictCount").map_or_else(
            || {
                fields
                    .values()
                    .map(conflicts_of)
                    .find(|found| !found.is_null())
                    .unwrap_or_default()
            },
            |count| {
                serde_json::json!({
                    "conflictCount": count,
                    "conflicts": fields.get("conflicts").cloned().unwrap_or_default(),
                })
            },
        ),
        Value::Array(items) => items
            .iter()
            .map(conflicts_of)
            .find(|found| !found.is_null())
            .unwrap_or_default(),
        Value::Null | Value::Bool(_) | Value::Number(_) | Value::String(_) => Value::Null,
    }
}

/// The first warning of a skipped definition in a relay's log: message, level and the fields.
fn defined_twice_line(log: &str) -> Value {
    log.lines()
        .filter(|line| line.contains("a segment name is defined twice"))
        .find_map(|line| serde_json::from_str::<Value>(line).ok())
        .map_or(Value::Null, |line| {
            let fields = line.get("fields").unwrap_or(&line);
            let message = fields.get("message").or_else(|| fields.get("msg"));
            // a log field of this relay holds no list: the value is the JSON text of one
            let sets = match &fields["flagSets"] {
                Value::String(text) => serde_json::from_str(text).unwrap_or_default(),
                list => list.clone(),
            };
            serde_json::json!({
                "message": message,
                "level": line["level"].as_str().map(str::to_lowercase),
                "segment": fields["segment"],
                "kept": fields["kept"],
                "skipped": fields["skipped"],
                "flagSetCount": fields["flagSetCount"],
                "flagSets": sets,
            })
        })
}

/// The two segments files of a flag set, each a list of `(name, member)`.
type Files = [&'static [(&'static str, &'static str)]; 2];

/// One state of the files and what both relays make of it.
struct Defined {
    files: Files,
    /// Is each of `DEFINED_ASKED` a member of the segment `dup`?
    members: [bool; 3],
    /// The file whose definition is skipped, none where no name is defined twice.
    skipped: Option<&'static str>,
}

const DEFINED_ASKED: [&str; 3] = ["alice", "bob", "carol"];

impl Behind {
    async fn put_segments(&self, files: Files) {
        for (key, definitions) in ["seg/a.yaml", "seg/b.yaml"].into_iter().zip(files) {
            let mut text = "apiVersion: semaphore/v1\nkind: Segments\nsegments:\n".to_owned();
            for (name, member) in definitions {
                let _ = writeln!(text, "  - {{name: {name}, members: [{member}]}}");
            }
            put(&self.admin, key, &text).await;
        }
    }

    /// The whole answer for each of `DEFINED_ASKED`.
    async fn defined_answers(&self, side: &Side) -> Vec<(u16, String)> {
        let mut out = Vec::new();
        for id in DEFINED_ASKED {
            let url = format!("http://127.0.0.1:{}/ofrep/v1/evaluate/flags/f", side.api);
            let reply = self
                .http
                .post(url)
                .header("content-type", "application/json")
                .body(format!(r#"{{"context":{{"targetingKey":"{id}"}}}}"#))
                .send()
                .await;
            out.push(match reply {
                Ok(reply) => (
                    reply.status().as_u16(),
                    reply.text().await.unwrap_or_default(),
                ),
                Err(_) => (0, String::new()),
            });
        }
        out
    }

    /// Waits until the relay answers and shows what `state` says, then gives the answers and the `/info` entries.
    async fn defined(
        &self,
        side: &Side,
        what: &str,
        state: &Defined,
    ) -> (Vec<(u16, String)>, Value) {
        let want_info = state.skipped.map_or(Value::Null, |skipped| {
            serde_json::json!({
                "conflictCount": 1,
                "conflicts": [{"name": "dup", "kept": "s/seg/a.yaml", "skipped": skipped}],
            })
        });
        let url = format!("http://127.0.0.1:{}/info", side.ops);
        let mut got = (Vec::new(), Value::Null);
        let met = wait_until(Duration::from_millis(200), async || {
            let answers = self.defined_answers(side).await;
            let info = match self.http.get(&url).send().await {
                Ok(reply) => serde_json::from_str(&reply.text().await.unwrap_or_default())
                    .unwrap_or_default(),
                Err(_) => Value::Null,
            };
            got = (answers, conflicts_of(&info));
            let members: Vec<bool> = got
                .0
                .iter()
                .map(|(_, body)| body.contains(r#""value":true"#))
                .collect();
            got.0.iter().all(|(status, _)| *status == 200)
                && members == state.members
                && got.1 == want_info
        })
        .await;
        assert!(met, "{what}: {got:?}, want {:?} {want_info}", state.members);
        got
    }
}

/// The log of one of the two relays.
fn side_log(side: &Side) -> String {
    let Some(id) = &side.go else {
        return std::fs::read_to_string(side.dir.join("semaffore.log")).unwrap_or_default();
    };
    let out = Command::new("docker").args(["logs", id]).output().unwrap();
    String::from_utf8_lossy(&[out.stdout, out.stderr].concat()).into_owned()
}

const FLAG: &str = "f:\n  variations: {in: true, out: false}\n  targeting:\n    - {query: 'targetingKey in segment(\"dup\")', variation: in}\n  defaultRule: {variation: out}\n";
const SET: &str = "name: s\npublic: true\nflags:\n  - key: f/f.yaml\nsegments:\n  - key: seg/a.yaml\n  - key: seg/b.yaml\n";

/// semaphore #854: the first definition of a segment name of a flag set stands in both relays, a later one is warned of
/// and listed on `/info`; across two files, inside one file, and after a reload.
#[tokio::test]
async fn both_relays_take_the_first_definition_of_a_segment_name() {
    if without_go_image() {
        return;
    }
    let cases: [(&str, Defined, Defined); 3] = [
        (
            "two files",
            Defined {
                files: [&[("dup", "alice")], &[("dup", "bob")]],
                members: [true, false, false],
                skipped: Some("s/seg/b.yaml"),
            },
            Defined {
                files: [&[("dup", "carol")], &[("dup", "bob")]],
                members: [false, false, true],
                skipped: Some("s/seg/b.yaml"),
            },
        ),
        (
            "one file twice",
            Defined {
                files: [&[("dup", "alice"), ("dup", "bob")], &[("other", "carol")]],
                members: [true, false, false],
                skipped: Some("s/seg/a.yaml"),
            },
            Defined {
                files: [&[("dup", "bob"), ("dup", "alice")], &[("other", "carol")]],
                members: [false, true, false],
                skipped: Some("s/seg/a.yaml"),
            },
        ),
        (
            "defined twice by a reload",
            Defined {
                files: [&[("dup", "alice")], &[("other", "carol")]],
                members: [true, false, false],
                skipped: None,
            },
            Defined {
                files: [&[("dup", "alice")], &[("dup", "bob")]],
                members: [true, false, false],
                skipped: Some("s/seg/b.yaml"),
            },
        ),
    ];
    let mut behind = Behind::start().await;
    put(&behind.admin, "f/f.yaml", FLAG).await;
    put(&behind.admin, "sets/s.yaml", SET).await;
    for (name, before, after) in &cases {
        let mut seen = Vec::new();
        for go in [true, false] {
            let what = format!("{name}: go={go}");
            behind.put_segments(before.files).await;
            let dir = shared_dir();
            let side = behind.side(dir.path(), go, ONE_SOURCE_POLLED);
            behind.run(&side);
            let first = behind.defined(&side, &what, before).await;
            behind.put_segments(after.files).await;
            let second = behind.defined(&side, &what, after).await;
            let mut line = Value::Null;
            let told = wait_until(Duration::from_millis(200), async || {
                line = defined_twice_line(&side_log(&side));
                !line.is_null()
            })
            .await;
            assert!(told, "{what}: no warning");
            behind.halt(&side);
            seen.push((first, second, line));
        }
        assert_eq!(seen[1], seen[0], "{name}: this relay and the Go relay");
    }
}

/// The start of every API key of the claim row, in base64.
const CLAIM_KEY_B64: &str = "Y2xhaW0ta2V5LQ==";

fn claim_key(n: &str) -> String {
    format!("{}{n}", decode(CLAIM_KEY_B64))
}

/// Writes a file of the shared folder; both relays see the same change.
fn claim_file(root: &std::path::Path, name: &str, text: &str) {
    use std::os::unix::fs::PermissionsExt;
    let path = root.join(name);
    let dir = path.parent().unwrap();
    std::fs::create_dir_all(dir).unwrap();
    std::fs::set_permissions(dir, std::fs::Permissions::from_mode(0o755)).unwrap();
    std::fs::write(&path, text).unwrap();
    std::fs::set_permissions(&path, std::fs::Permissions::from_mode(0o644)).unwrap();
}

fn claim_set(root: &std::path::Path, file: &str, name: &str, key: &str, flags: &str) {
    let key = claim_key(key);
    claim_file(
        root,
        file,
        &format!("name: {name}\napiKeys: [{key}]\nflags:\n  - key: flags/{flags}\n"),
    );
}

fn claim_flags(count: usize) -> String {
    let flags = (0..count)
        .map(|n| format!("f{n}:\n  variations: {{a: 1}}\n  defaultRule: {{variation: a}}\n"));
    flags.collect::<Vec<_>>().concat()
}

/// The status of a bulk evaluation under `key` and the number of flags it gives.
async fn claim_answer(http: &reqwest::Client, port: u16, key: &str) -> (u16, Option<usize>) {
    let asked = http
        .post(format!("http://127.0.0.1:{port}/ofrep/v1/evaluate/flags"))
        .header("X-API-Key", claim_key(key))
        .header("content-type", "application/json")
        .body(r#"{"context":{"targetingKey":"u"}}"#)
        .send()
        .await;
    let Ok(reply) = asked else {
        return (0, None);
    };
    let status = reply.status().as_u16();
    let body: Value =
        serde_json::from_str(&reply.text().await.unwrap_or_default()).unwrap_or_default();
    (status, body["flags"].as_array().map(Vec::len))
}

/// Two passes of every source of both relays: each source has a flag set that shows what was last written.
async fn claim_settle(
    http: &reqwest::Client,
    root: &std::path::Path,
    ports: [u16; 2],
    round: &mut usize,
) {
    for _ in 0..2 {
        *round = round.saturating_add(1);
        let want = *round;
        claim_file(root, "flags/beacon.yaml", &claim_flags(want));
        for port in ports {
            for key in ["b-s", "b-p", "b-q", "b-t"] {
                wait_for(key, String::new, async || {
                    claim_answer(http, port, key).await == (200, Some(want))
                })
                .await;
            }
        }
    }
}

/// The two bootstrap files, the flag files and the flag set files before any change.
fn claim_start(root: &std::path::Path, ports: [u16; 2]) {
    for (name, path, port) in [
        ("go.yaml", "/cfg".to_owned(), ports[0]),
        ("semaffore.yaml", root.display().to_string(), ports[1]),
    ] {
        let sources: String = ["s", "p", "q", "t"]
            .map(|prefix| format!("    - {{connection: c, prefix: {prefix}/}}\n"))
            .concat();
        claim_file(
            root,
            name,
            &format!(
                "version: 2\nconnections:\n  c: {{type: file, path: {path}}}\nflagSets:\n  pollInterval: 1s\n  jitter: 0\n  sources:\n{sources}server:\n  listeners:\n    - {{name: api, address: \"127.0.0.1:{port}\"}}\n"
            ),
        );
    }
    let flags = claim_flags(1);
    for name in ["f.yaml", "f0.yaml", "f1.yaml", "g.yaml", "beacon.yaml"] {
        claim_file(root, &format!("flags/{name}"), &flags);
    }
    for source in ["s", "p", "q", "t"] {
        let beacon = format!("{source}/beacon.yaml");
        claim_set(
            root,
            &beacon,
            &format!("b{source}"),
            &format!("b-{source}"),
            "beacon.yaml",
        );
    }
    // one source: the file takes the key of another with a flag file that cannot be read
    claim_set(root, "s/x.yaml", "z", "k1", "f.yaml");
    claim_set(root, "s/a.yaml", "a", "k2", "f.yaml");
    // two sources: the later one takes the key of the earlier with its flag file unchanged
    claim_set(root, "p/x.yaml", "x2", "k3", "f0.yaml");
    claim_set(root, "q/x.yaml", "z2", "k4", "f1.yaml");
    // rename, key change, failed build and lost claim in one write
    claim_set(root, "t/x.yaml", "y", "k5", "f.yaml");
    claim_set(root, "t/a.yaml", "a3", "k6", "f.yaml");
    // the same, lost to a file of an earlier source
    claim_set(root, "p/r.yaml", "a4", "k7", "f.yaml");
    claim_set(root, "q/r.yaml", "r", "k8", "f.yaml");
}

/// A flag set file that changes its API keys and loses the claim, and what stands in for it once the winner is gone.
#[tokio::test]
async fn both_relays_keep_the_same_after_a_key_change_that_loses_a_claim() {
    if !image_present(GO_RELAY_IMAGE) {
        assert!(
            std::env::var_os("CI").is_none(),
            "the Go relay image is not pulled in CI: {GO_RELAY_IMAGE}"
        );
        eprintln!("DIFFERENTIAL TEST SKIPPED: {GO_RELAY_IMAGE} is not present");
        return;
    }
    let dir = tempfile::tempdir().unwrap();
    let root = dir.path();
    std::fs::set_permissions(root, std::os::unix::fs::PermissionsExt::from_mode(0o755)).unwrap();
    let ports = [free_port(), free_port()];
    claim_start(root, ports);

    let mut rig = Rig::default();
    let id = docker(&[
        "run",
        "--label",
        &semaffore_testhelpers::containers::owned(),
        "-d",
        "--network",
        "host",
        "-v",
        &format!("{}:/cfg:ro", root.display()),
        GO_RELAY_IMAGE,
        "--config",
        "/cfg/go.yaml",
    ]);
    assert!(!id.is_empty(), "the Go relay container did not start");
    rig.containers.push(id);
    rig.child = Some(
        Command::new(env!("CARGO_BIN_EXE_semaffore"))
            .env("SEMAPHORE_CONFIG", root.join("semaffore.yaml"))
            .stdout(Stdio::null())
            .stderr(Stdio::null())
            .spawn()
            .unwrap(),
    );
    let http = reqwest::Client::builder()
        .timeout(Duration::from_secs(10))
        .build()
        .unwrap();
    let mut round = 1;
    claim_settle(&http, root, ports, &mut round).await;
    // every set of the test is served before the changes
    for port in ports {
        for key in ["k1", "k2", "k3", "k4", "k5", "k6", "k7", "k8"] {
            let answer = claim_answer(&http, port, key).await;
            assert_eq!(answer, (200, Some(1)), "{key} on port {port}");
        }
    }

    claim_file(
        root,
        "s/x.yaml",
        &format!(
            "name: z\napiKeys: [{}]\nflags:\n  - key: flags/f.yaml\n# again\n",
            claim_key("k1")
        ),
    );
    claim_file(root, "flags/f1.yaml", &claim_flags(2));
    claim_set(root, "q/x.yaml", "z2", "k3", "f1.yaml");
    claim_settle(&http, root, ports, &mut round).await;

    claim_file(root, "flags/g.yaml", "one: [");
    claim_set(root, "s/x.yaml", "z", "k2", "g.yaml");
    claim_file(root, "flags/f1.yaml", "{");
    claim_set(root, "t/x.yaml", "y-new", "k6", "g.yaml");
    claim_set(root, "q/r.yaml", "r-new", "k7", "g.yaml");
    claim_settle(&http, root, ports, &mut round).await;

    for winner in ["s/a.yaml", "p/x.yaml", "t/a.yaml", "p/r.yaml"] {
        std::fs::remove_file(root.join(winner)).unwrap();
    }
    claim_settle(&http, root, ports, &mut round).await;

    let mut answers = [Vec::new(), Vec::new()];
    for (port, of) in ports.into_iter().zip(&mut answers) {
        for key in ["k1", "k2", "k3", "k4", "k5", "k6", "k7", "k8"] {
            of.push((key, claim_answer(&http, port, key).await));
        }
    }
    let [go, semaffore] = answers;
    // no key answers once its winner is gone: neither relay keeps the content of the key that was given up
    let want: Vec<_> = ["k1", "k2", "k3", "k4", "k5", "k6", "k7", "k8"]
        .map(|key| (key, (401, None)))
        .into();
    assert_eq!(go, want, "semaphore");
    assert_eq!(semaffore, want, "semaffore");
}
