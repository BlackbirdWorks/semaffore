//! The scenarios and sequences the Go relay shares with its provider suites, run over raw HTTP against the built
//! binary. The files under `provider_tests/` are copies (see `provider_tests/copy.sh`); this is the port of the Go
//! runner `openfeature/provider_tests/ofrep-conformance`.

#![cfg(test)]

pub mod ofrep_document;

use ofrep_document::Violation;

use std::collections::{BTreeMap, BTreeSet};
use std::fmt::Write as _;
use std::fs::File;
use std::path::{Path, PathBuf};
use std::process::{Child, Command, Stdio};
use std::time::{Duration, SystemTime, UNIX_EPOCH};

use base64::Engine as _;
use reqwest::{StatusCode, Url};
use rstest::rstest;
use semaffore_testhelpers::{free_port, signal_target, test_timeout, wait_until};
use serde::Deserialize;
use serde::de::DeserializeOwned;
use serde_json::{Map, Value, json};
use sha2::{Digest, Sha256};

/// The public test key of the scenario files, which hold [`PLACEHOLDER`] in its place.
const SCENARIO_KEY_B64: &str = "YXV0aG9yaXplZF90b2tlbg==";
const PLACEHOLDER: &str = "__SCENARIO_API_KEY__";
/// What the relay logs when a listener cannot bind because the port is in use.
const PORT_TAKEN: &str = "Address already in use";
const START_ATTEMPTS: u32 = 3;
const TICK: Duration = Duration::from_millis(50);

const SCENARIOS: usize = 36;
const SEQUENCES: usize = 14;
/// Request, publish and stream steps of all sequences.
const STEPS: (usize, usize, usize) = (63, 11, 9);

/// The sequences that need the change stream, which this relay does not serve. Their `connect` steps are not run, an
/// `event` step is replaced by the date of the last publish and a made up tag, and where they expect `eventStreams`
/// the response must have none.
const NOT_SERVED: [&str; 4] = [
    "a replica that is behind answers a change-triggered refetch from the new configuration",
    "a replica that is behind, notified with the date only",
    "the event stream loop: connect, change, notification, refetch",
    "a keyless flag set follows the same loop",
];

/// The steps that expect another answer of this relay, by the sequence, the step and the tag that the client sends: the
/// bulk tag is derived from the inputs of the answer and not from its body (`docs/dev/architecture.md`, "Known
/// differences"), so a changed flag of the request and another context are a 200.
const TAG_OF_INPUTS: [(&str, usize, &str); 2] = [
    (
        "bulk ETag: a change that cannot affect the result of this context keeps the tag",
        5,
        "t1",
    ),
    (
        "bulk ETag: a tag of one context never validates another context whose result differs",
        2,
        "tfree",
    ),
];

/// `file` with the steps of [`TAG_OF_INPUTS`] expecting a whole answer under another tag.
fn by_inputs(mut file: SequenceFile) -> SequenceFile {
    for (name, index, held) in TAG_OF_INPUTS {
        let step = file
            .sequences
            .iter_mut()
            .find(|sequence| sequence.name == name)
            .and_then(|sequence| sequence.steps.get_mut(index))
            .unwrap_or_else(|| panic!("no step {index}: {name}"));
        assert_eq!(step.expect.status, 304, "{name}: the step changed");
        step.expect.status = 200;
        step.expect.empty_body = false;
        step.expect.etag = Some(format!("differs:{held}"));
    }
    file
}

/// A client whose every request, the body read included, ends at the guard [`test_timeout`].
fn http_client() -> reqwest::Client {
    reqwest::Client::builder()
        .timeout(test_timeout())
        .build()
        .unwrap()
}

fn shared(path: &str) -> PathBuf {
    Path::new(env!("CARGO_MANIFEST_DIR"))
        .join("../../provider_tests")
        .join(path)
}

fn read(path: &str) -> String {
    std::fs::read_to_string(shared(path)).unwrap()
}

fn parsed<T: DeserializeOwned>(path: &str) -> T {
    serde_json::from_str(&read(path)).unwrap()
}

fn scenario_key() -> String {
    let bytes = base64::engine::general_purpose::STANDARD
        .decode(SCENARIO_KEY_B64)
        .unwrap();
    String::from_utf8(bytes).unwrap()
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct Source {
    #[serde(rename = "repository")]
    _repository: String,
    commit: String,
    #[serde(rename = "rewritten")]
    _rewritten: String,
    files: BTreeMap<String, String>,
}

/// Every file below `dir`, as a path relative to `provider_tests/`.
fn files_below(dir: &str, found: &mut Vec<String>) {
    for entry in std::fs::read_dir(shared(dir)).unwrap() {
        let entry = entry.unwrap();
        let path = format!("{dir}/{}", entry.file_name().to_str().unwrap());
        if entry.file_type().unwrap().is_dir() {
            files_below(&path, found);
        } else {
            found.push(path);
        }
    }
}

#[test]
fn copied_files_are_as_source_json_records_them() {
    let source: Source = parsed("SOURCE.json");
    assert_eq!(source.commit.len(), 40, "commit");

    let mut copied = vec!["bootstrap.yaml".to_owned(), "flags.yaml".to_owned()];
    files_below("ofrep-document", &mut copied);
    files_below("ofrep-scenarios", &mut copied);
    copied.sort();
    let listed: Vec<String> = source.files.keys().cloned().collect();
    assert_eq!(copied, listed, "files in SOURCE.json");

    let key = scenario_key();
    for (path, want) in &source.files {
        let text = read(path);
        let mut digest = String::new();
        for byte in Sha256::digest(text.as_bytes()) {
            write!(digest, "{byte:02x}").unwrap();
        }
        assert_eq!(&digest, want, "{path} was edited: copy it again");
        assert!(!text.contains(&key), "{path} holds the plain test key");
    }
}

/// The relay process, with its store and output in a directory of its own.
struct Relay {
    child: Child,
    api: String,
    log: PathBuf,
    _dir: tempfile::TempDir,
}

impl Relay {
    /// Start the relay with `provider_tests/bootstrap.yaml` over the file store `store`, and wait until it is ready.
    /// The relay listens on every address and `free_port` looks at loopback only: a port that another address holds is
    /// worth another start, with other ports.
    async fn start(store: &Path, poll: &str, admin_keys: &[String]) -> Self {
        let mut attempt = 1;
        loop {
            match Self::start_once(store, poll, admin_keys).await {
                Ok(relay) => return relay,
                Err(log) if attempt < START_ATTEMPTS && log.contains(PORT_TAKEN) => {
                    attempt = attempt.saturating_add(1);
                }
                Err(log) => panic!("relay not ready:\n{log}"),
            }
        }
    }

    /// One start; the error is the log of a relay that did not get ready.
    async fn start_once(store: &Path, poll: &str, admin_keys: &[String]) -> Result<Self, String> {
        let dir = tempfile::tempdir().unwrap();
        let (api, ops) = (format!(":{}", free_port()), format!(":{}", free_port()));
        let mut config = read("bootstrap.yaml");
        let replacements = [
            (r#"address: ":1031""#, format!(r#"address: "{api}""#)),
            (r#"address: ":2031""#, format!(r#"address: "{ops}""#)),
            (
                "path: ./openfeature/provider_tests/store",
                format!("path: {}", store.display()),
            ),
            ("pollInterval: 1s", format!("pollInterval: {poll}")),
        ];
        for (from, to) in replacements {
            assert_eq!(config.matches(from).count(), 1, "bootstrap.yaml: {from}");
            config = config.replace(from, &to);
        }
        if !admin_keys.is_empty() {
            writeln!(config, "auth:\n  adminKeys: [{}]", admin_keys.join(", ")).unwrap();
        }
        let path = dir.path().join("bootstrap.yaml");
        std::fs::write(&path, config).unwrap();

        let log = dir.path().join("relay.log");
        let file = File::create(&log).unwrap();
        let mut command = Command::new(env!("CARGO_BIN_EXE_semaffore"));
        for (name, _) in std::env::vars_os() {
            if name
                .to_str()
                .is_some_and(|name| name.starts_with("SEMAPHORE_") || name.starts_with("OTEL_"))
            {
                command.env_remove(name);
            }
        }
        let child = command
            .env("SEMAPHORE_CONFIG", &path)
            .stdout(Stdio::from(file.try_clone().unwrap()))
            .stderr(Stdio::from(file))
            .spawn()
            .unwrap();
        let mut relay = Self {
            child,
            api: format!("http://127.0.0.1{api}"),
            log,
            _dir: dir,
        };

        let client = http_client();
        let ready = wait_until(TICK, async || {
            if relay.child.try_wait().unwrap().is_some() {
                return true;
            }
            // another process may hold a port this one failed to bind: its own log lines first
            let logged = std::fs::read_to_string(&relay.log).unwrap();
            [&api, &ops]
                .iter()
                .all(|address| logged.contains(&format!(r#""address":"{address}""#)))
                && client
                    .get(format!("http://127.0.0.1{ops}/readyz"))
                    .send()
                    .await
                    .is_ok_and(|response| response.status() == StatusCode::OK)
        })
        .await;
        if ready && relay.child.try_wait().unwrap().is_none() {
            Ok(relay)
        } else {
            Err(std::fs::read_to_string(&relay.log).unwrap())
        }
    }

    /// SIGTERM, and the relay must end by itself.
    async fn stop(mut self) {
        let target = signal_target(self.child.id()).unwrap();
        let sent = Command::new("kill")
            .args(["-TERM", &target.to_string()])
            .status()
            .unwrap();
        assert!(sent.success(), "kill");
        let ended = wait_until(TICK, async || self.child.try_wait().unwrap().is_some()).await;
        assert!(
            ended,
            "the relay did not end on SIGTERM and was killed: {}",
            self.log_of()
        );
    }

    /// The output of the process so far, for the message of a failed check.
    fn log_of(&self) -> String {
        let log = std::fs::read_to_string(&self.log).unwrap_or_else(|error| error.to_string());
        format!("log of the relay at {}:\n{log}", self.api)
    }
}

impl Drop for Relay {
    fn drop(&mut self) {
        let _ = self.child.kill();
        let _ = self.child.wait();
    }
}

struct Answer {
    status: u16,
    etag: Option<String>,
    content_type: Option<String>,
    body: Vec<u8>,
}

impl Answer {
    fn to_check(&self, single: bool) -> ofrep_document::Response<'_> {
        ofrep_document::Response {
            single,
            status: self.status,
            etag: self.etag.as_deref(),
            content_type: self.content_type.as_deref(),
            body: &self.body,
        }
    }

    fn object(&self) -> Map<String, Value> {
        serde_json::from_slice(&self.body).unwrap()
    }
}

/// One evaluation: the bulk route, or the route of the flag `single`.
struct Call<'a> {
    /// Names the step in a panic.
    at: &'a str,
    base: &'a str,
    single: Option<&'a str>,
    key: &'a str,
    context: &'a Value,
    if_none_match: Option<String>,
    query: Vec<(String, String)>,
}

impl Call<'_> {
    async fn send(&self, client: &reqwest::Client) -> Answer {
        let mut url = Url::parse(self.base).unwrap();
        url.path_segments_mut()
            .unwrap()
            .extend(["ofrep", "v1", "evaluate", "flags"])
            .extend(self.single);
        for (name, value) in &self.query {
            url.query_pairs_mut().append_pair(name, value);
        }
        let mut request = client
            .post(url)
            .header("content-type", "application/json")
            .body(json!({ "context": self.context }).to_string());
        if !self.key.is_empty() {
            request = request.header("x-api-key", self.key);
        }
        if let Some(tag) = &self.if_none_match {
            request = request.header("if-none-match", tag);
        }
        let response = request
            .send()
            .await
            .unwrap_or_else(|error| panic!("{}: {error}", self.at));
        Answer::read(response, self.single.is_some(), self.at).await
    }
}

impl Answer {
    /// The answer as sent, checked against the OFREP document.
    async fn read(response: reqwest::Response, single: bool, at: &str) -> Self {
        let header = |name: &str| {
            response.headers().get(name).map(|value| {
                let text = value
                    .to_str()
                    .unwrap_or_else(|error| panic!("{at}: {name}: {error}"));
                text.to_owned()
            })
        };
        let (etag, content_type) = (header("etag"), header("content-type"));
        let status = response.status().as_u16();
        let body = response
            .bytes()
            .await
            .unwrap_or_else(|error| panic!("{at}: {error}"))
            .to_vec();
        let answer = Self {
            status,
            etag,
            content_type,
            body,
        };
        let checked = ofrep_document::check(&answer.to_check(single));
        assert_eq!(checked, Ok(()), "{at}: against the OFREP document");
        answer
    }
}

/// The items of a bulk answer by flag key.
fn items(body: &Map<String, Value>) -> BTreeMap<String, Map<String, Value>> {
    body.get("flags")
        .and_then(Value::as_array)
        .into_iter()
        .flatten()
        .filter_map(Value::as_object)
        .map(|item| (item["key"].as_str().unwrap().to_owned(), item.clone()))
        .collect()
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct ScenarioFile {
    #[serde(rename = "description")]
    _description: String,
    scenarios: Vec<Scenario>,
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields, rename_all = "camelCase")]
struct Scenario {
    name: String,
    flag: String,
    context: Value,
    status: u16,
    body: Map<String, Value>,
    #[serde(default)]
    absent: Vec<String>,
    #[serde(default)]
    metadata: Map<String, Value>,
    #[serde(default)]
    absent_metadata: Vec<String>,
    bulk: Bulk,
    #[serde(rename = "source")]
    _source: Origin,
    #[serde(rename = "basis")]
    _basis: String,
}

#[derive(Deserialize)]
#[serde(rename_all = "lowercase")]
enum Bulk {
    Same,
    Error,
    Omitted,
}

#[derive(Deserialize)]
#[serde(rename_all = "lowercase")]
enum Origin {
    Spec,
    Provider,
    Relay,
}

/// What `scenario` expects of one result and `got` does not have.
fn field_failures(got: &Map<String, Value>, scenario: &Scenario) -> Vec<String> {
    let mut failures = Vec::new();
    for (field, want) in &scenario.body {
        if got.get(field) != Some(want) {
            failures.push(format!("{field}: want {want}, got {:?}", got.get(field)));
        }
    }
    for field in &scenario.absent {
        if got.contains_key(field) {
            failures.push(format!("{field} must be absent"));
        }
    }
    let metadata = got.get("metadata").and_then(Value::as_object);
    for (name, want) in &scenario.metadata {
        let found = metadata.and_then(|map| map.get(name));
        if found != Some(want) {
            failures.push(format!("metadata {name}: want {want}, got {found:?}"));
        }
    }
    for name in &scenario.absent_metadata {
        if metadata.is_some_and(|map| map.contains_key(name)) {
            failures.push(format!("metadata {name} must be absent"));
        }
    }
    failures
}

/// Where the single answer and the bulk item of the flag differ.
fn agreement_failures(
    mut single: Map<String, Value>,
    item: Option<&Map<String, Value>>,
    status: u16,
) -> Vec<String> {
    let Some(item) = item else {
        return if status == 404 {
            Vec::new()
        } else {
            vec!["no bulk item".to_owned()]
        };
    };
    if status == 404 {
        return vec!["a bulk item for a flag that is not found".to_owned()];
    }
    // the cacheable keys are a hint of the single evaluation only
    if let Some(Value::Object(metadata)) = single.get_mut("metadata") {
        metadata.remove("semaphore_cacheable");
        metadata.remove("gofeatureflag_cacheable");
        if metadata.is_empty() {
            single.remove("metadata");
        }
    }
    let fields: &[&str] = if status == 200 {
        &["value", "variant", "reason", "metadata"]
    } else {
        &["errorCode", "value"]
    };
    fields
        .iter()
        .filter(|field| single.get(**field) != item.get(**field))
        .map(|field| format!("single and bulk differ in {field}"))
        .collect()
}

/// A copy of the committed store with the key in place of the placeholder.
fn scenario_store() -> tempfile::TempDir {
    let store = tempfile::tempdir().unwrap();
    for path in ["flags/integration.yaml", "flagsets/integration.yaml"] {
        let to = store.path().join(path);
        std::fs::create_dir_all(to.parent().unwrap()).unwrap();
        let text = read(&format!("ofrep-scenarios/store/{path}"));
        std::fs::write(to, text.replace(PLACEHOLDER, &scenario_key())).unwrap();
    }
    store
}

#[tokio::test]
async fn every_scenario_single_and_bulk() {
    let file: ScenarioFile = parsed("ofrep-scenarios/scenarios.json");
    let store = scenario_store();
    let relay = Relay::start(store.path(), "1h", &[]).await;
    let client = http_client();
    let key = scenario_key();
    let mut failures = Vec::new();
    let mut ran = 0;
    for scenario in &file.scenarios {
        let mut call = Call {
            at: &scenario.name,
            base: &relay.api,
            single: Some(&scenario.flag),
            key: &key,
            context: &scenario.context,
            if_none_match: None,
            query: Vec::new(),
        };
        let single = call.send(&client).await;
        call.single = None;
        let bulk = call.send(&client).await;
        let name = &scenario.name;
        if single.status != scenario.status || bulk.status != 200 {
            failures.push(format!(
                "{name}: status {} (want {}), bulk {}",
                single.status, scenario.status, bulk.status
            ));
            continue;
        }
        let answer = single.object();
        let found = items(&bulk.object());
        let item = found.get(&scenario.flag);
        let mut wrong = field_failures(&answer, scenario);
        wrong.extend(agreement_failures(answer, item, scenario.status));
        match (&scenario.bulk, item) {
            (Bulk::Omitted, None) => {}
            (Bulk::Same, Some(item)) => wrong.extend(field_failures(item, scenario)),
            (Bulk::Error, Some(item)) => {
                if item.get("errorCode") != scenario.body.get("errorCode")
                    || item.contains_key("value")
                {
                    wrong.push(format!("bulk error item {item:?}"));
                }
            }
            (Bulk::Omitted, Some(item)) => wrong.push(format!("bulk has the item {item:?}")),
            (Bulk::Same | Bulk::Error, None) => wrong.push("no bulk item".to_owned()),
        }
        failures.extend(wrong.into_iter().map(|what| format!("{name}: {what}")));
        ran += 1;
    }
    if !failures.is_empty() {
        failures.push(relay.log_of());
    }
    relay.stop().await;
    assert!(failures.is_empty(), "{}", failures.join("\n"));
    assert_eq!(ran, SCENARIOS, "scenarios run");
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct SequenceFile {
    #[serde(rename = "description")]
    _description: String,
    documents: BTreeMap<String, String>,
    contexts: BTreeMap<String, Value>,
    sequences: Vec<Sequence>,
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct Sequence {
    name: String,
    #[serde(rename = "source")]
    _source: Origin,
    #[serde(rename = "basis")]
    _basis: String,
    #[serde(default)]
    relays: BTreeMap<String, RelayOptions>,
    store: Vec<FlagSet>,
    steps: Vec<Step>,
}

#[derive(Deserialize, Default)]
#[serde(deny_unknown_fields, rename_all = "camelCase")]
struct RelayOptions {
    poll: Option<String>,
    #[serde(default)]
    admin_keys: Vec<String>,
    /// The relay advertises its change stream: not served here.
    #[serde(default, rename = "stream")]
    _stream: bool,
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct FlagSet {
    name: String,
    document: String,
    keys: Vec<String>,
}

#[derive(Deserialize, Debug)]
#[serde(rename_all = "lowercase")]
enum Do {
    Request,
    Publish,
    Connect,
    Event,
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields, rename_all = "camelCase")]
struct Step {
    r#do: Do,
    #[serde(default)]
    relay: String,
    #[serde(default)]
    key: String,
    single: Option<String>,
    #[serde(default)]
    context: String,
    if_none_match: Option<String>,
    #[serde(default)]
    query: BTreeMap<String, String>,
    save: Option<String>,
    #[serde(rename = "stream")]
    _stream: Option<String>,
    #[serde(default)]
    store: Vec<FlagSet>,
    #[serde(default)]
    expect: Expect,
    #[serde(default)]
    eventually: bool,
}

#[derive(Deserialize, Default)]
#[serde(deny_unknown_fields, rename_all = "camelCase")]
struct Expect {
    #[serde(default)]
    status: u16,
    etag: Option<String>,
    #[serde(default)]
    empty_body: bool,
    #[serde(default)]
    values: BTreeMap<String, Value>,
    #[serde(default)]
    reasons: BTreeMap<String, String>,
    #[serde(default)]
    flag_metadata: BTreeMap<String, Map<String, Value>>,
    #[serde(default)]
    absent: Vec<String>,
    #[serde(default)]
    no_value: Vec<String>,
    error_code: Option<String>,
    event_streams: Option<Streams>,
    metadata: Option<Metadata>,
}

#[derive(Deserialize, Clone, Copy)]
#[serde(rename_all = "lowercase")]
enum Streams {
    Url,
    Absent,
}

#[derive(Deserialize)]
#[serde(rename_all = "lowercase")]
enum Metadata {
    Absent,
}

/// A file store that a sequence publishes generations to.
struct LiveStore {
    dir: tempfile::TempDir,
    /// Unix seconds of the last publish: the date of the configuration a relay makes of it.
    published: u64,
    sets: Vec<String>,
}

impl LiveStore {
    fn new() -> Self {
        Self {
            dir: tempfile::tempdir().unwrap(),
            published: 0,
            sets: Vec::new(),
        }
    }

    /// Write a file aside and rename it, so a relay never reads half of it, dated [`Self::published`].
    fn put(&self, at: &str, key: &str, content: &str) {
        self.write(key, content)
            .unwrap_or_else(|error| panic!("{at}: writing {key}: {error}"));
    }

    fn write(&self, key: &str, content: &str) -> std::io::Result<()> {
        let full = self.dir.path().join(key);
        if let Some(parent) = full.parent() {
            std::fs::create_dir_all(parent)?;
        }
        let aside = full.with_extension("tmp");
        std::fs::write(&aside, content)?;
        let date = UNIX_EPOCH
            .checked_add(Duration::from_secs(self.published))
            .ok_or_else(|| std::io::Error::other("the date is out of range"))?;
        File::options()
            .write(true)
            .open(&aside)?
            .set_modified(date)?;
        std::fs::rename(aside, full)
    }

    /// Publish the next generation; `at` names the step in a panic.
    fn publish(&mut self, at: &str, sets: &[FlagSet], documents: &BTreeMap<String, String>) {
        let now = SystemTime::now()
            .duration_since(UNIX_EPOCH)
            .unwrap_or_else(|error| panic!("{at}: the clock: {error}"))
            .as_secs();
        // two generations are told apart by their dates: each at least a second after the one before
        self.published = now.max(self.published.saturating_add(1));
        for set in sets {
            self.put(
                at,
                &format!("flags/{}.yaml", set.name),
                named(documents, &set.document, at, "document"),
            );
        }
        for set in sets {
            let name = &set.name;
            let keys = if set.keys.is_empty() {
                "public: true\n".to_owned()
            } else {
                format!("apiKeys: [{}]\n", set.keys.join(", "))
            };
            self.put(
                at,
                &format!("flagsets/{name}.yaml"),
                &format!("name: {name}\n{keys}flags:\n  - {{key: flags/{name}.yaml}}\n"),
            );
        }
        for gone in &self.sets {
            if sets.iter().all(|set| &set.name != gone) {
                std::fs::remove_file(self.dir.path().join(format!("flagsets/{gone}.yaml")))
                    .unwrap_or_else(|error| panic!("{at}: removing the flag set {gone}: {error}"));
            }
        }
        self.sets = sets.iter().map(|set| set.name.clone()).collect();
    }
}

/// A saved response tag, or the fields of a change notification.
type Saved = BTreeMap<String, BTreeMap<&'static str, String>>;

/// The entry `name` of `map`; without it, a panic that names the step `at` and the `kind` of entry.
fn named<'a, T>(map: &'a BTreeMap<String, T>, name: &str, at: &str, kind: &str) -> &'a T {
    map.get(name)
        .unwrap_or_else(|| panic!("{at}: no {kind} {name:?}"))
}

/// `$name` is the tag of a saved response, `$name.etag` and `$name.lastModified` the fields of an event.
fn resolve(vars: &Saved, text: &str, at: &str) -> String {
    let Some(name) = text.strip_prefix('$') else {
        return text.to_owned();
    };
    let (name, field) = name.split_once('.').unwrap_or((name, "etag"));
    named(vars, name, at, "saved value")
        .get(field)
        .unwrap_or_else(|| panic!("{at}: no field {field:?} saved as {name:?}"))
        .clone()
}

fn etag_failure(got: Option<&str>, want: &str, vars: &Saved) -> Option<String> {
    // a name that nothing was saved as fails the step, which the caller names
    let saved = |name: &str| {
        vars.get(name)
            .and_then(|fields| fields.get("etag"))
            .map(String::as_str)
    };
    let holds = if want == "present" {
        got.is_some_and(|tag| !tag.is_empty())
    } else if let Some(name) = want.strip_prefix("same:") {
        saved(name).is_some() && got == saved(name)
    } else if let Some(name) = want.strip_prefix("differs:") {
        saved(name).is_some_and(|saved| got.is_some_and(|tag| !tag.is_empty() && tag != saved))
    } else {
        false
    };
    (!holds).then(|| format!("ETag {got:?}, want {want}"))
}

/// What `step` expects and `answer` does not have.
fn step_failures(
    answer: &Answer,
    step: &Step,
    streams: Option<Streams>,
    vars: &Saved,
) -> Vec<String> {
    let want = &step.expect;
    if answer.status != want.status {
        let body = String::from_utf8_lossy(&answer.body);
        return vec![format!(
            "status {}, want {}: {body}",
            answer.status, want.status
        )];
    }
    let mut failures = Vec::new();
    if want.empty_body && !answer.body.is_empty() {
        failures.push("the body is not empty".to_owned());
    }
    if let Some(tag) = &want.etag {
        failures.extend(etag_failure(answer.etag.as_deref(), tag, vars));
    }
    if answer.body.is_empty() {
        // no field of the step can be checked: only a step that expects no body passes so
        if !want.empty_body {
            failures.push("the body is empty".to_owned());
        }
        return failures;
    }
    let body = answer.object();
    let found = step.single.as_ref().map_or_else(
        || items(&body),
        |flag| BTreeMap::from([(flag.clone(), body.clone())]),
    );
    failures.extend(flag_failures(&found, want));
    failures.extend(response_failures(&body, want));
    failures.extend(stream_failure(&body, streams));
    failures
}

/// What `want` expects of the flags in `found`, by name, and they do not have.
fn flag_failures(found: &BTreeMap<String, Map<String, Value>>, want: &Expect) -> Vec<String> {
    let mut failures = Vec::new();
    let field = |flag: &str, name: &str| found.get(flag).and_then(|item| item.get(name));
    for (flag, value) in &want.values {
        if field(flag, "value") != Some(value) {
            failures.push(format!("{flag}: want {value}, got {:?}", found.get(flag)));
        }
    }
    for flag in &want.absent {
        if found.contains_key(flag) {
            failures.push(format!("{flag} is in the response"));
        }
    }
    for flag in &want.no_value {
        if !found.contains_key(flag) || field(flag, "value").is_some_and(|value| !value.is_null()) {
            failures.push(format!("{flag} is missing or has a value"));
        }
    }
    for (flag, reason) in &want.reasons {
        if field(flag, "reason").and_then(Value::as_str) != Some(reason) {
            failures.push(format!("{flag}: want the reason {reason}"));
        }
    }
    for (flag, entries) in &want.flag_metadata {
        for (name, value) in entries {
            let got = field(flag, "metadata").and_then(|metadata| metadata.get(name));
            if got != Some(value) {
                failures.push(format!("{flag} metadata {name}: want {value}, got {got:?}"));
            }
        }
    }
    failures
}

/// What `want` expects of the response level and `body` does not have.
fn response_failures(body: &Map<String, Value>, want: &Expect) -> Vec<String> {
    let mut failures = Vec::new();
    if let Some(code) = &want.error_code
        && body.get("errorCode").and_then(Value::as_str) != Some(code)
    {
        failures.push(format!("errorCode, want {code}"));
    }
    if matches!(want.metadata, Some(Metadata::Absent)) && body.contains_key("metadata") {
        failures.push("the response has metadata".to_owned());
    }
    failures
}

fn stream_failure(body: &Map<String, Value>, streams: Option<Streams>) -> Option<String> {
    match streams {
        None => None,
        Some(Streams::Absent) => body
            .contains_key("eventStreams")
            .then(|| "the response advertises a stream".to_owned()),
        Some(Streams::Url) => Some("eventStreams is not served".to_owned()),
    }
}

#[rstest]
#[case::flag_metadata_expected(
    json!({"do": "request", "expect": {"status": 200, "flagMetadata": {"f": {"a": 1}}}}),
    &["the body is empty"]
)]
#[case::empty_body_expected(
    json!({"do": "request", "expect": {"status": 200, "emptyBody": true}}),
    &[]
)]
fn an_empty_body_passes_only_a_step_that_expects_one(#[case] step: Value, #[case] want: &[&str]) {
    let step: Step = serde_json::from_value(step).unwrap();
    let answer = Answer {
        status: 200,
        etag: None,
        content_type: None,
        body: Vec::new(),
    };
    let got = step_failures(&answer, &step, None, &Saved::new());
    assert_eq!(got, want);
}

#[test]
#[should_panic(expected = "s [step 0]: no context \"gone\"")]
fn a_missing_context_names_the_step() {
    named(
        &BTreeMap::<String, Value>::new(),
        "gone",
        "s [step 0]",
        "context",
    );
}

#[test]
#[should_panic(expected = "s [step 0]: no saved value \"gone\"")]
fn a_missing_saved_value_names_the_step() {
    resolve(&Saved::new(), "$gone", "s [step 0]");
}

#[test]
#[should_panic(expected = "s [step 0]: no document \"gone\"")]
fn a_missing_document_names_the_step() {
    let set = FlagSet {
        name: "a".to_owned(),
        document: "gone".to_owned(),
        keys: Vec::new(),
    };
    LiveStore::new().publish("s [step 0]", &[set], &BTreeMap::new());
}

/// One answer for the document check.
struct Checked {
    single: bool,
    status: u16,
    etag: Option<&'static str>,
    content_type: &'static str,
    body: &'static str,
    want: Result<(), Violation>,
}

/// An answer of one flag with `body`, which the document takes.
fn answered(body: &'static str) -> Checked {
    Checked {
        single: true,
        status: 200,
        etag: None,
        content_type: "application/json; charset=utf-8",
        body,
        want: Ok(()),
    }
}

/// The same answer, which breaks the schema at `at`.
fn off_schema(body: &'static str, at: &str) -> Checked {
    Checked {
        want: Err(Violation::Schema(vec![at.to_owned()])),
        ..answered(body)
    }
}

#[rstest]
#[case::a_boolean(answered(r#"{"key":"f","reason":"STATIC","value":true}"#))]
#[case::a_whole_number_is_an_integer_and_a_float(answered(
    r#"{"key":"f","reason":"STATIC","value":3}"#
))]
#[case::an_array_as_an_object_value(answered(r#"{"key":"f","reason":"STATIC","value":[1]}"#))]
#[case::no_value(answered(r#"{"key":"f","reason":"DISABLED"}"#))]
#[case::a_null_value(off_schema(r#"{"key":"f","reason":"STATIC","value":null}"#, ""))]
#[case::a_reason_the_document_lacks(off_schema(
    r#"{"key":"f","reason":"ERROR","value":true}"#,
    "/reason"
))]
#[case::metadata_that_is_an_object(off_schema(
    r#"{"key":"f","reason":"STATIC","value":1,"metadata":{"a":{}}}"#,
    "/metadata/a"
))]
#[case::not_json_by_its_type(Checked {
    content_type: "text/plain",
    want: Err(Violation::ContentType),
    ..answered(r#"{"key":"f","reason":"STATIC","value":true}"#)
})]
#[case::a_status_the_document_lacks(Checked {
    status: 418,
    want: Err(Violation::Status),
    ..answered("")
})]
#[case::a_bulk_answer(Checked {
    single: false,
    etag: Some("\"a\""),
    ..answered(r#"{"flags":[{"key":"f","errorCode":"GENERAL"}]}"#)
})]
#[case::a_bulk_answer_without_a_tag(Checked {
    single: false,
    want: Err(Violation::Header("ETag".to_owned())),
    ..answered(r#"{"flags":[]}"#)
})]
fn the_document_check(#[case] case: Checked) {
    let got = ofrep_document::check(&ofrep_document::Response {
        single: case.single,
        status: case.status,
        etag: case.etag,
        content_type: Some(case.content_type),
        body: case.body.as_bytes(),
    });
    assert_eq!(got, case.want);
}

/// What no request of a test can make this relay answer, with the reason. Port of the Go list of exempt requirements.
const EXEMPT: [(&str, &str); 11] = [
    ("response /ofrep/v1/evaluate/flags/{key} 429", NO_RATE_LIMIT),
    ("response /ofrep/v1/evaluate/flags 429", NO_RATE_LIMIT),
    (
        "header /ofrep/v1/evaluate/flags/{key} 429 Retry-After",
        NO_RATE_LIMIT,
    ),
    (
        "header /ofrep/v1/evaluate/flags 429 Retry-After",
        NO_RATE_LIMIT,
    ),
    ("response /ofrep/v1/evaluate/flags/{key} 403", NO_FORBIDDEN),
    ("response /ofrep/v1/evaluate/flags 403", NO_FORBIDDEN),
    ("response /ofrep/v1/evaluate/flags/{key} 500", NO_FAULT),
    ("response /ofrep/v1/evaluate/flags 500", NO_FAULT),
    (
        "reason UNKNOWN",
        "no evaluation of a running relay ends with the reason UNKNOWN or OFFLINE",
    ),
    (
        "errorCode PARSE_ERROR",
        "flags that cannot be parsed are refused at the load, a body that cannot be parsed is INVALID_CONTEXT",
    ),
    (
        "errorCode GENERAL",
        "the router refuses a request without a flag key before the handler",
    ),
];
const NO_RATE_LIMIT: &str = "the relay has no rate limit";
const NO_FORBIDDEN: &str =
    "an admin key on a client route is answered as an unknown key (401), never 403";
const NO_FAULT: &str = "500 is for a fault of the relay, which no request provokes";

/// Every requirement of the pinned document is reached by a request here or is in [`EXEMPT`], so that a new version of
/// the document cannot be taken with silent gaps. Every answer is checked against the document by [`Call::send`].
#[tokio::test]
async fn every_requirement_of_the_document_is_reached() {
    let file: ScenarioFile = parsed("ofrep-scenarios/scenarios.json");
    let store = scenario_store();
    let relay = Relay::start(store.path(), "1h", &[]).await;
    let client = http_client();
    let key = scenario_key();
    let mut reached = BTreeSet::from(["param key".to_owned()]);

    let mut calls = Vec::new();
    for scenario in &file.scenarios {
        let at = scenario.name.as_str();
        calls.push((at, Some(scenario.flag.as_str()), &scenario.context));
        calls.push((at, None, &scenario.context));
    }
    for (at, single, context) in calls {
        let answer = Call {
            at,
            base: &relay.api,
            single,
            key: &key,
            context,
            if_none_match: None,
            query: Vec::new(),
        }
        .send(&client)
        .await;
        reached.extend(ofrep_document::reached(&answer.to_check(single.is_some())));
        reached.insert("security ApiKeyAuth".to_owned());
    }

    // what the scenarios do not send: a context that is none, no key, a bearer token, the tag and the sync parameters
    let user = json!({"targetingKey": "user-1"});
    let none = json!("x");
    let flag = Some(file.scenarios[0].flag.as_str());
    for single in [flag, None] {
        let mut call = Call {
            at: "a context that is none, then no key",
            base: &relay.api,
            single,
            key: &key,
            context: &none,
            if_none_match: None,
            query: Vec::new(),
        };
        let invalid = call.send(&client).await;
        call.context = &user;
        call.key = "";
        let refused = call.send(&client).await;
        for answer in [invalid, refused] {
            reached.extend(ofrep_document::reached(&answer.to_check(single.is_some())));
        }
    }
    let mut bulk = Call {
        at: "the tag and the sync parameters",
        base: &relay.api,
        single: None,
        key: &key,
        context: &user,
        if_none_match: None,
        query: vec![
            ("flagConfigEtag".to_owned(), "stale".to_owned()),
            ("flagConfigLastModified".to_owned(), "1".to_owned()),
        ],
    };
    let first = bulk.send(&client).await;
    reached.extend(["param flagConfigEtag", "param flagConfigLastModified"].map(str::to_owned));
    bulk.if_none_match = first.etag.clone();
    let unchanged = bulk.send(&client).await;
    reached.insert("param If-None-Match".to_owned());
    reached.extend(ofrep_document::reached(&unchanged.to_check(false)));
    let bearer = client
        .post(format!("{}/ofrep/v1/evaluate/flags", relay.api))
        .header("content-type", "application/json")
        .bearer_auth(&key)
        .body(json!({ "context": user }).to_string())
        .send()
        .await
        .unwrap();
    let bearer = Answer::read(bearer, false, "a bearer token").await;
    assert_eq!(bearer.status, StatusCode::OK.as_u16(), "a bearer token");
    reached.insert("security BearerAuth".to_owned());
    relay.stop().await;

    let exempt: BTreeSet<String> = EXEMPT.iter().map(|(id, _)| (*id).to_owned()).collect();
    let defined = ofrep_document::requirements();
    let missed: Vec<&String> = defined
        .iter()
        .filter(|id| !reached.contains(*id) && !exempt.contains(*id))
        .collect();
    assert_eq!(missed, Vec::<&String>::new(), "not reached");
    let stale: Vec<&String> = exempt
        .iter()
        .filter(|id| reached.contains(*id) || !defined.contains(*id))
        .collect();
    assert_eq!(stale, Vec::<&String>::new(), "exempt for nothing");
}

/// The steps of a run by kind: requests, publishes, stream steps.
#[derive(Default, Debug, PartialEq, Eq)]
struct Ran {
    requests: usize,
    publishes: usize,
    stream: usize,
}

async fn run_sequence(sequence: &Sequence, file: &SequenceFile) -> (Ran, Vec<String>) {
    let mut run = SequenceRun::start(sequence, file).await;
    for (index, step) in sequence.steps.iter().enumerate() {
        let at = format!("{} [step {index}]", sequence.name);
        match step.r#do {
            Do::Publish => run.publish(&at, step),
            Do::Connect | Do::Event => run.stream_step(&at, step),
            Do::Request => run.request(&at, step).await,
        }
    }
    run.finish().await
}

/// One sequence in progress: its store, its relays and what its steps saved and found.
struct SequenceRun<'a> {
    name: &'a str,
    not_served: bool,
    file: &'a SequenceFile,
    client: reqwest::Client,
    store: LiveStore,
    relays: BTreeMap<String, Relay>,
    vars: Saved,
    ran: Ran,
    failures: Vec<String>,
}

impl<'a> SequenceRun<'a> {
    /// Publish the first generation of the store and start the relays of the sequence.
    async fn start(sequence: &'a Sequence, file: &'a SequenceFile) -> Self {
        let not_served = NOT_SERVED.contains(&sequence.name.as_str());
        let client = http_client();
        let mut store = LiveStore::new();
        store.publish(&sequence.name, &sequence.store, &file.documents);
        let default = BTreeMap::from([("a".to_owned(), RelayOptions::default())]);
        let options = if sequence.relays.is_empty() {
            &default
        } else {
            &sequence.relays
        };
        let mut relays = BTreeMap::new();
        for (name, options) in options {
            let poll = options.poll.as_deref().unwrap_or("1s");
            let relay = Relay::start(store.dir.path(), poll, &options.admin_keys).await;
            relays.insert(name.clone(), relay);
        }
        Self {
            name: &sequence.name,
            not_served,
            file,
            client,
            store,
            relays,
            vars: Saved::new(),
            ran: Ran::default(),
            failures: Vec::new(),
        }
    }

    fn publish(&mut self, at: &str, step: &Step) {
        self.store.publish(at, &step.store, &self.file.documents);
        self.ran.publishes = self.ran.publishes.saturating_add(1);
    }

    /// A step of a change stream, which is not served: an event still saves what it would have told.
    fn stream_step(&mut self, at: &str, step: &Step) {
        assert!(
            self.not_served,
            "{at}: {:?} is not in NOT_SERVED",
            step.r#do
        );
        if let (Do::Event, Some(name)) = (&step.r#do, &step.save) {
            let event = BTreeMap::from([
                ("etag", "never-published".to_owned()),
                ("lastModified", self.store.published.to_string()),
            ]);
            self.vars.insert(name.clone(), event);
        }
        self.ran.stream = self.ran.stream.saturating_add(1);
    }

    async fn request(&mut self, at: &str, step: &Step) {
        let streams = match step.expect.event_streams {
            Some(Streams::Url) if self.not_served => Some(Streams::Absent),
            other => other,
        };
        let vars = &self.vars;
        let call = Call {
            at,
            base: &named(&self.relays, &step.relay, at, "relay").api,
            single: step.single.as_deref(),
            key: &step.key,
            context: named(&self.file.contexts, &step.context, at, "context"),
            if_none_match: step
                .if_none_match
                .as_ref()
                .map(|tag| resolve(vars, tag, at)),
            query: step
                .query
                .iter()
                .map(|(name, value)| (name.clone(), resolve(vars, value, at)))
                .collect(),
        };
        let client = &self.client;
        if step.eventually {
            // what it still lacks at the bound is reported by the request below
            let _ = wait_until(TICK, async || {
                let answer = call.send(client).await;
                step_failures(&answer, step, streams, vars).is_empty()
            })
            .await;
        }
        let answer = call.send(client).await;
        let wrong = step_failures(&answer, step, streams, vars);
        self.failures
            .extend(wrong.into_iter().map(|what| format!("{at}: {what}")));
        if let Some(name) = &step.save {
            let tag = answer.etag.unwrap_or_default();
            self.vars
                .insert(name.clone(), BTreeMap::from([("etag", tag)]));
        }
        self.ran.requests = self.ran.requests.saturating_add(1);
    }

    async fn finish(mut self) -> (Ran, Vec<String>) {
        assert!(
            !self.not_served || self.ran.stream > 0,
            "{} needs no stream: take it out of NOT_SERVED",
            self.name
        );
        if !self.failures.is_empty() {
            self.failures
                .extend(self.relays.values().map(Relay::log_of));
        }
        for relay in self.relays.into_values() {
            relay.stop().await;
        }
        (self.ran, self.failures)
    }
}

/// One case of `every_sequence_step` for each sequence of the file, with its request, publish and stream steps. The
/// cases are listed too, for the check that the file holds no other sequence.
macro_rules! sequence_cases {
    ($($case:ident: $name:literal => ($requests:literal, $publishes:literal, $stream:literal),)*) => {
        const CASES: &[(&str, (usize, usize, usize))] =
            &[$(($name, ($requests, $publishes, $stream))),*];

        // each case has its own store and relays, and the cases run side by side: a publish is seen at the next poll,
        // a second of real time, so one after another the sequences would add up those waits
        #[rstest]
        $(#[case::$case($name, Ran { requests: $requests, publishes: $publishes, stream: $stream })])*
        #[tokio::test]
        async fn every_sequence_step(#[case] name: &str, #[case] steps: Ran) {
            let file = by_inputs(parsed("ofrep-scenarios/sequences.json"));
            let sequence = file
                .sequences
                .iter()
                .find(|sequence| sequence.name == name)
                .unwrap_or_else(|| panic!("no sequence: {name}"));
            let (ran, failures) = run_sequence(sequence, &file).await;
            assert!(failures.is_empty(), "{}", failures.join("\n"));
            assert_eq!(ran, steps, "steps run");
        }
    };
}

sequence_cases! {
    same_context_twice: "bulk ETag: the same context twice, and If-None-Match" => (3, 0, 0),
    flag_value_changed: "bulk ETag: a flag value changed and published" => (5, 1, 0),
    change_without_effect: "bulk ETag: a change that cannot affect the result of this context keeps the tag" => (5, 1, 0),
    change_outside_flag_list: "bulk ETag: a change outside the requested flag list keeps the tag" => (3, 1, 0),
    other_flag_set_and_reload: "bulk ETag: another flag set changing, and a reload with no change for this one" => (5, 1, 0),
    tag_of_another_context: "bulk ETag: a tag of one context never validates another context whose result differs" => (4, 0, 0),
    disabled_and_removed_flag: "bulk ETag: a disabled flag, and a removed flag" => (5, 2, 0),
    flag_sets_isolated: "flag sets are isolated, single and bulk" => (17, 0, 0),
    replica_behind: "a replica that is behind answers a change-triggered refetch from the new configuration" => (4, 1, 2),
    replica_behind_date_only: "a replica that is behind, notified with the date only" => (2, 1, 2),
    made_up_identity: "a made up configuration identity is answered with what the relay has" => (4, 0, 0),
    event_stream_loop: "the event stream loop: connect, change, notification, refetch" => (3, 2, 3),
    response_and_flag_metadata: "response level and flag metadata" => (1, 0, 0),
    keyless_flag_set_loop: "a keyless flag set follows the same loop" => (2, 1, 2),
}

/// A sequence of the file cannot be left without a case, nor a case without a sequence.
#[test]
fn every_sequence_has_a_case() {
    let file: SequenceFile = parsed("ofrep-scenarios/sequences.json");
    let mut held: Vec<&str> = file
        .sequences
        .iter()
        .map(|sequence| sequence.name.as_str())
        .collect();
    held.sort_unstable();
    let mut listed: Vec<&str> = CASES.iter().map(|(name, _)| *name).collect();
    listed.sort_unstable();
    assert_eq!(listed, held, "sequence_cases! and sequences.json");
    for name in NOT_SERVED {
        assert!(held.contains(&name), "NOT_SERVED names no sequence: {name}");
    }
    assert_eq!(listed.len(), SEQUENCES, "sequences");
    let total = CASES.iter().fold(
        (0_usize, 0_usize, 0_usize),
        |sum, (_, (requests, publishes, stream))| {
            (
                sum.0.saturating_add(*requests),
                sum.1.saturating_add(*publishes),
                sum.2.saturating_add(*stream),
            )
        },
    );
    assert_eq!(total, STEPS, "steps of all cases");
}
