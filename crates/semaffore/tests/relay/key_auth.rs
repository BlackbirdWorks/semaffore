//! Key authentication end to end: which request is served for which flag set states.
//!
//! `tests/fixtures/auth_states.jsonl` holds the expected answers. They were produced by running the Go relay
//! (`semaphore`, main) as a real relay (file connection) over each state below and sending each key to the single and
//! the bulk route; the Rust relay was run over the same states and answered the same status and body for every row.
//! A label stands for a key (`none` sends no key header, `blank` sends spaces only, `utf8` and `latin1` send the bytes
//! of `k` + e-acute + `y` as UTF-8 and as Latin-1 in `X-API-Key`, `b-utf8` and `b-latin1` the same as a bearer
//! token). The non-ASCII rows were produced the same way, with the keys sent as raw bytes.

use reqwest::header::HeaderValue;
use serde_json::Value;

use crate::{Rig, decode};

const K1: &str = "azE=";
const K2: &str = "azI=";
const WRONG: &str = "d3Jvbmc=";

const GOOD: &str = "f:\n  variations:\n    a: 1\n  defaultRule:\n    variation: a\n";
const OTHER: &str = "g:\n  variations:\n    a: 2\n  defaultRule:\n    variation: a\n";
const BAD: &str = "f:\n  variations:\n    a: 1\n  defaultRule:\n    variation: zz\n";

const ROWS: &str = include_str!("../fixtures/auth_states.jsonl");

const UNAUTHORIZED: &str = r#"{"message":"Unauthorized"}"#;
const MISSING: &str = r#"{"message":"missing value in request header"}"#;

fn set(name: &str, file: &str, keys: Option<&str>) -> String {
    // a set without keys says that it is public, with no `apiKeys` or an empty list
    let keys = keys.map_or_else(
        || "public: true\n".to_owned(),
        |keys| match keys {
            "" => "public: true\napiKeys: []\n".to_owned(),
            keys => format!("apiKeys: [{keys}]\n"),
        },
    );
    format!("name: {name}\n{keys}flags:\n  - key: {file}\n")
}

fn files(state: &str) -> Vec<(&'static str, String)> {
    let k1 = decode(K1);
    let k2 = decode(K2);
    let good = ("good.yaml", GOOD.to_owned());
    let other = ("good2.yaml", OTHER.to_owned());
    let bad = ("bad.yaml", BAD.to_owned());
    match state {
        "none" => vec![good],
        "refused-k1" => vec![("flagsets/s.yaml", set("s", "bad.yaml", Some(&k1))), bad],
        "refused-k1+served-k2" => vec![
            ("flagsets/s.yaml", set("s", "bad.yaml", Some(&k1))),
            ("flagsets/t.yaml", set("t", "good.yaml", Some(&k2))),
            bad,
            good,
        ],
        "refused-nokeys" => vec![("flagsets/s.yaml", set("s", "bad.yaml", None)), bad],
        "served-k2+refused-nokeys" => vec![
            ("flagsets/s.yaml", set("s", "bad.yaml", None)),
            ("flagsets/t.yaml", set("t", "good.yaml", Some(&k2))),
            bad,
            good,
        ],
        "public+refused-k1" => vec![
            ("flagsets/s.yaml", set("s", "bad.yaml", Some(&k1))),
            ("flagsets/t.yaml", set("t", "good.yaml", None)),
            bad,
            good,
        ],
        "badname-k1" => vec![
            ("flagsets/s.yaml", set("Bad_Name", "good.yaml", Some(&k1))),
            good,
        ],
        "emptykeys" => vec![("flagsets/s.yaml", set("s", "good.yaml", Some(""))), good],
        "dup-key" => vec![
            (
                "flagsets/s.yaml",
                set("s", "good.yaml", Some(&format!("{k1}, {k1}"))),
            ),
            good,
        ],
        "empty-key" => vec![
            (
                "flagsets/s.yaml",
                set("s", "good.yaml", Some(&format!("{k1}, \"\""))),
            ),
            good,
        ],
        "two-sets" => vec![
            ("flagsets/s.yaml", set("s", "good.yaml", Some(&k1))),
            ("flagsets/t.yaml", set("t", "good2.yaml", Some(&k2))),
            good,
            other,
        ],
        "public-only" => vec![("flagsets/t.yaml", set("t", "good2.yaml", None)), other],
        "utf8-key" => vec![
            (
                "flagsets/s.yaml",
                set("s", "good.yaml", Some(&utf8_key_text())),
            ),
            good,
        ],
        "two-sets-public" => vec![
            ("flagsets/s.yaml", set("s", "good.yaml", Some(&k1))),
            ("flagsets/t.yaml", set("t", "good2.yaml", None)),
            good,
            other,
        ],
        other => panic!("no state named {other}"),
    }
}

/// `k`, e-acute, `y` as UTF-8, built from bytes so that no non-ASCII key sits in the source.
const UTF8_KEY: [u8; 4] = [b'k', 0xC3, 0xA9, b'y'];
/// The same text as Latin-1.
const LATIN1_KEY: [u8; 3] = [b'k', 0xE9, b'y'];

fn utf8_key_text() -> String {
    String::from_utf8(UTF8_KEY.to_vec()).unwrap()
}

fn bearer(token: &[u8]) -> (&'static str, Vec<u8>) {
    ("Authorization", [b"Bearer ", token].concat())
}

/// The header (name and raw value) of a key label; `None` sends no header.
fn key_of(label: &str) -> Option<(&'static str, Vec<u8>)> {
    let x_api_key = |value: Vec<u8>| Some(("X-Api-Key", value));
    match label {
        "k1" => x_api_key(decode(K1).into_bytes()),
        "k2" => x_api_key(decode(K2).into_bytes()),
        "wrong" => x_api_key(decode(WRONG).into_bytes()),
        "blank" => x_api_key(b"   ".to_vec()),
        "utf8" => x_api_key(UTF8_KEY.to_vec()),
        "latin1" => x_api_key(LATIN1_KEY.to_vec()),
        "b-utf8" => Some(bearer(&UTF8_KEY)),
        "b-latin1" => Some(bearer(&LATIN1_KEY)),
        "none" => None,
        other => panic!("no key labelled {other}"),
    }
}

fn path_of(route: &str) -> &'static str {
    match route {
        "single" => "/ofrep/v1/evaluate/flags/f",
        "singleg" => "/ofrep/v1/evaluate/flags/g",
        "bulk" => "/ofrep/v1/evaluate/flags",
        other => panic!("no route named {other}"),
    }
}

/// What a 200 answer is reduced to in the fixture: the flag keys of a bulk answer, the key of a single one.
fn summary(route: &str, body: &str) -> String {
    let json: Value = serde_json::from_str(body).unwrap();
    if route == "bulk" {
        let mut keys: Vec<&str> = json["flags"]
            .as_array()
            .unwrap()
            .iter()
            .map(|flag| flag["key"].as_str().unwrap())
            .collect();
        keys.sort_unstable();
        format!("flags:{}", keys.join(","))
    } else {
        format!("key:{}", json["key"].as_str().unwrap())
    }
}

struct Answer {
    status: u16,
    want: String,
    body: String,
}

async fn ask(rig: &Rig, route: &str, header: Option<(&str, String)>) -> Answer {
    ask_raw(
        rig,
        route,
        header.map(|(name, value)| (name, value.into_bytes())),
    )
    .await
}

async fn ask_raw(rig: &Rig, route: &str, header: Option<(&str, Vec<u8>)>) -> Answer {
    let mut request = rig
        .client
        .post(rig.url(path_of(route)))
        .header("Content-Type", "application/json")
        .body(r#"{"context":{"targetingKey":"u"}}"#);
    if let Some((name, value)) = header {
        request = request.header(name, HeaderValue::from_bytes(&value).unwrap());
    }
    let response = request.send().await.unwrap();
    let status = response.status().as_u16();
    let body = response.text().await.unwrap();
    let want = if status == 200 {
        summary(route, &body)
    } else {
        body.trim().to_owned()
    };
    Answer { status, want, body }
}

struct Row {
    state: String,
    key: String,
    route: String,
    status: u16,
    want: String,
}

fn rows() -> Vec<Row> {
    ROWS.lines()
        .map(|line| {
            let json: Value = serde_json::from_str(line).unwrap();
            let text = |name: &str| json[name].as_str().unwrap().to_owned();
            Row {
                state: text("state"),
                key: text("key"),
                route: text("route"),
                status: u16::try_from(json["status"].as_u64().unwrap()).unwrap(),
                want: text("want"),
            }
        })
        .collect()
}

fn label(key: &str) -> &str {
    match key {
        "" => "none",
        "   " => "blank",
        other => other,
    }
}

/// Every flag set state, every key and both routes answer what the Go relay answers, status and body.
#[tokio::test]
async fn every_state_answers_what_the_go_relay_answers() {
    let rows = rows();
    let mut states: Vec<&str> = Vec::new();
    for row in &rows {
        if !states.contains(&row.state.as_str()) {
            states.push(row.state.as_str());
        }
    }
    assert_eq!(states.len(), 14, "the fixture covers fourteen states");
    let mut checked = 0;
    for state in states {
        let rig = Rig::start(&files(state), "").await;
        for row in rows.iter().filter(|row| row.state == state) {
            let name = format!("{state} / {} / {}", label(&row.key), row.route);
            let got = ask_raw(&rig, &row.route, key_of(label(&row.key))).await;
            assert_eq!(got.status, row.status, "{name}: {}", got.body);
            assert_eq!(got.want, row.want, "{name}");
            checked += 1;
        }
        rig.stop().await;
    }
    assert_eq!(checked, rows.len());
    assert_eq!(checked, 228);
}

/// A key that is sent is never answered 200 unless a served flag set has it; the 401 bodies are the fixed texts and
/// quote nothing of the request.
#[tokio::test]
async fn a_key_no_flag_set_has_never_gets_200_and_is_not_quoted() {
    let sent = [
        decode(WRONG),
        "k".to_owned(),
        format!("{}x", decode(K1)),
        decode(K1).to_uppercase(),
        format!("x{}", decode(K1)),
        "default".to_owned(),
        "*".to_owned(),
    ];
    for state in ["two-sets", "two-sets-public", "refused-k1+served-k2"] {
        let rig = Rig::start(&files(state), "").await;
        for key in &sent {
            for route in ["single", "singleg", "bulk"] {
                let name = format!("{state} / {key} / {route} (x-api-key)");
                let got = ask(&rig, route, Some(("X-Api-Key", key.clone()))).await;
                assert_eq!(got.status, 401, "{name}");
                assert_eq!(got.body.trim(), UNAUTHORIZED, "{name}");
                let name = format!("{state} / {key} / {route} (bearer)");
                let got = ask(
                    &rig,
                    route,
                    Some(("Authorization", format!("Bearer {key}"))),
                )
                .await;
                assert_eq!(got.status, 401, "{name}");
                assert_eq!(
                    got.body.trim(),
                    r#"{"message":"authenticating the API key: code=401, message=invalid key"}"#,
                    "{name}"
                );
            }
        }
        rig.stop().await;
    }
}

/// The key of one flag set reads that set and no other.
#[tokio::test]
async fn the_key_of_one_set_never_reads_another() {
    let rig = Rig::start(&files("two-sets"), "").await;
    let k1 = Some(("X-Api-Key", decode(K1)));
    let k2 = Some(("X-Api-Key", decode(K2)));
    let cases = [
        ("k1 reads f", "single", k1.clone(), 200, "key:f"),
        ("k1 does not read g", "singleg", k1.clone(), 404, ""),
        ("k1 bulk lists f only", "bulk", k1, 200, "flags:f"),
        ("k2 does not read f", "single", k2.clone(), 404, ""),
        ("k2 reads g", "singleg", k2.clone(), 200, "key:g"),
        ("k2 bulk lists g only", "bulk", k2, 200, "flags:g"),
    ];
    for (name, route, header, status, want) in cases {
        let got = ask(&rig, route, header).await;
        assert_eq!(got.status, status, "{name}: {}", got.body);
        if status == 200 {
            assert_eq!(got.want, want, "{name}");
        }
    }
    rig.stop().await;
}

/// An empty or whitespace key matches no flag set; a public set serves a request without a key, and only that.
#[tokio::test]
async fn an_empty_key_matches_nothing_and_only_a_public_set_serves_no_key() {
    for (state, public) in [
        ("empty-key", false),
        ("dup-key", false),
        ("emptykeys", true),
        ("two-sets", false),
        ("two-sets-public", true),
        ("none", false),
    ] {
        let rig = Rig::start(&files(state), "").await;
        for (name, header) in [
            ("blank", Some(("X-Api-Key", "   ".to_owned()))),
            (
                "blank bearer",
                Some(("Authorization", "Bearer    ".to_owned())),
            ),
            ("none", None),
        ] {
            let got = ask(&rig, "bulk", header).await;
            let name = format!("{state} / {name}");
            if public && !name.contains("bearer") {
                assert_eq!(got.status, 200, "{name}: {}", got.body);
            } else {
                assert_eq!(got.status, 401, "{name}: {}", got.body);
                assert!(
                    got.body.trim() == MISSING
                        || got.body.contains("invalid value in request header"),
                    "{name}: {}",
                    got.body
                );
            }
        }
        rig.stop().await;
    }
}

/// Nothing a request sends, and no key of the files, reaches a log line.
#[tokio::test]
async fn no_key_reaches_a_log() {
    let sink = crate::capture();
    let rig = Rig::start(&files("two-sets"), "").await;
    let sent = [decode(K1), decode(K2), decode(WRONG)];
    for key in &sent {
        for route in ["single", "bulk"] {
            ask(&rig, route, Some(("X-Api-Key", key.clone()))).await;
            ask(
                &rig,
                route,
                Some(("Authorization", format!("Bearer {key}"))),
            )
            .await;
        }
    }
    rig.stop().await;
    let logged = sink.text();
    for key in &sent {
        assert!(
            !logged.contains(key.as_str()),
            "a key is in the log: {logged}"
        );
    }
}
