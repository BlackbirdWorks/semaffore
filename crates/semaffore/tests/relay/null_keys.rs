//! `apiKeys` and `public` of a flag set file and who may read the set, as semaphore has it: a set is public only when
//! it says `public: true`; a file with other key settings is not served, not from its last good content either.

#![cfg(test)]

use crate::{Rig, capture, decode};

// The API key of the set, base64.
const KEY: &str = "c2V0LWtleQ==";
const FILE: &str = "flagsets/s.yaml";
const NULL: &str = "apiKeys must not contain a null entry";
const EMPTY: &str = "apiKeys must not contain an empty key";
const NOT_TEXT: &str = "apiKeys entries must be strings";
const TYPE: &str = "wrong type";
const BOTH: &str = "public: true cannot be combined with apiKeys";
const NONE: &str = "flag set has no API keys (add apiKeys or set public: true)";

fn set_file(keys: &str) -> String {
    format!(
        "name: s\n{}flags:\n  - key: f.yaml\n",
        keys.replace("KEY", &decode(KEY))
    )
}

async fn status(rig: &Rig, key: Option<&str>) -> u16 {
    let mut request = rig
        .client
        .post(format!("{}/ofrep/v1/evaluate/flags/f", rig.base))
        .header("content-type", "application/json")
        .body(r#"{"context":{"targetingKey":"user"}}"#);
    if let Some(key) = key {
        request = request.header("x-api-key", key);
    }
    request.send().await.unwrap().status().as_u16()
}

async fn readyz(rig: &Rig) -> (u16, String) {
    let response = rig
        .client
        .get(format!("{}/readyz", rig.base))
        .send()
        .await
        .unwrap();
    let code = response.status().as_u16();
    let body: serde_json::Value = serde_json::from_str(&response.text().await.unwrap()).unwrap();
    (code, body["state"].as_str().unwrap_or_default().to_owned())
}

/// Status without a key, with an empty key and with the key of the file.
async fn statuses(rig: &Rig) -> [u16; 3] {
    [
        status(rig, None).await,
        status(rig, Some("")).await,
        status(rig, Some(&decode(KEY))).await,
    ]
}

const PUBLIC: [u16; 3] = [200, 200, 401];
const KEYED: [u16; 3] = [401, 401, 200];
const NOT_SERVED: [u16; 3] = [401, 401, 401];

#[tokio::test]
async fn who_reads_a_set_by_the_form_of_its_api_keys() {
    struct Case {
        name: &'static str,
        keys: &'static str,
        want: [u16; 3],
        // the reason of the one `error` line of a refused file
        reason: Option<&'static str>,
    }
    let served = |name, keys, want| Case {
        name,
        keys,
        want,
        reason: None,
    };
    let refused = |name, keys, reason| Case {
        name,
        keys,
        want: NOT_SERVED,
        reason: Some(reason),
    };
    let cases = [
        served("a key", "apiKeys: [KEY]\n", KEYED),
        served(
            "a key, public false",
            "public: false\napiKeys: [KEY]\n",
            KEYED,
        ),
        served("public", "public: true\n", PUBLIC),
        served(
            "public, an empty list",
            "public: true\napiKeys: []\n",
            PUBLIC,
        ),
        served("public, null keys", "public: True\napiKeys: ~\n", PUBLIC),
        refused("absent", "", NONE),
        refused("null as the value", "apiKeys: null\n", NONE),
        refused("an empty list", "apiKeys: []\n", NONE),
        refused("public false", "public: false\n", NONE),
        refused("public null", "public: null\n", NONE),
        refused("public with a key", "public: true\napiKeys: [KEY]\n", BOTH),
        refused("public quoted", "public: \"true\"\n", TYPE),
        refused("public yes", "public: yes\n", TYPE),
        refused("public one", "public: 1\n", TYPE),
        refused("keys no list", "apiKeys: KEY\n", TYPE),
        refused("a null entry", "apiKeys: [~]\n", NULL),
        refused("a bare dash", "apiKeys:\n  -\n", NULL),
        refused("a null after a key", "apiKeys: [KEY, ~]\n", NULL),
        refused(
            "public and a null entry",
            "public: true\napiKeys: [~]\n",
            NULL,
        ),
        refused("an empty text", "apiKeys: [\"\"]\n", EMPTY),
        refused("a blank text", "apiKeys: [KEY, \"  \"]\n", EMPTY),
        refused("a number", "apiKeys: [KEY, 12]\n", NOT_TEXT),
        refused("a date", "apiKeys: [2030-01-01]\n", NOT_TEXT),
        refused("a boolean", "apiKeys: [true]\n", NOT_TEXT),
        refused("a list", "apiKeys: [[KEY]]\n", NOT_TEXT),
    ];
    for case in cases {
        let sink = capture();
        let files = [(FILE, set_file(case.keys)), ("f.yaml", flag())];
        let mut rig = Box::pin(Rig::start(&files, "")).await;
        let want_state = if case.want == NOT_SERVED {
            "degraded"
        } else {
            "serving"
        };
        // a later pass takes the unchanged file from the cache of the loader
        for pass in ["first load", "second pass", "third pass"] {
            assert_eq!(statuses(&rig).await, case.want, "{}: {pass}", case.name);
            assert_eq!(
                readyz(&rig).await,
                (200, want_state.to_owned()),
                "{}: {pass}",
                case.name
            );
            Box::pin(rig.loader.pass()).await;
        }
        let log = sink.text();
        let lines: Vec<&str> = log.lines().filter(|line| line.contains("ERROR")).collect();
        assert_eq!(
            lines.len(),
            usize::from(case.reason.is_some()),
            "{}: {log}",
            case.name
        );
        for line in lines {
            let reason = case.reason.unwrap_or_default();
            assert!(line.contains(reason), "{}: {line}", case.name);
            assert!(line.contains("s.yaml"), "{}: {line}", case.name);
        }
        assert!(
            !log.contains(&decode(KEY)),
            "{}: a key is logged",
            case.name
        );
        rig.stop().await;
    }
}

/// A reload of a served set to refused key settings takes it away, and no later content that is broken in another way
/// brings the old one back; the fixed file is served again.
#[tokio::test]
async fn a_reload_to_refused_key_settings_takes_the_set_away() {
    struct Case {
        name: &'static str,
        before: &'static str,
        want_before: [u16; 3],
        after: &'static str,
    }
    let case = |name, before, want_before, after| Case {
        name,
        before,
        want_before,
        after,
    };
    let keyed = "apiKeys: [KEY]\n";
    let public = "public: true\n";
    let cases = [
        case("a null beside the key", keyed, KEYED, "apiKeys: [KEY, ~]\n"),
        case("only a null", keyed, KEYED, "apiKeys: [~]\n"),
        case("the keys removed", keyed, KEYED, ""),
        case(
            "a number beside the key",
            keyed,
            KEYED,
            "apiKeys: [KEY, 1]\n",
        ),
        case(
            "public beside the key",
            keyed,
            KEYED,
            "public: true\napiKeys: [KEY]\n",
        ),
        case("public no more", public, PUBLIC, "apiKeys: []\n"),
        case("public misspelt", public, PUBLIC, "public: yes\n"),
    ];
    for case in cases {
        let files = [(FILE, set_file(case.before)), ("f.yaml", flag())];
        let mut rig = Box::pin(Rig::start(&files, "")).await;
        assert_eq!(statuses(&rig).await, case.want_before, "{}", case.name);
        let steps = [
            ("reload", set_file(case.after), NOT_SERVED),
            ("broken after it", "name: [\n".to_owned(), NOT_SERVED),
            ("fixed", set_file(case.before), case.want_before),
        ];
        for (step, text, want) in steps {
            std::fs::write(rig.dir.path().join(FILE), text).unwrap();
            for pass in ["first", "second"] {
                Box::pin(rig.loader.pass()).await;
                assert_eq!(statuses(&rig).await, want, "{}: {step}, {pass}", case.name);
            }
        }
        rig.stop().await;
    }
}

/// `statuses` of the two routes of an in-process provider: the change hashes, then the flag configuration.
async fn provider_statuses(rig: &Rig) -> [[u16; 3]; 2] {
    let key = decode(KEY);
    let mut all = [[0; 3]; 2];
    for (route, answers) in all.iter_mut().enumerate() {
        for (who, answer) in [None, Some(""), Some(key.as_str())]
            .into_iter()
            .zip(answers)
        {
            let mut request = if route == 0 {
                rig.client.get(rig.url("/v1/flag/change"))
            } else {
                rig.client.post(rig.url("/v1/flag/configuration"))
            };
            if let Some(who) = who {
                request = request.header("x-api-key", who);
            }
            *answer = request.send().await.unwrap().status().as_u16();
        }
    }
    all
}

/// An in-process provider reads what OFREP reads: a public set without a key, and nothing of a refused file.
#[tokio::test]
async fn an_in_process_provider_reads_no_refused_set() {
    for (name, keys, want) in [
        ("keyed", "apiKeys: [KEY]\n", KEYED),
        ("public", "public: true\n", PUBLIC),
    ] {
        let files = [(FILE, set_file(keys)), ("f.yaml", flag())];
        let extra = "  inProcessEvaluation: true\n";
        let mut rig = Box::pin(Rig::start(&files, extra)).await;
        assert_eq!(provider_statuses(&rig).await, [want; 2], "{name}");
        for (step, text, want) in [
            ("refused", set_file(""), NOT_SERVED),
            ("fixed", set_file(keys), want),
        ] {
            std::fs::write(rig.dir.path().join(FILE), text).unwrap();
            Box::pin(rig.loader.pass()).await;
            assert_eq!(provider_statuses(&rig).await, [want; 2], "{name}: {step}");
        }
        rig.stop().await;
    }
}

/// A file with refused key settings claims nothing: another file of the same name and key is served.
#[tokio::test]
async fn a_refused_file_claims_no_name_and_no_key() {
    let files = [
        (FILE, set_file("apiKeys: [KEY, ~]\n")),
        ("flagsets/t.yaml", set_file("apiKeys: [KEY]\n")),
        ("f.yaml", flag()),
    ];
    let rig = Box::pin(Rig::start(&files, "")).await;
    assert_eq!(statuses(&rig).await, KEYED);
    rig.stop().await;
}

fn flag() -> String {
    "f:\n  variations: {a: 1, b: 0}\n  defaultRule: {name: d, variation: a}\n".to_owned()
}
