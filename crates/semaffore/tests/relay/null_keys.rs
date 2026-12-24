//! `apiKeys` of a flag set file and who may read the set. A null entry never makes a set public: semaphore drops it
//! (a list of nulls only is then public there), this relay refuses the file, as GO Feature Flag's result for it.

#![cfg(test)]

use crate::{Rig, capture, decode};

// set-key
const KEY: &str = "c2V0LWtleQ==";
const FILE: &str = "flagsets/s.yaml";
const REASON: &str = "apiKeys holds an empty entry";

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
        want_state: &'static str,
        want_errors: usize,
    }
    let case = |name, keys, want| Case {
        name,
        keys,
        want,
        want_state: if want == NOT_SERVED {
            "degraded"
        } else {
            "serving"
        },
        want_errors: usize::from(want == NOT_SERVED),
    };
    let cases = [
        case("a null entry", "apiKeys: [~]\n", NOT_SERVED),
        case("a bare dash", "apiKeys:\n  -\n", NOT_SERVED),
        case("a null before a key", "apiKeys: [~, KEY]\n", NOT_SERVED),
        case("a null after a key", "apiKeys: [KEY, ~]\n", NOT_SERVED),
        case("an empty text", "apiKeys: [\"\"]\n", NOT_SERVED),
        case("absent", "", PUBLIC),
        case("null as the value", "apiKeys: null\n", PUBLIC),
        case("a tilde as the value", "apiKeys: ~\n", PUBLIC),
        case("an empty list", "apiKeys: []\n", PUBLIC),
        case("a key", "apiKeys: [KEY]\n", KEYED),
    ];
    for case in cases {
        let sink = capture();
        let files = [(FILE, set_file(case.keys)), ("f.yaml", flag())];
        let mut rig = Box::pin(Rig::start(&files, "")).await;
        // a later pass takes the unchanged file from the cache of the loader
        for pass in ["first load", "second pass", "third pass"] {
            assert_eq!(statuses(&rig).await, case.want, "{}: {pass}", case.name);
            assert_eq!(
                readyz(&rig).await,
                (200, case.want_state.to_owned()),
                "{}: {pass}",
                case.name
            );
            Box::pin(rig.loader.pass()).await;
        }
        let log = sink.text();
        let lines: Vec<&str> = log.lines().filter(|line| line.contains(REASON)).collect();
        assert_eq!(lines.len(), case.want_errors, "{}: {log}", case.name);
        for line in lines {
            assert!(line.contains("ERROR"), "{}: {line}", case.name);
            assert!(line.contains("s.yaml"), "{}: {line}", case.name);
            assert!(
                !line.contains(&decode(KEY)),
                "{}: a key is logged",
                case.name
            );
        }
        rig.stop().await;
    }
}

fn flag() -> String {
    "f:\n  variations: {a: 1, b: 0}\n  defaultRule: {name: d, variation: a}\n".to_owned()
}

/// A reload of a served set: the last good content does not stand in for a file with a null entry.
#[tokio::test]
async fn a_reload_to_a_null_entry_takes_the_set_away() {
    struct Case {
        name: &'static str,
        before: &'static str,
        want_before: [u16; 3],
        after: &'static str,
    }
    let cases = [
        Case {
            name: "a keyed set, then a null beside the key",
            before: "apiKeys: [KEY]\n",
            want_before: KEYED,
            after: "apiKeys: [KEY, ~]\n",
        },
        Case {
            name: "a keyed set, then only a null",
            before: "apiKeys: [KEY]\n",
            want_before: KEYED,
            after: "apiKeys: [~]\n",
        },
        Case {
            name: "a public set, then only a null",
            before: "apiKeys: []\n",
            want_before: PUBLIC,
            after: "apiKeys:\n  -\n",
        },
    ];
    for case in cases {
        let files = [(FILE, set_file(case.before)), ("f.yaml", flag())];
        let mut rig = Box::pin(Rig::start(&files, "")).await;
        assert_eq!(statuses(&rig).await, case.want_before, "{}", case.name);
        std::fs::write(rig.dir.path().join(FILE), set_file(case.after)).unwrap();
        for pass in ["reload", "second pass"] {
            Box::pin(rig.loader.pass()).await;
            assert_eq!(statuses(&rig).await, NOT_SERVED, "{}: {pass}", case.name);
        }
        rig.stop().await;
    }
}
