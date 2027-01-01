//! `apiKeys` and `public` of a flag set file and who may read the set, as semaphore has it: a set is public only when
//! it says `public: true`; a file with other key settings is not served, not from its last good content either.

#![cfg(test)]

use rstest::rstest;
use semaffore_testhelpers::word_of;

use crate::Rig;

// The words of the API key of the set.
const KEY: &str = "set caller";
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
        keys.replace("KEY", &word_of(KEY))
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
        status(rig, Some(&word_of(KEY))).await,
    ]
}

const PUBLIC: [u16; 3] = [200, 200, 401];
const KEYED: [u16; 3] = [401, 401, 200];
const NOT_SERVED: [u16; 3] = [401, 401, 401];

/// `reason`: that of the one `error` line of a refused file.
#[rstest]
#[case::a_key("apiKeys: [KEY]\n", KEYED, None)]
#[case::a_key_public_false("public: false\napiKeys: [KEY]\n", KEYED, None)]
#[case::public("public: true\n", PUBLIC, None)]
#[case::public_an_empty_list("public: true\napiKeys: []\n", PUBLIC, None)]
#[case::public_null_keys("public: True\napiKeys: ~\n", PUBLIC, None)]
#[case::absent("", NOT_SERVED, Some(NONE))]
#[case::null_as_the_value("apiKeys: null\n", NOT_SERVED, Some(NONE))]
#[case::an_empty_list("apiKeys: []\n", NOT_SERVED, Some(NONE))]
#[case::public_false("public: false\n", NOT_SERVED, Some(NONE))]
#[case::public_null("public: null\n", NOT_SERVED, Some(NONE))]
#[case::public_with_a_key("public: true\napiKeys: [KEY]\n", NOT_SERVED, Some(BOTH))]
#[case::public_quoted("public: \"true\"\n", NOT_SERVED, Some(TYPE))]
#[case::public_yes("public: yes\n", NOT_SERVED, Some(TYPE))]
#[case::public_one("public: 1\n", NOT_SERVED, Some(TYPE))]
#[case::keys_no_list("apiKeys: KEY\n", NOT_SERVED, Some(TYPE))]
#[case::a_null_entry("apiKeys: [~]\n", NOT_SERVED, Some(NULL))]
#[case::a_bare_dash("apiKeys:\n  -\n", NOT_SERVED, Some(NULL))]
#[case::a_null_after_a_key("apiKeys: [KEY, ~]\n", NOT_SERVED, Some(NULL))]
#[case::public_and_a_null_entry("public: true\napiKeys: [~]\n", NOT_SERVED, Some(NULL))]
#[case::an_empty_text("apiKeys: [\"\"]\n", NOT_SERVED, Some(EMPTY))]
#[case::a_blank_text("apiKeys: [KEY, \"  \"]\n", NOT_SERVED, Some(EMPTY))]
#[case::a_number("apiKeys: [KEY, 12]\n", NOT_SERVED, Some(NOT_TEXT))]
#[case::a_boolean("apiKeys: [true]\n", NOT_SERVED, Some(NOT_TEXT))]
#[case::a_list("apiKeys: [[KEY]]\n", NOT_SERVED, Some(NOT_TEXT))]
#[tokio::test]
async fn who_reads_a_set_by_the_form_of_its_api_keys(
    #[case] keys: &str,
    #[case] want: [u16; 3],
    #[case] reason: Option<&str>,
) {
    let sink = semaffore_testhelpers::capture_logs();
    let files = [(FILE, set_file(keys)), ("f.yaml", flag())];
    let mut rig = Box::pin(Rig::start(&files, "")).await;
    let want_state = if want == NOT_SERVED {
        "degraded"
    } else {
        "serving"
    };
    // a later pass takes the unchanged file from the cache of the loader
    for pass in ["first load", "second pass", "third pass"] {
        assert_eq!(statuses(&rig).await, want, "{pass}");
        assert_eq!(readyz(&rig).await, (200, want_state.to_owned()), "{pass}");
        Box::pin(rig.loader.pass()).await;
    }
    let log = sink.text();
    let lines: Vec<&str> = log.lines().filter(|line| line.contains("ERROR")).collect();
    assert_eq!(lines.len(), usize::from(reason.is_some()), "{log}");
    for line in lines {
        assert!(line.contains(reason.unwrap_or_default()), "{line}");
        assert!(line.contains("s.yaml"), "{line}");
    }
    assert!(!log.contains(&word_of(KEY)), "a key is logged");
    rig.stop().await;
}

const KEYS: &str = "apiKeys: [KEY]\n";
const OPEN: &str = "public: true\n";

/// A reload of a served set to refused key settings takes it away, and no later content that is broken in another way
/// brings the old one back; the fixed file is served again.
#[rstest]
#[case::a_null_beside_the_key(KEYS, KEYED, "apiKeys: [KEY, ~]\n")]
#[case::only_a_null(KEYS, KEYED, "apiKeys: [~]\n")]
#[case::the_keys_removed(KEYS, KEYED, "")]
#[case::a_number_beside_the_key(KEYS, KEYED, "apiKeys: [KEY, 1]\n")]
#[case::public_beside_the_key(KEYS, KEYED, "public: true\napiKeys: [KEY]\n")]
#[case::public_no_more(OPEN, PUBLIC, "apiKeys: []\n")]
#[case::public_misspelt(OPEN, PUBLIC, "public: yes\n")]
#[tokio::test]
async fn a_reload_to_refused_key_settings_takes_the_set_away(
    #[case] before: &str,
    #[case] want_before: [u16; 3],
    #[case] after: &str,
) {
    let files = [(FILE, set_file(before)), ("f.yaml", flag())];
    let mut rig = Box::pin(Rig::start(&files, "")).await;
    assert_eq!(statuses(&rig).await, want_before);
    let steps = [
        ("reload", set_file(after), NOT_SERVED),
        ("broken after it", "name: [\n".to_owned(), NOT_SERVED),
        ("fixed", set_file(before), want_before),
    ];
    for (step, text, want) in steps {
        std::fs::write(rig.dir.path().join(FILE), text).unwrap();
        for pass in ["first", "second"] {
            Box::pin(rig.loader.pass()).await;
            assert_eq!(statuses(&rig).await, want, "{step}, {pass}");
        }
    }
    rig.stop().await;
}

/// A set file that is rewritten to a null document holds no key any more, so the set is taken away.
#[rstest]
#[case::a_tilde("~\n")]
#[case::the_word("null\n")]
#[tokio::test]
async fn a_reload_to_a_null_document_takes_the_set_away(#[case] after: &str) {
    let files = [(FILE, set_file(KEYS)), ("f.yaml", flag())];
    let mut rig = Box::pin(Rig::start(&files, "")).await;
    assert_eq!(statuses(&rig).await, KEYED);
    std::fs::write(rig.dir.path().join(FILE), after).unwrap();
    for pass in ["first", "second"] {
        Box::pin(rig.loader.pass()).await;
        assert_eq!(statuses(&rig).await, NOT_SERVED, "{pass}");
    }
    rig.stop().await;
}

/// `statuses` of the two routes of an in-process provider: the change hashes, then the flag configuration.
async fn provider_statuses(rig: &Rig) -> [[u16; 3]; 2] {
    let key = word_of(KEY);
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
#[rstest]
#[case::keyed("apiKeys: [KEY]\n", KEYED)]
#[case::public("public: true\n", PUBLIC)]
#[tokio::test]
async fn an_in_process_provider_reads_no_refused_set(#[case] keys: &str, #[case] want: [u16; 3]) {
    let files = [(FILE, set_file(keys)), ("f.yaml", flag())];
    let extra = "  inProcessEvaluation: true\n";
    let mut rig = Box::pin(Rig::start(&files, extra)).await;
    assert_eq!(provider_statuses(&rig).await, [want; 2]);
    for (step, text, want) in [
        ("refused", set_file(""), NOT_SERVED),
        ("fixed", set_file(keys), want),
    ] {
        std::fs::write(rig.dir.path().join(FILE), text).unwrap();
        Box::pin(rig.loader.pass()).await;
        assert_eq!(provider_statuses(&rig).await, [want; 2], "{step}");
    }
    rig.stop().await;
}

/// A file with refused key settings claims nothing: another file of the same name and key is served.
#[rstest]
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
