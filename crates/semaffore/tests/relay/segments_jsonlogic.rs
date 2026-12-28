//! JSON Logic rules with `inSegment` terms, end to end: files for flags and segments, an in-memory store, the
//! lookups of one evaluation in one call to the store.

use std::collections::BTreeMap;
use std::sync::Arc;

use semaffore_core::{SegmentSetup, Store, default_key};
use semaffore_testhelpers::{ManualTicker, MemoryStore};
use serde_json::{Value, json};

use crate::Rig;

const SET: &str =
    "name: s\npublic: true\nflags:\n  - key: flags.yaml\nsegments:\n  - key: segs.yaml\n";
const SEGMENTS: &str = "apiVersion: semaphore/v1
kind: Segments
segments:
  - {name: beta, connection: mem, mode: lookup}
  - {name: gamma, connection: mem, mode: lookup, onError: member}
";
const FLAGS: &str = "
beta-only:
  variations: {a: A, b: B}
  targeting:
    - {name: in-beta, query: '{\"inSegment\":[{\"var\":\"userId\"},\"beta\"]}', variation: a}
  defaultRule: {name: default, variation: b}
gamma-only:
  variations: {a: A, b: B}
  targeting:
    - {name: in-gamma, query: '{\"inSegment\":[{\"var\":\"userId\"},\"gamma\"]}', variation: a}
  defaultRule: {name: default, variation: b}
both:
  variations: {a: A, b: B}
  targeting:
    - name: in-both
      query: '{\"and\":[{\"inSegment\":[{\"var\":\"userId\"},\"beta\"]},{\"inSegment\":[{\"var\":\"userId\"},\"gamma\"]},{\">\":[{\"var\":\"age\"},17]}]}'
      variation: a
  defaultRule: {name: default, variation: b}
";

async fn rig(store: &Arc<MemoryStore>) -> Rig {
    rig_of(store, SEGMENTS).await
}

async fn rig_of(store: &Arc<MemoryStore>, segments: &str) -> Rig {
    let files = [
        ("flagsets/s.yaml", SET.to_owned()),
        ("flags.yaml", FLAGS.to_owned()),
        ("segs.yaml", segments.to_owned()),
    ];
    let mut prepared = Rig::prepare(&files, "").await;
    let mut stores: BTreeMap<String, Arc<dyn Store>> = BTreeMap::default();
    stores.insert("mem".to_owned(), Arc::<MemoryStore>::clone(store));
    prepared.loader = prepared.loader.with(|loader| {
        loader.with_segments(SegmentSetup {
            call: semaffore_core::CallBound::default(),
            states: semaffore_core::ConnStates::default(),
            stores,
            prefixes: BTreeMap::default(),
            clock: Arc::new(ManualTicker::default()),
            lru: None,
            max_id: 0,
            normalize: semaffore_core::Normalize::None,
        })
    });
    prepared.loader.pass().await;
    prepared.serve().await
}

async fn single(rig: &Rig, flag: &str, context: Value) -> Value {
    let text = rig
        .client
        .post(rig.url(&format!("/ofrep/v1/evaluate/flags/{flag}")))
        .header("Content-Type", "application/json")
        .body(json!({ "context": context }).to_string())
        .send()
        .await
        .unwrap()
        .text()
        .await
        .unwrap();
    serde_json::from_str(&text).unwrap()
}

#[tokio::test]
async fn member_non_member_and_store_error_follow_on_error() {
    struct Row {
        name: &'static str,
        flag: &'static str,
        user: &'static str,
        down: bool,
        want_variant: &'static str,
        want_status: Option<&'static str>,
    }
    let rows = [
        Row {
            name: "member",
            flag: "beta-only",
            user: "alice",
            down: false,
            want_variant: "a",
            want_status: None,
        },
        Row {
            name: "non member",
            flag: "beta-only",
            user: "bob",
            down: false,
            want_variant: "b",
            want_status: None,
        },
        Row {
            name: "store down, onError notMember (default)",
            flag: "beta-only",
            user: "alice",
            down: true,
            want_variant: "b",
            want_status: Some("STORE_ERROR"),
        },
        Row {
            name: "store down, onError member",
            flag: "gamma-only",
            user: "bob",
            down: true,
            want_variant: "a",
            want_status: Some("STORE_ERROR"),
        },
    ];
    for row in rows {
        let store = Arc::new(MemoryStore::new());
        store.put_set(
            &default_key("", "beta", semaffore_config::Layout::Set),
            &["alice"],
        );
        store.put_set(
            &default_key("", "gamma", semaffore_config::Layout::Set),
            &["alice"],
        );
        store.set_down(row.down);
        let rig = Box::pin(rig(&store)).await;
        let got = single(
            &rig,
            row.flag,
            json!({"targetingKey": "t", "userId": row.user}),
        )
        .await;
        assert_eq!(got["variant"], row.want_variant, "{}", row.name);
        assert_eq!(
            got["metadata"]
                .get("semaphore_segmentStatus")
                .and_then(Value::as_str),
            row.want_status,
            "{}",
            row.name
        );
        rig.stop().await;
    }
}

#[tokio::test]
async fn two_segments_in_one_rule_are_one_call_to_the_store() {
    let store = Arc::new(MemoryStore::new());
    for segment in ["beta", "gamma"] {
        store.put_set(
            &default_key("", segment, semaffore_config::Layout::Set),
            &["alice"],
        );
    }
    let rig = Box::pin(rig(&store)).await;
    let got = single(
        &rig,
        "both",
        json!({"targetingKey": "t", "userId": "alice", "age": 30}),
    )
    .await;
    assert_eq!(got["variant"], "a");
    assert_eq!(store.calls(), 1, "both lookups travel in one batch");
    // the plain JSON Logic term of the same rule decides too: a member of both who is too young
    let young = single(
        &rig,
        "both",
        json!({"targetingKey": "t", "userId": "alice", "age": 10}),
    )
    .await;
    assert_eq!(young["variant"], "b");
    rig.stop().await;
}

// each row: the block of `gamma` in the changed file, and the calls a lookup of `gamma` then makes
#[tokio::test]
async fn a_changed_segments_file_keeps_the_open_breakers_of_unchanged_segments() {
    struct Row {
        name: &'static str,
        gamma: &'static str,
        calls: u64,
    }
    let rows = [
        Row {
            name: "the settings change: closed",
            gamma: "breaker: {failures: 2, cooldown: 1h}",
            calls: 1,
        },
        Row {
            name: "the definition changes: closed",
            gamma: "missingKey: unknown, breaker: {failures: 1, cooldown: 1h}",
            calls: 1,
        },
        Row {
            name: "nothing but onError: open",
            gamma: "onError: unknown, breaker: {failures: 1, cooldown: 1h}",
            calls: 0,
        },
    ];
    let segments = |gamma: &str| {
        format!(
            "apiVersion: semaphore/v1\nkind: Segments\nsegments:\n  \
             - {{name: beta, connection: mem, mode: lookup, lru: {{enabled: false}}, breaker: {{failures: 1, cooldown: 1h}}}}\n  \
             - {{name: gamma, connection: mem, mode: lookup, lru: {{enabled: false}}, {gamma}}}\n"
        )
    };
    for row in rows {
        let store = Arc::new(MemoryStore::new());
        store.set_down(true);
        let first = segments("breaker: {failures: 1, cooldown: 1h}");
        let mut rig = Box::pin(rig_of(&store, &first)).await;
        let context = json!({"targetingKey": "t", "userId": "alice"});
        // the calls of one evaluation of `flag`
        let asked = async |rig: &Rig, flag: &str| {
            let before = store.calls();
            single(rig, flag, context.clone()).await;
            store.calls() - before
        };
        for flag in ["beta-only", "gamma-only"] {
            assert_eq!(asked(&rig, flag).await, 1, "{}: {flag} opens", row.name);
            assert_eq!(asked(&rig, flag).await, 0, "{}: {flag} is open", row.name);
        }
        std::fs::write(rig.dir.path().join("segs.yaml"), segments(row.gamma)).unwrap();
        rig.loader.pass().await;
        assert_eq!(asked(&rig, "beta-only").await, 0, "{}", row.name);
        assert_eq!(asked(&rig, "gamma-only").await, row.calls, "{}", row.name);
        rig.stop().await;
    }
}

// a cached member stays a member when the breaker of its segment is open and the file changes elsewhere
#[tokio::test]
async fn a_changed_segments_file_keeps_the_answers_of_unchanged_segments() {
    let segments = |gamma: &str| {
        format!(
            "apiVersion: semaphore/v1\nkind: Segments\nsegments:\n  \
             - {{name: beta, connection: mem, mode: lookup, breaker: {{failures: 1, cooldown: 1h}}}}\n  \
             - {{name: gamma, connection: mem, mode: lookup{gamma}}}\n"
        )
    };
    let store = Arc::new(MemoryStore::new());
    store.put_set("semaphore:segment:{beta}", &["alice"]);
    let mut rig = Box::pin(rig_of(&store, &segments(""))).await;
    let asked = async |rig: &Rig, id: &str| {
        let context = json!({"targetingKey": "t", "userId": id});
        single(rig, "beta-only", context).await["variant"].clone()
    };
    assert_eq!(asked(&rig, "alice").await, "a", "cached");
    store.set_down(true);
    assert_eq!(asked(&rig, "bob").await, "b", "opens the breaker");
    let calls = store.calls();
    std::fs::write(
        rig.dir.path().join("segs.yaml"),
        segments(", missingKey: unknown"),
    )
    .unwrap();
    rig.loader.pass().await;
    assert_eq!(asked(&rig, "alice").await, "a");
    assert_eq!(store.calls(), calls, "answered by the cache");
    rig.stop().await;
}
