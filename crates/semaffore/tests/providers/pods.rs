//! Several relay pods behind a load balancer, on the same S3 source and Valkey: a client moves between them, so the tag
//! of a bulk evaluation one of them answered must be good on another. A driver shows neither the status nor the tag, so
//! the rows send these requests themselves.

use rstest::rstest;
use semaffore_testhelpers::wait_until;
use serde_json::{Value, json};

use crate::relay_process::{Relay, http_client};
use crate::row::{greeting, start_again};
use crate::stack::{RelaySetup, SetFiles, stack, until_served};
use crate::{Members, SEGMENT_FLAGS, TICK, segments_file};

/// What a relay answered to the bulk evaluation.
#[derive(Debug, PartialEq, Eq)]
struct Answer {
    status: u16,
    tag: String,
    body: String,
}

/// The two relays and the key of their flag set.
struct Pods {
    first: Relay,
    second: Relay,
    key: String,
}

async fn bulk(relay: &Relay, key: &str, tag: Option<&str>) -> Answer {
    let url = format!("{}/ofrep/v1/evaluate/flags", relay.api);
    let mut request = http_client()
        .post(url)
        .header("content-type", "application/json")
        .header("x-api-key", key)
        .body(r#"{"context":{"targetingKey":"alice","plan":"free"}}"#);
    if let Some(tag) = tag {
        request = request.header("if-none-match", tag);
    }
    let response = request.send().await.unwrap();
    let status = response.status().as_u16();
    let header = response.headers().get("etag");
    let tag = header
        .map_or("", |value| value.to_str().unwrap())
        .to_owned();
    let body = response.text().await.unwrap();
    Answer { status, tag, body }
}

/// The value of `flag` in a bulk answer.
fn value_of(answer: &Answer, flag: &str) -> Value {
    let body: Value = serde_json::from_str(&answer.body).unwrap_or_default();
    let items = body["flags"].as_array().into_iter().flatten();
    let mut found = items.filter(|item| item["key"] == flag);
    found
        .next()
        .map_or(Value::Null, |item| item["value"].clone())
}

impl Pods {
    /// Wait until `relay` answers with the flags of this state.
    async fn read(&self, relay: &Relay, greeted: &str, segment: bool) -> Answer {
        let member = if segment { json!(true) } else { Value::Null };
        let seen = wait_until(TICK, async || {
            let answer = bulk(relay, &self.key, None).await;
            value_of(&answer, "greeting") == greeted && value_of(&answer, "beta") == member
        })
        .await;
        let answer = bulk(relay, &self.key, None).await;
        assert!(seen, "never {greeted}: {answer:?} {}", relay.log_of());
        answer
    }

    /// Both relays have read the state: the same answer, and each takes the tag of the other. The tag.
    async fn agreed(&self, greeted: &str, segment: bool) -> String {
        let first = self.read(&self.first, greeted, segment).await;
        let second = self.read(&self.second, greeted, segment).await;
        assert_eq!(first, second, "the two relays differ");
        assert!(!first.tag.is_empty(), "no tag: {first:?}");
        self.takes(&self.second, &first.tag).await;
        self.takes(&self.first, &second.tag).await;
        first.tag
    }

    /// `relay` answers 304 to the tag.
    async fn takes(&self, relay: &Relay, tag: &str) {
        let got = bulk(relay, &self.key, Some(tag)).await;
        let want = Answer {
            status: 304,
            tag: tag.to_owned(),
            body: String::new(),
        };
        assert_eq!(got, want, "{}", relay.log_of());
    }
}

/// The flags of the rows: `greeting`, and with a segment `beta` for its members.
fn flags(greeted: &str, segment: Option<&str>) -> String {
    let beta = segment.map_or_else(String::new, |name| SEGMENT_FLAGS.replace("testers", name));
    format!("{}{beta}", greeting(greeted))
}

#[rstest]
#[case::plain("plain", None)]
#[case::static_members("static", Some(Members::File))]
#[case::valkey_snapshot("snapshot", Some(Members::Snapshot))]
#[case::valkey_lookup("lookup", Some(Members::Lookup))]
#[tokio::test]
async fn two_relays_share_the_bulk_tag(#[case] text: &str, #[case] members: Option<Members>) {
    let stack = stack();
    let id = format!("pods-{text}");
    let name = members.map(|members| match members {
        Members::File => "testers",
        Members::Snapshot | Members::Lookup => id.as_str(),
    });
    if let Some(Members::Snapshot | Members::Lookup) = members {
        let mode = if matches!(members, Some(Members::Snapshot)) {
            "snapshot"
        } else {
            "lookup"
        };
        stack.write_members(
            &json!({"op": "set", "segment": id, "mode": mode, "members": ["alice"]}),
        );
    }
    let segments = members.map(|members| segments_file(members, &id));
    let setup = RelaySetup {
        prefix: format!("{id}/"),
        ..RelaySetup::default()
    };
    let mut pods = Pods {
        first: stack.own_relay(&setup).await,
        second: stack.own_relay(&setup).await,
        key: format!("key-of-{id}-{}", std::process::id()),
    };
    let files = SetFiles {
        prefix: &setup.prefix,
        name: &id,
        keys: &[&pods.key],
        flags: &flags("hello", name),
        segments: segments.as_deref(),
    };
    stack.publish_set(&pods.first, &files).await;
    until_served(&pods.second, Some(&pods.key)).await;
    let segment = members.is_some();
    let tag = pods.agreed("hello", segment).await;

    pods.second.stop().await;
    start_again(&mut pods.second).await;
    // the first answers of the new process, with no wait
    pods.takes(&pods.second, &tag).await;

    let key = format!("{}flags/{id}.yaml", setup.prefix);
    stack.put(&key, &flags("bye", name)).await;
    let changed = pods.agreed("bye", segment).await;
    assert_ne!(changed, tag);
}
