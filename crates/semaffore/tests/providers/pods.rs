//! Several relay pods behind a load balancer, on the same S3 source and Valkey: a client moves between them, so the tag
//! of a bulk evaluation one of them answered must be good on another. A driver shows neither the status nor the tag, so
//! the rows send these requests themselves, or put a forwarder between a driver and the relays. Only the web SDK polls
//! the bulk route with `If-None-Match`: the server SDKs ask for one flag and those that evaluate in process read
//! `/v1/flag/configuration`.

use rstest::rstest;
use semaffore_testhelpers::wait_until;
use serde_json::{Value, json};

use crate::driver::Type;
use crate::relay_process::{Relay, http_client};
use crate::row::{Kind, Row, greeting, start_again};
use crate::stack::{RelaySetup, SetFiles, stack, until_served};
use crate::tap::{Answered, Tap};
use crate::{Members, POLL_MS, SEGMENT_FLAGS, SEGMENTS, TICK, segments_file};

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
    bulk_of(relay, key, "alice", tag).await
}

/// [`bulk`] for `targeting_key`; an empty `key` is not sent.
async fn bulk_of(relay: &Relay, key: &str, targeting_key: &str, tag: Option<&str>) -> Answer {
    let context = json!({"context": {"targetingKey": targeting_key, "plan": "free"}});
    let url = format!("{}/ofrep/v1/evaluate/flags", relay.api);
    let mut request = http_client()
        .post(url)
        .header("content-type", "application/json")
        .body(context.to_string());
    if !key.is_empty() {
        request = request.header("x-api-key", key);
    }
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

/// Whether `tag` has the form of a tag of the inputs, and not of a hash of the body.
fn of_inputs(tag: &str) -> bool {
    tag.strip_prefix("\"in-")
        .and_then(|rest| rest.strip_suffix('"'))
        .is_some_and(|hex| hex.len() == 32 && hex.bytes().all(|byte| byte.is_ascii_hexdigit()))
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
        assert!(of_inputs(&first.tag), "not a tag of the inputs: {first:?}");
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
    let stack = stack(&[]).await;
    let id = format!("pods-{text}");
    let name = members.map(|members| segment_name(members, &id));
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

/// An SDK instance that reaches the relays through a forwarder of its own.
struct Poller {
    row: Row,
    tap: Tap,
}

impl Poller {
    /// The instance of `row` for `alice`, which polls `relay`: it got a tag there and was then told that it holds.
    async fn start(row: Row, relay: &Relay) -> (Self, String) {
        let tap = Tap::start(relay.ports.0).await;
        let mut create = row.instance(&json!({"targetingKey": "alice", "plan": "free"}));
        create.relay_url.clone_from(&tap.url);
        create.options.poll_interval_ms = Some(POLL_MS);
        row.client.create(&create).await.unwrap();
        let poller = Self { row, tap };
        let got = poller.until(0, relay, 304).await;
        let tag = got[0].tag.clone();
        assert!(of_inputs(&tag), "not a tag of the inputs: {got:?}");
        assert_eq!(got[0].status, 200, "{got:?}");
        let held = got.iter().skip(1);
        assert_eq!(
            held.filter(|one| **one != not_modified(relay, &tag))
                .count(),
            0
        );
        (poller, tag)
    }

    /// Wait until an answer after the first `mark` has `status` and is of `relay`: the answers of `relay` after `mark`.
    async fn until(&self, mark: usize, relay: &Relay, status: u16) -> Vec<Answered> {
        let of_relay = || {
            let mut answers = self.tap.answers_after(mark);
            answers.retain(|one| one.port == relay.ports.0);
            answers
        };
        let seen = wait_until(TICK, async || {
            of_relay().iter().any(|one| one.status == status)
        })
        .await;
        let answers = of_relay();
        assert!(seen, "no {status}: {answers:?} {}", relay.log_of());
        answers
    }

    /// Move to `relay`: what it answers first.
    async fn move_to(&self, relay: &Relay) -> Answered {
        let mark = self.tap.answered();
        self.tap.move_to(relay.ports.0);
        let seen = wait_until(TICK, async || {
            let answers = self.tap.answers_after(mark);
            answers.iter().any(|one| one.port == relay.ports.0)
        })
        .await;
        assert!(seen, "nothing from {}", relay.log_of());
        let mut answers = self.tap.answers_after(mark);
        answers.retain(|one| one.port == relay.ports.0);
        answers.swap_remove(0)
    }

    /// The content changed after the first `mark` answers, while the instance polls `relay` and holds `old`: it gets
    /// one whole answer and is then told that it holds. The new tag.
    async fn once(&self, mark: usize, relay: &Relay, old: &str) -> String {
        let changed = wait_until(TICK, async || {
            let answers = self.tap.answers_after(mark);
            let whole = answers.iter().position(|one| one.status == 200);
            whole.is_some_and(|at| answers[at..].iter().any(|one| one.status == 304))
        })
        .await;
        let answers = self.tap.answers_after(mark);
        assert!(changed, "no new answer: {answers:?} {}", relay.log_of());
        let at = answers.iter().position(|one| one.status == 200).unwrap();
        let (before, after) = answers.split_at(at);
        let new = after[0].tag.clone();
        assert_ne!(new, old);
        assert!(of_inputs(&new), "not a tag of the inputs: {answers:?}");
        assert_eq!(before, vec![not_modified(relay, old); before.len()]);
        assert_eq!(
            after[1..],
            vec![not_modified(relay, &new); after.len().saturating_sub(1)]
        );
        new
    }

    /// The next two polls of `relay` after the first `mark` answers are told that `tag` holds.
    async fn holds(&self, mark: usize, relay: &Relay, tag: &str) {
        let polled = wait_until(TICK, async || self.tap.answered() >= mark.saturating_add(2)).await;
        let answers = self.tap.answers_after(mark);
        assert!(polled, "no polls: {}", relay.log_of());
        assert_eq!(answers, vec![not_modified(relay, tag); answers.len()]);
    }
}

fn not_modified(relay: &Relay, tag: &str) -> Answered {
    Answered {
        port: relay.ports.0,
        status: 304,
        tag: tag.to_owned(),
    }
}

/// Two relays on the files of one row, an SDK instance on each.
struct Balanced {
    first: Relay,
    second: Relay,
    row: Row,
    prefix: String,
    members: Option<Members>,
}

impl Balanced {
    /// The relay with the flag set published, `alice` and `zoe` in its segment; the second relay is not started yet.
    async fn first_relay(kind: Kind, text: &str, members: Option<Members>) -> Self {
        let row = Row::empty(kind, &format!("pods-{text}"), None).await;
        let prefix = format!("{}/", row.id);
        let setup = RelaySetup {
            prefix: prefix.clone(),
            ..RelaySetup::default()
        };
        let first = row.stack.own_relay(&setup).await;
        if let Some(mode @ (Members::Snapshot | Members::Lookup)) = members {
            row.set_members(mode, &row.id, &["alice", "zoe"]).await;
        }
        let file = members.map(|members| match members {
            Members::File => SEGMENTS.replace("[alice]", "[alice, zoe]"),
            Members::Snapshot | Members::Lookup => segments_file(members, &row.id),
        });
        let files = SetFiles {
            prefix: &prefix,
            name: &row.id,
            keys: &[&row.api_key],
            flags: &flags("hello", members.map(|one| segment_name(one, &row.id))),
            segments: file.as_deref(),
        };
        row.stack.publish_set(&first, &files).await;
        let second = row.stack.own_relay(&setup).await;
        Self {
            first,
            second,
            row,
            prefix,
            members,
        }
    }

    /// Wait until `relay` answers `greeted` to `targeting_key`, and `member` for the segment flag. `alice` is not
    /// asked for here, so a relay can be waited for without it seeing the client.
    async fn reads(&self, relay: &Relay, targeting_key: &str, greeted: &str, member: bool) {
        let beta = self.members.map_or(Value::Null, |_| json!(member));
        let seen = wait_until(TICK, async || {
            let answer = bulk_of(relay, &self.row.api_key, targeting_key, None).await;
            value_of(&answer, "greeting") == greeted && value_of(&answer, "beta") == beta
        })
        .await;
        assert!(
            seen,
            "{targeting_key} never {greeted} {member}: {}",
            relay.log_of()
        );
    }

    async fn write_flags(&self, greeted: &str) {
        let key = format!("{}flags/{}.yaml", self.prefix, self.row.id);
        let text = flags(
            greeted,
            self.members.map(|one| segment_name(one, &self.row.id)),
        );
        self.row.stack.put(&key, &text).await;
    }

    async fn write_members(&self, members: Members, ids: &[&str]) {
        if matches!(members, Members::File) {
            let file = SEGMENTS.replace("[alice]", &format!("[{}]", ids.join(", ")));
            let key = format!("{}segments/{}.yaml", self.prefix, self.row.id);
            self.row.stack.put(&key, &file).await;
        } else {
            self.row.set_members(members, &self.row.id, ids).await;
        }
    }

    /// Another member joins, which changes nothing for the client's context: the tag each instance holds then.
    ///
    /// The members of a static segment are part of the digest of the flag set, so each instance gets the same answer
    /// once under a new tag. A segment in Valkey enters the tag as the answer it gave for the context, so the tag holds.
    async fn another_joins(
        &self,
        members: Members,
        one: &Poller,
        two: &Poller,
        tag: &str,
    ) -> String {
        let marks = (one.tap.answered(), two.tap.answered());
        self.write_members(members, &["alice", "zoe", "bob"]).await;
        self.reads(&self.first, "bob", "bye", true).await;
        self.reads(&self.second, "bob", "bye", true).await;
        if matches!(members, Members::File) {
            let new = one.once(marks.0, &self.first, tag).await;
            assert_eq!(two.once(marks.1, &self.second, tag).await, new);
            return new;
        }
        let seen = (one.tap.answered(), two.tap.answered());
        one.holds(seen.0, &self.first, tag).await;
        two.holds(seen.1, &self.second, tag).await;
        let unchanged =
            |tap: &Tap, mark| tap.answers_after(mark).iter().all(|got| got.status == 304);
        assert!(unchanged(&one.tap, marks.0) && unchanged(&two.tap, marks.1));
        tag.to_owned()
    }

    /// The client's own removal gives each instance one new answer, with the same new tag.
    async fn members_change(&self, members: Members, one: &Poller, two: &Poller, tag: &str) {
        let tag = self.another_joins(members, one, two, tag).await;
        let marks = (one.tap.answered(), two.tap.answered());
        self.write_members(members, &["zoe", "bob"]).await;
        let new = one.once(marks.0, &self.first, &tag).await;
        assert_eq!(two.once(marks.1, &self.second, &tag).await, new);
        assert_eq!(one.row.beta_now().await, json!(false));
    }
}

impl Row {
    /// What the web SDK answers for `beta` now.
    async fn beta_now(&self) -> Value {
        self.details("beta", Type::Boolean, json!(true), &json!({}))
            .await
            .value
    }
}

const fn segment_name(members: Members, id: &str) -> &str {
    match members {
        Members::File => "testers",
        Members::Snapshot | Members::Lookup => id,
    }
}

/// A load balancer moves a client of the web SDK between two relays.
#[rstest]
#[case::plain("plain", None)]
#[case::static_members("static", Some(Members::File))]
#[case::valkey_snapshot("snapshot", Some(Members::Snapshot))]
#[case::valkey_lookup("lookup", Some(Members::Lookup))]
#[tokio::test]
async fn the_tag_of_one_relay_holds_on_another_for_an_sdk(
    #[case] text: &str,
    #[case] members: Option<Members>,
    #[values(Kind::JsWeb)] kind: Kind,
) {
    let mut pods = Balanced::first_relay(kind, text, members).await;
    let client = pods.row.another(1, pods.row.api_key.clone());
    let (one, tag) = Poller::start(client, &pods.first).await;

    // the second relay has never seen this client, then is a new process
    pods.reads(&pods.second, "zoe", "hello", true).await;
    let held = not_modified(&pods.second, &tag);
    assert_eq!(one.move_to(&pods.second).await, held);
    one.move_to(&pods.first).await;
    pods.second.stop().await;
    start_again(&mut pods.second).await;
    assert_eq!(one.move_to(&pods.second).await, held);
    one.move_to(&pods.first).await;

    let client = pods.row.another(2, pods.row.api_key.clone());
    let (two, other) = Poller::start(client, &pods.second).await;
    assert_eq!(other, tag);
    let marks = (one.tap.answered(), two.tap.answered());
    pods.write_flags("bye").await;
    let new = one.once(marks.0, &pods.first, &tag).await;
    assert_eq!(two.once(marks.1, &pods.second, &tag).await, new);
    assert_eq!(one.row.greeting(&json!({})).await, "bye");
    assert_eq!(
        one.move_to(&pods.second).await,
        not_modified(&pods.second, &new)
    );
    one.move_to(&pods.first).await;

    if let Some(members) = members {
        pods.members_change(members, &one, &two, &new).await;
    }
    one.row.client.close().await;
    two.row.client.close().await;
}

/// The key a request with the tag of a keyed flag set sends instead of that set's.
#[derive(Clone, Copy, Debug)]
enum Instead {
    Nothing,
    Unknown,
    /// The key of another flag set with the same flags.
    OtherSet,
}

#[rstest]
#[case::no_key(Instead::Nothing, 401)]
#[case::unknown_key(Instead::Unknown, 401)]
#[case::key_of_another_set(Instead::OtherSet, 200)]
#[tokio::test]
async fn a_tag_is_confirmed_only_for_its_own_key(#[case] instead: Instead, #[case] status: u16) {
    let stack = stack(&[]).await;
    let id = format!("pods-key-{instead:?}").to_lowercase();
    let setup = RelaySetup {
        prefix: format!("{id}/"),
        ..RelaySetup::default()
    };
    let (first, second) = (stack.own_relay(&setup).await, stack.own_relay(&setup).await);
    let key = |set: &str| format!("key-of-{id}-{set}-{}", std::process::id());
    for set in ["one", "two"] {
        let files = SetFiles {
            prefix: &setup.prefix,
            name: set,
            keys: &[&key(set)],
            flags: &greeting("hello"),
            segments: None,
        };
        stack.publish_set(&first, &files).await;
        until_served(&second, Some(&key(set))).await;
    }
    let tag = bulk(&first, &key("one"), None).await.tag;
    assert_eq!(bulk(&second, &key("one"), Some(&tag)).await.status, 304);
    let sent = match instead {
        Instead::Nothing => String::new(),
        Instead::Unknown => key("none"),
        Instead::OtherSet => key("two"),
    };
    for relay in [&first, &second] {
        let got = bulk(relay, &sent, Some(&tag)).await;
        assert_eq!(got.status, status, "{got:?} {}", relay.log_of());
        assert_ne!(got.tag, tag);
        // a refusal has no tag, and `*` does not get past it either
        assert_eq!(got.tag.is_empty(), status == 401, "{got:?}");
        let any = bulk(relay, &sent, Some("*")).await;
        assert_eq!(any.status == 401, status == 401, "{any:?}");
    }
}
