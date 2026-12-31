//! Lookup segments.

use crate::{DEFS, ONE_SET, Server, cluster, connect, connect_timed, segments, state};
use rstest::rstest;
use semaffore_core::{Trace, default_key};
use semaffore_rules::SegmentStatus;
use semaffore_rules::{SegmentLookup, SegmentState};
use semaffore_testhelpers::{free_port, test_timeout};
use semaffore_valkey::GlideOptions;
use serde_json::Value;
use std::sync::Arc;
use std::time::Duration;

#[rstest]
#[tokio::test]
async fn lookup_set_keys_and_missing_key() {
    let server = Server::start("lookup").await;
    server.cli(&[
        "SADD",
        &default_key("", "s", semaffore_config::Layout::Set),
        "alice",
    ]);
    server.cli(&["SET", "semaphore:segment:k:alice", "1"]);
    let segments = segments(server.store().await, DEFS);
    // the set `gone` has no key and says missingKey unknown: unknown, healthy
    let got = [
        state(&segments, "s", "alice").await,
        state(&segments, "s", "bob").await,
        state(&segments, "k", "alice").await,
        state(&segments, "k", "bob").await,
        state(&segments, "gone", "alice").await,
    ];
    let healthy = |want| (want, false);
    assert_eq!(
        got,
        [
            SegmentState::Member,
            SegmentState::NotMember,
            SegmentState::Member,
            SegmentState::NotMember,
            SegmentState::Unknown,
        ]
        .map(healthy)
    );
}

/// Go `TestContainsFailures`, row "one segment answers an error": the key of `w` has the wrong type, so the lookups of
/// `w` are unknown and failed, and the healthy segment `s` of the same call is answered (in a transaction and without).
#[rstest]
#[case::atomic("")]
#[case::not_atomic(", atomic: false")]
#[tokio::test]
async fn one_segment_answers_an_error(#[case] extra: &str) {
    const YAML: &str = "segments:
  - {name: s, connection: v, mode: lookup}
  - {name: w, connection: v, mode: lookup, onError: unknown}
";
    let server = Server::start("one-error").await;
    server.cli(&[
        "SADD",
        &default_key("", "s", semaffore_config::Layout::Set),
        "alice",
    ]);
    server.cli(&[
        "SET",
        &default_key("", "w", semaffore_config::Layout::Set),
        "x",
    ]);
    let segments = segments(server.store_with(extra).await, YAML);
    let got = segments
        .prefetch_traced(
            &[("s", "alice"), ("w", "alice"), ("w", "zed")],
            &Trace::off(),
        )
        .await;
    let has = |name: &str, id: &str| {
        let subject = Value::String(id.to_owned());
        (
            got.state(name, Some(&subject)),
            got.answer(name, Some(&subject)).status == SegmentStatus::StoreError,
        )
    };
    let got = [has("s", "alice"), has("w", "alice"), has("w", "zed")];
    assert_eq!(
        got,
        [
            (SegmentState::Member, false),
            (SegmentState::Unknown, true),
            (SegmentState::Unknown, true),
        ]
    );
}

/// Go `TestContainsFailures`, row "the key check of a set fails": the user may not run `EXISTS`, so the member of a
/// `missingKey: unknown` set is still a member and only the non-member stays unknown.
#[rstest]
#[tokio::test]
async fn the_key_check_of_a_set_fails() {
    const YAML: &str = "segments:
  - {name: gone, connection: v, mode: lookup, missingKey: unknown, onError: unknown}
";
    let server = Server::start("key-check").await;
    server.cli(&[
        "SADD",
        &default_key("", "gone", semaffore_config::Layout::Set),
        "alice",
    ]);
    server.cli(&["ACL", "SETUSER", "default", "-exists"]);
    let segments = segments(server.store_with(", atomic: false").await, YAML);
    let got = segments
        .prefetch_traced(&[("gone", "alice"), ("gone", "zed")], &Trace::off())
        .await;
    let has = |id: &str| {
        let subject = Value::String(id.to_owned());
        (
            got.state("gone", Some(&subject)),
            got.answer("gone", Some(&subject)).status == SegmentStatus::StoreError,
        )
    };
    assert_eq!(
        (has("alice"), has("zed")),
        ((SegmentState::Member, false), (SegmentState::Unknown, true))
    );
}

/// Cluster seeds: the first is dead, the second is a node; the client finds the cluster through it, as it does without
/// the relay's own look at an address.
#[rstest]
#[tokio::test]
async fn a_dead_first_seed_does_not_hide_a_live_second_one() {
    let (servers, nodes) = cluster("seed").await;
    let key = default_key("", "s", semaffore_config::Layout::Set);
    assert_eq!(
        servers.first().unwrap().cli(&["-c", "SADD", &key, "alice"]),
        "1"
    );
    let store = connect_timed(
        &[
            format!("127.0.0.1:{}", free_port()),
            nodes.first().unwrap().clone(),
        ],
        "2s",
        "",
        &GlideOptions {
            cluster: true,
            read_from: None,
            read_only_endpoint: false,
            ..GlideOptions::default()
        },
    )
    .await;
    let segments = segments(Arc::clone(&store), ONE_SET);
    assert!(
        semaffore_testhelpers::wait_up(test_timeout(), async || store.ping().await).await,
        "cluster did not connect"
    );
    assert_eq!(
        state(&segments, "s", "alice").await,
        (SegmentState::Member, false)
    );
}

/// The calls told to the relay's timer; its clock moves 5 ms each time it is read, so each call takes 5 ms.
#[derive(Debug, Default)]
struct Told(std::sync::Mutex<Vec<String>>, std::sync::atomic::AtomicU32);

impl semaffore_core::CallTimer for Told {
    fn now(&self) -> Duration {
        Duration::from_millis(5)
            .saturating_mul(self.1.fetch_add(1, std::sync::atomic::Ordering::SeqCst))
    }

    fn ran(&self, call: &semaffore_core::TimedCall<'_>, took: Duration) {
        assert_eq!(took, Duration::from_millis(5), "{call:?}");
        self.0.lock().unwrap().push(format!("{call:?}"));
    }
}

/// Go `valkeyotel`: each command or pipeline of a lookup is timed.
#[rstest]
#[tokio::test]
async fn each_call_of_a_lookup_is_timed() {
    let server = Server::start("timed").await;
    let told = Arc::new(Told::default());
    let options = GlideOptions::default();
    options.pass_trace.calls().set(Arc::<Told>::clone(&told));
    let store = connect(&[server.address()], "", &options).await;
    let segments = segments(store, DEFS);
    told.0.lock().unwrap().clear();
    state(&segments, "s", "alice").await;
    assert_eq!(*told.0.lock().unwrap(), ["Command { failed: false }"]);

    // an error reply of one command of a pipeline fails the call, as it does the span
    server.cli(&[
        "SET",
        &default_key("", "s", semaffore_config::Layout::Set),
        "x",
    ]);
    told.0.lock().unwrap().clear();
    state(&segments, "s", "bob").await;
    assert_eq!(*told.0.lock().unwrap(), ["Command { failed: true }"]);
}
