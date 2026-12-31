//! One table for each method of `ValkeyStore` that needs a server; the tables of `probe`, with the scenarios of the
//! start check, are in `probe.rs`.

use crate::replica::{primary_and_replica, read_only};
use crate::{DEFS, Server, cluster, connect, segments, state};
use rstest::rstest;
use semaffore_core::{Awaited, Store, default_key};
use semaffore_testhelpers::{test_timeout, wait_until};
use semaffore_valkey::{GlideOptions, ValkeyStore, WriteError, slot_of};
use std::sync::Arc;
use std::time::Duration;

mod probe;

async fn up(store: &ValkeyStore) {
    assert!(semaffore_testhelpers::wait_up(test_timeout(), async || store.ping().await).await);
}

fn words(line: &str) -> Vec<String> {
    line.split_whitespace().map(str::to_owned).collect()
}

#[rstest]
#[case::a_server_that_answers(false, true)]
#[case::a_server_that_is_gone(true, false)]
#[tokio::test]
async fn ping(#[case] gone: bool, #[case] want: bool) {
    let server = Server::start("ping").await;
    let store = server.store().await;
    up(&store).await;
    if gone {
        server.signal("stop");
    }
    assert_eq!(store.ping().await, want);
}

#[rstest]
#[case::a_value("plain", Ok(Some("x")))]
#[case::a_missing_key("none", Ok(None))]
#[case::a_key_of_another_type("members", Err("WRONGTYPE"))]
#[tokio::test]
async fn get(#[case] key: &str, #[case] want: Result<Option<&str>, &str>) {
    let server = Server::start("get").await;
    server.cli(&["SET", "plain", "x"]);
    server.cli(&["SADD", "members", "ada"]);
    let store = server.store().await;
    up(&store).await;
    let got = store.get(key).await.map_err(|err| match err {
        WriteError::Refused { code, .. } => code,
        other => format!("{other:?}"),
    });
    assert_eq!(
        got,
        want.map(|value| value.map(str::to_owned))
            .map_err(str::to_owned)
    );
}

/// The reply code of each command, or that nothing was sent; a replica refuses a write as read-only.
#[rstest]
#[case::applied(false, &["SET a 1", "INCR a"], Ok(vec![None, None]))]
#[case::a_command_refused_alone(false, &["SET b x", "INCR b"], Ok(vec![None, Some("ERR")]))]
#[case::a_command_with_no_word(false, &[""], Err(WriteError::Owed))]
#[case::writes_to_the_primary(false, &["SET a 1"], Ok(vec![None]))]
#[case::writes_to_a_replica(true, &["SET a 1"], Err(WriteError::ReadOnly))]
#[tokio::test]
async fn transaction_by(
    #[case] replica: bool,
    #[case] lines: &[&str],
    #[case] want: Result<Vec<Option<&str>>, WriteError>,
) {
    let (primary, second) = primary_and_replica("transaction-by").await;
    let store = if replica {
        read_only(&second).await
    } else {
        primary.store().await
    };
    up(&store).await;
    let commands: Vec<Vec<String>> = lines.iter().map(|line| words(line)).collect();
    let got = store.transaction_by(&commands, None).await;
    let want = want.map(|codes| {
        codes
            .into_iter()
            .map(|code| code.map(str::to_owned))
            .collect::<Vec<_>>()
    });
    assert_eq!(got, want);
}

/// One evaluation is one send; each asks about its own id.
#[rstest]
#[case::none(0)]
#[case::one(1)]
#[case::two(2)]
#[tokio::test]
async fn lookup_sends(#[case] evaluations: u64) {
    let server = Server::start("sends").await;
    let store = server.store().await;
    up(&store).await;
    let segments = segments(Arc::clone(&store), DEFS);
    for nth in 0..evaluations {
        state(&segments, "s", &format!("user{nth}")).await;
    }
    assert_eq!(store.lookup_sends(), evaluations);
}

/// What the store says of the transaction of its lookups after one lookup: in use, refused by the server, or not
/// asked for by configuration.
#[rstest]
#[case::default_atomic("", &[], Some(true))]
#[case::atomic_true(", atomic: true", &[], Some(true))]
#[case::atomic_false(", atomic: false", &[], None)]
#[case::refused("", &["-exec"], Some(false))]
#[case::refused_to_the_user("", &["-multi", "-exec"], Some(false))]
#[tokio::test]
async fn transaction_enabled(
    #[case] extra: &str,
    #[case] denied: &[&str],
    #[case] want: Option<bool>,
) {
    let server = Server::start("enabled").await;
    for command in denied {
        server.cli(&["ACL", "SETUSER", "default", command]);
    }
    let store = server.store_with(extra).await;
    up(&store).await;
    state(&segments(Arc::clone(&store), DEFS), "s", "alice").await;
    assert_eq!(store.transaction_enabled(), want);
}

/// The tries that ended after `lookups` evaluations, with the next try due at once. A refused transaction is answered
/// by a plain call; the call after it starts the one try.
#[rstest]
#[case::allowed("", &[], 2, 0)]
#[case::atomic_false(", atomic: false", &["-multi", "-exec"], 2, 0)]
#[case::refused_and_no_call_after_it("", &["-multi", "-exec"], 1, 0)]
#[case::refused_and_tried_by_the_next_call("", &["-multi", "-exec"], 2, 1)]
#[tokio::test]
async fn transaction_tries(
    #[case] extra: &str,
    #[case] denied: &[&str],
    #[case] lookups: u64,
    #[case] want: u64,
) {
    let server = Server::start("tries").await;
    for command in denied {
        server.cli(&["ACL", "SETUSER", "default", command]);
    }
    let options = GlideOptions {
        transaction_recheck: Some(Duration::ZERO),
        ..GlideOptions::default()
    };
    let store = connect(&[server.address()], extra, &options).await;
    up(&store).await;
    let segments = segments(Arc::clone(&store), DEFS);
    segments.declare_uses();
    for nth in 0..lookups {
        state(&segments, "s", &format!("user{nth}")).await;
    }
    // the try runs in the background
    let ended = wait_until(Duration::from_millis(20), async || {
        store.transaction_tries() >= want
    })
    .await;
    assert!(ended, "the try did not end");
    // closing ends a running try, and an ended try is counted: one started by mistake shows
    store.close().await;
    assert_eq!(store.transaction_tries(), want);
}

#[rstest]
#[case::a_primary(false)]
#[case::a_replica_only_endpoint(true)]
#[tokio::test]
async fn read_only_endpoint(#[case] replica: bool) {
    let (primary, second) = primary_and_replica("endpoint").await;
    let store = if replica {
        read_only(&second).await
    } else {
        primary.store().await
    };
    up(&store).await;
    assert_eq!(store.read_only_endpoint(), replica);
}

/// A standalone server has no node clients to make again.
#[rstest]
#[case::answering(false)]
#[case::gone(true)]
#[tokio::test]
async fn node_remakes_running(#[case] gone: bool) {
    let server = Server::start("remakes").await;
    let store = server.store().await;
    up(&store).await;
    if gone {
        server.signal("stop");
        let _ = store.ping().await;
    }
    assert_eq!(store.node_remakes_running(), 0);
}

/// The node that owns the slot of the key is silent or not: a silent one has its client made again.
#[rstest]
#[case::every_node_answers(false, 0)]
#[case::a_silent_node(true, 1)]
#[tokio::test(flavor = "multi_thread")]
async fn node_remakes_running_in_a_cluster(#[case] silent: bool, #[case] want: usize) {
    let (servers, nodes) = cluster("remaking").await;
    let store = connect(
        &nodes,
        ", timeouts: {connect: 120s}",
        &GlideOptions::default(),
    )
    .await;
    up(&store).await;
    let key = default_key("", "held", semaffore_config::Layout::Set);
    // `--cluster create` deals the slots in order
    let owner = match slot_of(&key) {
        0..=5460 => 0,
        5461..=10922 => 1,
        _ => 2,
    };
    servers[owner].cli(&["-c", "SADD", &key, "alice"]);
    assert!(store.members(&key).await.unwrap().is_some());
    if silent {
        servers[owner].signal("pause");
    }
    let seen = wait_until(Duration::from_millis(200), async || {
        let _answer = store.members(&key).await;
        store.node_remakes_running() == want
    })
    .await;
    assert!(seen, "the count never was {want}");
    assert_eq!(store.node_remakes_running(), want);
    if silent {
        servers[owner].signal("unpause");
    }
}
