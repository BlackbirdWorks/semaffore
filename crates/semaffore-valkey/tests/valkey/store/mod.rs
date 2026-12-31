//! One table for each method of `ValkeyStore` that needs a server.

use crate::replica::{primary_and_replica, read_only};
use crate::{DEFS, Server, segments, state};
use rstest::rstest;
use semaffore_testhelpers::test_timeout;
use semaffore_valkey::{ValkeyStore, WriteError};
use std::sync::Arc;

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

/// The reply code of each command, or that nothing was sent.
#[rstest]
#[case::applied(&["SET a 1", "INCR a"], Ok(vec![None, None]))]
#[case::a_command_refused_alone(&["SET b x", "INCR b"], Ok(vec![None, Some("ERR")]))]
#[case::a_command_with_no_word(&[""], Err(WriteError::Owed))]
#[tokio::test]
async fn transaction_by(
    #[case] lines: &[&str],
    #[case] want: Result<Vec<Option<&str>>, WriteError>,
) {
    let server = Server::start("transaction-by").await;
    let store = server.store().await;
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

/// Whether lookups run in a transaction after one lookup.
#[rstest]
#[case::unset("", &[], true)]
#[case::atomic_false(", atomic: false", &[], false)]
#[case::refused_to_the_user("", &["-multi", "-exec"], false)]
#[tokio::test]
async fn transaction_enabled(#[case] extra: &str, #[case] denied: &[&str], #[case] want: bool) {
    let server = Server::start("enabled").await;
    for command in denied {
        server.cli(&["ACL", "SETUSER", "default", command]);
    }
    let store = server.store_with(extra).await;
    up(&store).await;
    state(&segments(Arc::clone(&store), DEFS), "s", "alice").await;
    assert_eq!(store.transaction_enabled(), want);
}

/// No try is counted unless the transaction was refused.
#[rstest]
#[case::allowed("")]
#[case::atomic_false(", atomic: false")]
#[tokio::test]
async fn transaction_tries(#[case] extra: &str) {
    let server = Server::start("tries").await;
    let store = server.store_with(extra).await;
    up(&store).await;
    state(&segments(Arc::clone(&store), DEFS), "s", "alice").await;
    assert_eq!(store.transaction_tries(), 0);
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

#[rstest]
#[case::writes_to_the_primary(false, 0)]
#[case::writes_to_a_replica(true, 2)]
#[tokio::test]
async fn read_only_refusals(#[case] replica: bool, #[case] want: u64) {
    let (primary, second) = primary_and_replica("refusals").await;
    let store = if replica {
        read_only(&second).await
    } else {
        primary.store().await
    };
    up(&store).await;
    for _ in 0..2 {
        drop(store.transaction_by(&[words("SET a 1")], None).await);
    }
    assert_eq!(store.read_only_refusals(), want);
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
