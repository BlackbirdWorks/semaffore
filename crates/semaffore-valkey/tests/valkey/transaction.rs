//! Lookup calls in and out of `MULTI`, and the replies that classify them.

use crate::{DEFS, Server, connect, segments, state};
use rstest::rstest;
use semaffore_core::Store;
use semaffore_core::{StoreError, Trace, default_key};
use semaffore_rules::{SegmentLookup, SegmentState};
use semaffore_testhelpers::segment_stats;
use semaffore_testhelpers::wait_until;
use semaffore_valkey::{GlideError, GlideOptions, WriteError, classify};
use serde_json::Value;
use std::sync::Arc;
use std::time::Duration;

#[rstest]
#[tokio::test]
async fn one_round_trip_for_three_mixed_segments_and_the_server_agrees() {
    let server = Server::start("trip").await;
    server.cli(&[
        "SADD",
        &default_key("", "s", semaffore_config::Layout::Set),
        "alice",
    ]);
    server.cli(&["SET", "semaphore:segment:k:alice", "1"]);
    let segments = segments(server.store().await, DEFS);
    let before = (server.calls("smismember"), server.calls("exists"));
    let tx_before = (server.calls("multi"), server.calls("exec"));
    let got = segments
        .prefetch_traced(
            &[("s", "alice"), ("k", "alice"), ("gone", "alice")],
            &Trace::off(),
        )
        .await;
    let subject = Value::String("alice".to_owned());
    assert_eq!(got.state("s", Some(&subject)), SegmentState::Member);
    assert_eq!(got.state("k", Some(&subject)), SegmentState::Member);
    assert_eq!(got.state("gone", Some(&subject)), SegmentState::Unknown);
    let stats = segment_stats(&segments);
    assert_eq!(stats.round_trips, 1);
    let after = (server.calls("smismember"), server.calls("exists"));
    // client: SMISMEMBER for `s` and `gone`; EXISTS for `k` and for the key of `gone`
    assert_eq!((stats.members_commands, stats.exists_commands), (2, 2));
    assert_eq!(
        (
            after.0.saturating_sub(before.0),
            after.1.saturating_sub(before.1)
        ),
        (stats.members_commands, stats.exists_commands)
    );
    // `atomic` unset is on, as in semaphore: the call is ONE MULTI ... EXEC
    let tx_after = (server.calls("multi"), server.calls("exec"));
    assert_eq!(
        (
            tx_after.0.saturating_sub(tx_before.0),
            tx_after.1.saturating_sub(tx_before.1)
        ),
        (1, 1)
    );
}

#[rstest]
#[tokio::test]
async fn atomic_false_sends_no_transaction() {
    let server = Server::start("plain").await;
    server.cli(&[
        "SADD",
        &default_key("", "s", semaffore_config::Layout::Set),
        "alice",
    ]);
    let segments = segments(server.store_with(", atomic: false").await, DEFS);
    let before = (server.calls("multi"), server.calls("exec"));
    let got = segments
        .prefetch_traced(&[("s", "alice")], &Trace::off())
        .await;
    let subject = Value::String("alice".to_owned());
    assert_eq!(got.state("s", Some(&subject)), SegmentState::Member);
    let after = (server.calls("multi"), server.calls("exec"));
    assert_eq!(
        (
            after.0.saturating_sub(before.0),
            after.1.saturating_sub(before.1)
        ),
        (0, 0)
    );
}

#[rstest]
#[case::readonly(
    GlideError::Request("READONLY You can't write against a read only replica.".to_owned()),
    StoreError::ReadOnly
)]
#[case::readonly_signalled(
    GlideError::Request("An error was signalled by the server: - ReadOnly: You can't write against a read only replica.".to_owned()),
    StoreError::ReadOnly
)]
#[case::readonly_aborts_a_transaction(
    GlideError::ExecAbort("EXECABORT Transaction discarded because of: READONLY You can't write against a read only replica.".to_owned()),
    StoreError::ReadOnly
)]
#[case::wrongtype(GlideError::Request("WRONGTYPE bad".to_owned()), StoreError::WrongType)]
#[case::moved(GlideError::Request("MOVED 3999 127.0.0.1:6381".to_owned()), StoreError::Protocol)]
#[case::another_abort(GlideError::ExecAbort("EXECABORT other".to_owned()), StoreError::Protocol)]
#[case::timeout(GlideError::Timeout("t".to_owned()), StoreError::Unavailable)]
#[case::lost_connection(GlideError::Connection("c".to_owned()), StoreError::Unavailable)]
fn classification_of_replies(#[case] err: GlideError, #[case] want: StoreError) {
    assert_eq!(classify(&err), want);
}

/// The reply texts as GLIDE 0.10 words them, from a real server (NOPERM through an ACL user, WRONGTYPE through a key
/// of another type, ERR through an unknown command) and literals for what a test cannot provoke.
#[rstest]
#[tokio::test]
async fn write_errors_are_classified_by_the_reply_code_of_a_real_server() {
    let server = Server::start("write-codes").await;
    server.cli(&["SET", "plain", "x"]);
    server.cli(&["ACL", "SETUSER", "default", "-set"]);
    let store = connect(
        &[server.address()],
        ", timeouts: {io: 5s}",
        &GlideOptions::default(),
    )
    .await;
    let command = |parts: &[&str]| parts.iter().map(|p| (*p).to_owned()).collect::<Vec<_>>();
    assert_eq!(
        store
            .transaction_by(
                &[
                    command(&["HINCRBY", "h", "f", "1"]),
                    command(&["SET", "m", "v"])
                ],
                None
            )
            .await,
        Err(WriteError::Refused {
            code: "NOPERM".to_owned(),
            command: Some("set".to_owned())
        }),
        "the marker command alone"
    );
    assert_eq!(server.cli(&["HGET", "h", "f"]), "", "nothing was applied");
    assert_eq!(
        store
            .transaction_by(
                &[
                    command(&["HINCRBY", "h", "g", "1"]),
                    command(&["HINCRBY", "plain", "f", "1"]),
                    command(&["HINCRBY", "h", "g", "1"])
                ],
                None
            )
            .await,
        Ok(vec![None, Some("WRONGTYPE".to_owned()), None]),
        "a command refused inside an applied EXEC is its own reply; the others are applied"
    );
    assert_eq!(server.cli(&["HGET", "h", "g"]), "2");
    assert_eq!(
        store
            .transaction_by(&[command(&["NOSUCHCOMMAND", "x"])], None)
            .await,
        Err(WriteError::Refused {
            code: "ERR".to_owned(),
            command: None
        })
    );
    server.cli(&["ACL", "SETUSER", "default", "-get"]);
    assert_eq!(
        store.get("plain").await,
        Err(WriteError::Refused {
            code: "NOPERM".to_owned(),
            command: Some("get".to_owned())
        })
    );
}

#[rstest]
#[tokio::test]
async fn a_refused_transaction_falls_back_to_one_plain_call_and_is_tried_again() {
    let server = Server::start("no-multi").await;
    let key = default_key("", "s", semaffore_config::Layout::Set);
    server.cli(&["SADD", &key, "alice", "bob", "carol"]);
    server.cli(&["ACL", "SETUSER", "default", "-multi", "-exec"]);
    // the user reaches the keys of the segments only: the try of the transaction must not need any other key
    server.cli(&["ACL", "SETUSER", "default", "resetkeys", "~semaphore:*"]);
    let options = GlideOptions {
        transaction_recheck: Some(Duration::from_millis(50)),
        ..GlideOptions::default()
    };
    let store = connect(&[server.address()], "", &options).await;
    assert_eq!(store.transaction_enabled(), Some(true));
    let segments = segments(Arc::clone(&store), DEFS);
    // the loader tells the store which keys the segments use: the try of the transaction reads the first of them
    segments.declare_uses();
    // the first evaluation: refused once, answered by the plain call, the transaction is off
    assert_eq!(
        state(&segments, "s", "alice").await,
        (SegmentState::Member, false)
    );
    assert_eq!(store.transaction_enabled(), Some(false));
    // from now on ONE plain call per evaluation: one SMISMEMBER on the server, no MULTI
    let (smis, multi) = (server.calls("smismember"), server.calls("multi"));
    let trips = segment_stats(&segments).round_trips;
    assert_eq!(
        state(&segments, "s", "bob").await,
        (SegmentState::Member, false)
    );
    assert_eq!(
        state(&segments, "s", "zed").await,
        (SegmentState::NotMember, false)
    );
    assert_eq!(
        segment_stats(&segments).round_trips,
        trips.saturating_add(2)
    );
    // the two evaluations, and any try of the transaction in the background (its lookup command runs plain when
    // MULTI is refused): never one inside a MULTI
    assert!(server.calls("smismember").saturating_sub(smis) >= 2);
    assert_eq!(server.calls("multi"), multi);
    // the user may run MULTI again: a try in the background restores the transaction, no evaluation waits for it
    server.cli(&["ACL", "SETUSER", "default", "+multi", "+exec"]);
    let mut n = 0_u32;
    let restored = wait_until(Duration::from_millis(20), async || {
        if store.transaction_enabled() == Some(true) {
            return true;
        }
        n = n.saturating_add(1);
        assert_eq!(
            state(&segments, "s", &format!("x{n}")).await,
            (SegmentState::NotMember, false)
        );
        store.transaction_enabled() == Some(true)
    })
    .await;
    assert!(restored, "the transaction was not restored");
    assert!(store.transaction_tries() >= 1);
    let (multi, exec) = (server.calls("multi"), server.calls("exec"));
    assert_eq!(
        state(&segments, "s", "carol").await,
        (SegmentState::Member, false)
    );
    assert_eq!(
        (
            server.calls("multi").saturating_sub(multi),
            server.calls("exec").saturating_sub(exec)
        ),
        (1, 1)
    );
}

#[rstest]
#[tokio::test]
async fn an_explicit_atomic_never_falls_back() {
    let server = Server::start("explicit-atomic").await;
    server.cli(&[
        "SADD",
        &default_key("", "s", semaffore_config::Layout::Set),
        "alice",
    ]);
    server.cli(&["ACL", "SETUSER", "default", "-multi", "-exec"]);
    let store = server.store_with(", atomic: true").await;
    let segments = segments(Arc::clone(&store), DEFS);
    // the lookup fails (store error: onError notMember, told as failed) and the transaction stays asked for
    let (got, failed) = state(&segments, "s", "alice").await;
    assert_eq!((got, failed), (SegmentState::NotMember, true));
    assert_eq!(store.transaction_enabled(), Some(true));
}

#[rstest]
#[tokio::test]
async fn a_refused_lookup_command_is_that_lookups_error_and_never_turns_the_transaction_off() {
    let server = Server::start("no-smismember").await;
    server.cli(&[
        "SADD",
        &default_key("", "s", semaffore_config::Layout::Set),
        "alice",
    ]);
    // MULTI and EXEC are allowed, the lookup command is not: the refusal is read at the queued command
    server.cli(&["ACL", "SETUSER", "default", "-smismember"]);
    let store = server.store().await;
    let segments = segments(Arc::clone(&store), DEFS);
    let (multi, exec) = (server.calls("multi"), server.calls("exec"));
    for _ in 0..2 {
        let (got, failed) = state(&segments, "s", "alice").await;
        assert_eq!((got, failed), (SegmentState::NotMember, true));
        assert_eq!(store.transaction_enabled(), Some(true));
    }
    // both evaluations went through MULTI/EXEC, and no plain rerun was sent
    assert_eq!(server.calls("multi").saturating_sub(multi), 2);
    assert_eq!(server.calls("exec").saturating_sub(exec), 2);
    assert_eq!(store.transaction_tries(), 0);
}

#[rstest]
#[tokio::test]
async fn a_user_without_exec_only_falls_back_to_the_plain_call() {
    let server = Server::start("no-exec").await;
    server.cli(&[
        "SADD",
        &default_key("", "s", semaffore_config::Layout::Set),
        "alice",
    ]);
    server.cli(&["ACL", "SETUSER", "default", "-exec"]);
    let store = server.store().await;
    let segments = segments(Arc::clone(&store), DEFS);
    assert_eq!(
        state(&segments, "s", "alice").await,
        (SegmentState::Member, false)
    );
    assert_eq!(store.transaction_enabled(), Some(false));
}
