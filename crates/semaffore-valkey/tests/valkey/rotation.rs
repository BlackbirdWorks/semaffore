//! A password file that changes under a running store.

use crate::{
    NOW, ROTATED, Rotation, answers, export_once, record, seg, segments, state, tick_next,
    usage_sink,
};
use rstest::rstest;
use semaffore_core::{
    Check, CheckTally, Checked, Class, ProbePlan, Store, TimerWaiter, default_key, run_check,
};
use semaffore_rules::SegmentState;
use semaffore_testhelpers::capture_logs;
use semaffore_testhelpers::{test_timeout, wait_until};
use semaffore_valkey::Retention;
use semaffore_valkey::ValkeyStore;
use std::sync::Arc;
use std::time::Duration;
use tokio_util::sync::CancellationToken;

/// The safe order: the new password is added on the server, the file is written, the old one is removed, and the
/// connections are dropped. The relay reads the file again for the client it makes and goes on, with no restart.
#[rstest]
#[tokio::test]
async fn a_rotated_password_file_is_read_again() {
    let log = capture_logs();
    let row = Rotation::start("rotate").await;
    let set = default_key("", "s", semaffore_config::Layout::Set);
    let snap = default_key("", "snap", semaffore_config::Layout::Set);
    row.server.cli(&["SADD", &set, "alice", "bob"]);
    row.server.cli(&["SADD", &snap, "alice"]);
    row.server.cli(&["SET", "snap-version", "1"]);
    let mut at = 0;
    let segments = segments(row.store().await, ROTATED);
    let sink = usage_sink(row.store().await, Retention::default());
    assert_eq!(segments.follow_meta().await, 0);
    assert_eq!(segments.refresh().await, 0);
    assert_eq!(tick_next(&segments, &mut at).await, 0);
    assert!(answers(&segments, "alice").await);
    export_once(&sink, &[record("s", "a", 3, NOW)]).await;

    row.acl(&format!(">{}", row.new));
    row.write_file();
    row.acl(&format!("<{}", row.old));
    row.drop_connections();

    export_once(&sink, &[record("s", "a", 4, NOW)]).await;
    assert!(
        wait_until(Duration::from_millis(200), async || {
            answers(&segments, "bob").await
        })
        .await,
        "the lookups never answered again: {}",
        log.text()
    );
    row.server.cli(&["SADD", &snap, "carol"]);
    row.server.cli(&["SET", "snap-version", "2"]);
    assert!(
        wait_until(Duration::from_millis(200), async || {
            tick_next(&segments, &mut at).await;
            state(&segments, "snap", "carol").await.0 == SegmentState::Member
        })
        .await,
        "the snapshot never followed the change: {}",
        log.text()
    );
    export_once(&sink, &[record("s", "a", 5, NOW)]).await;
    assert_eq!(
        row.server
            .cli(&["HGET", "semaphore:usage:v1:{s}:d:2099-12-31", "a"]),
        "12"
    );
    row.no_password_in(&log.text());
}

/// The unsafe order: the server changes before the file. The lookups follow `onError`, the connection check says
/// `auth`, and the relay recovers by itself once the file has the new value.
#[rstest]
#[tokio::test]
async fn a_password_changed_before_its_file_recovers_when_the_file_follows() {
    let log = capture_logs();
    let row = Rotation::start("rotate-late").await;
    let set = default_key("", "s", semaffore_config::Layout::Set);
    row.server.cli(&["SADD", &set, "alice", "bob"]);
    let store = row.store().await;
    let segments = segments(Arc::<ValkeyStore>::clone(&store), ROTATED);
    assert!(answers(&segments, "alice").await);
    store.declare(&ProbePlan::of(&[seg("lookup", &set, false, None)]));
    assert_eq!(store.probe().await, Check::Passed);

    row.acl("resetpass");
    row.acl(&format!(">{}", row.new));
    row.drop_connections();

    assert_eq!(
        state(&segments, "s", "bob").await,
        (SegmentState::Unknown, true)
    );
    assert_eq!(store.probe().await, Check::Failed(Class::Auth, ""));
    let stop = CancellationToken::new();
    let checked = Checked {
        name: "v",
        store: store.as_ref(),
        bound: test_timeout(),
        used_elsewhere: false,
    };
    run_check(checked, &TimerWaiter, stop, &CheckTally::new(1)).await;
    assert_eq!(log.lines_with("error=auth cause="), 1, "{}", log.text());

    // a file that is emptied makes no client: never a login without the password
    std::fs::write(row.file.path(), "\n").unwrap();
    assert!(
        wait_until(Duration::from_millis(200), async || {
            !answers(&segments, "bob").await
                && log.lines_with("password: the secret cannot be read or is empty") > 0
        })
        .await,
        "no client was tried with the empty file: {}",
        log.text()
    );

    row.write_file();
    assert!(
        wait_until(Duration::from_millis(200), async || {
            answers(&segments, "bob").await
        })
        .await,
        "the lookups never recovered: {}",
        log.text()
    );
    assert_eq!(store.probe().await, Check::Passed);
    row.no_password_in(&log.text());
}
