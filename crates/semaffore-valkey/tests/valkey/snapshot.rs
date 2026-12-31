//! Snapshot segments, their versions and the metadata that moves them.

use crate::{
    Cut, DEFS, META_DEFS, Server, announce, connect, meta_key_of, pass, segments, state, tick,
};
use rstest::rstest;
use semaffore_core::{Store, StoreError, default_key};
use semaffore_rules::SegmentState;
use semaffore_testhelpers::segment_stats;
use semaffore_testhelpers::test_timeout;
use semaffore_valkey::GlideOptions;

#[rstest]
#[tokio::test]
async fn snapshot_loads_and_a_version_bump_reloads() {
    let server = Server::start("snapshot").await;
    let key = default_key("", "snap", semaffore_config::Layout::Set);
    server.cli(&["SADD", &key, "alice"]);
    server.cli(&["SET", "snap-version", "1"]);
    let segments = segments(server.store().await, DEFS);
    // the watcher reads the declared key (as the loader does at build), the flag pass loads the set
    assert_eq!(segments.follow_meta().await, 0);
    assert_eq!(segments.refresh().await, 0);
    assert_eq!(
        state(&segments, "snap", "alice").await.0,
        SegmentState::Member
    );
    assert_eq!(
        state(&segments, "snap", "bob").await.0,
        SegmentState::NotMember
    );
    server.cli(&["SADD", &key, "bob"]);
    // same version: not reloaded
    assert_eq!(tick(&segments, 6).await, 0);
    assert_eq!(
        state(&segments, "snap", "bob").await.0,
        SegmentState::NotMember
    );
    server.cli(&["SET", "snap-version", "2"]);
    assert_eq!(tick(&segments, 12).await, 0);
    assert_eq!(
        state(&segments, "snap", "bob").await.0,
        SegmentState::Member
    );
    assert_eq!(segment_stats(&segments).snapshot_loads, 2);
}

/// A declared `version.key` is read by the watcher in one pipelined call with the metadata, for a snapshot (the set is
/// pulled again) and for a lookup (the cached answers are dropped); a key that is gone is a change once.
#[rstest]
#[tokio::test]
async fn declared_version_keys_are_followed_through_the_watcher_call() {
    const YAML: &str = "segments:
  - {name: snap, connection: v, mode: snapshot, version: {key: snap-version, interval: 1s}}
  - {name: look, connection: v, mode: lookup, lru: {hold: false}, version: {key: look-version, interval: 1s}}
  - {name: plain, connection: v, mode: lookup}
";
    let server = Server::start("declared").await;
    let snap = default_key("", "snap", semaffore_config::Layout::Set);
    let look = default_key("", "look", semaffore_config::Layout::Set);
    server.cli(&["SADD", &snap, "alice"]);
    server.cli(&["SADD", &look, "alice"]);
    server.cli(&["SET", "snap-version", "1"]);
    server.cli(&["SET", "look-version", "1"]);
    let segments = segments(server.store().await, YAML);
    assert_eq!(segments.follow_meta().await, 0);
    assert_eq!(segments.refresh().await, 0);
    // the first poll of the watcher is due at once (`snapNext` and `lookupNext` start at 0): it reads the version keys, and
    // the versions are the ones the sets were read under, so nothing is pulled
    assert_eq!(tick(&segments, 0).await, 0);
    assert_eq!(
        state(&segments, "snap", "alice").await.0,
        SegmentState::Member
    );
    assert_eq!(
        state(&segments, "look", "alice").await.0,
        SegmentState::Member
    );
    // the writer swaps the members and bumps both versions; the watcher call sees it, no flag pass runs
    server.cli(&["SREM", &snap, "alice"]);
    server.cli(&["SADD", &snap, "bob"]);
    server.cli(&["SREM", &look, "alice"]);
    server.cli(&["SET", "snap-version", "2"]);
    // the lookup answer is cached until its version moves
    assert_eq!(
        state(&segments, "look", "alice").await.0,
        SegmentState::Member
    );
    server.cli(&["SET", "look-version", "2"]);
    assert_eq!(tick(&segments, 6).await, 0);
    assert_eq!(
        state(&segments, "snap", "bob").await.0,
        SegmentState::Member
    );
    assert_eq!(
        state(&segments, "snap", "alice").await.0,
        SegmentState::NotMember
    );
    assert_eq!(
        state(&segments, "look", "alice").await.0,
        SegmentState::NotMember
    );
    assert_eq!(segment_stats(&segments).snapshot_loads, 2);
    // the version key is deleted: a change, once
    server.cli(&["SADD", &look, "alice"]);
    server.cli(&["DEL", "look-version"]);
    assert_eq!(tick(&segments, 12).await, 0);
    assert_eq!(
        state(&segments, "look", "alice").await.0,
        SegmentState::Member
    );
}

#[rstest]
#[tokio::test]
async fn the_metadata_of_all_segments_is_one_pipelined_call_and_a_new_version_pulls() {
    let server = Server::start("meta").await;
    for name in ["a", "b", "l"] {
        server.cli(&[
            "SADD",
            &default_key("", name, semaffore_config::Layout::Set),
            "alice",
        ]);
        announce(&server, name, "1");
    }
    let mut at = 0;
    let segments = segments(server.store().await, META_DEFS);
    let (hmget, multi) = (server.calls("hmget"), server.calls("multi"));
    // the first read of the metadata (one call, three keys), the first load, then the first poll of the watcher, due at
    // once: the metadata is read again in one call
    assert_eq!(segments.follow_meta().await, 0);
    assert_eq!(segments.refresh().await, 0);
    assert_eq!(tick(&segments, 0).await, 0);
    // three keys, ONE call of the relay for each read, two reads (the build, the first poll); no transaction around them
    assert_eq!(segment_stats(&segments).meta_reads, 2);
    assert_eq!(server.calls("hmget").saturating_sub(hmget), 6);
    assert_eq!(server.calls("multi"), multi);
    assert_eq!(segment_stats(&segments).snapshot_loads, 2);
    let status = segments.meta_of("a").unwrap();
    assert_eq!(
        (status.meta.version, status.meta.members),
        (Some(1), Some(1))
    );
    assert!(!status.stale);
    // the same version: nothing is pulled, and the lookup keeps its cached answer without a call
    server.cli(&[
        "SADD",
        &default_key("", "a", semaffore_config::Layout::Set),
        "bob",
    ]);
    assert_eq!(state(&segments, "l", "alice").await.0, SegmentState::Member);
    let trips = segment_stats(&segments).round_trips;
    pass(&segments, &mut at).await;
    assert_eq!(segment_stats(&segments).snapshot_loads, 2);
    assert_eq!(state(&segments, "l", "alice").await.0, SegmentState::Member);
    assert_eq!(segment_stats(&segments).round_trips, trips);
    assert_eq!(
        state(&segments, "a", "bob").await.0,
        SegmentState::NotMember
    );
    // announce a new version of `a` and of the lookup `l`: `a` pulls, `l` asks the store again
    announce(&server, "a", "2");
    server.cli(&[
        "SREM",
        &default_key("", "l", semaffore_config::Layout::Set),
        "alice",
    ]);
    announce(&server, "l", "2");
    pass(&segments, &mut at).await;
    assert_eq!(segment_stats(&segments).snapshot_loads, 3);
    assert_eq!(state(&segments, "a", "bob").await.0, SegmentState::Member);
    assert_eq!(
        state(&segments, "l", "alice").await.0,
        SegmentState::NotMember
    );
    assert_eq!(
        segment_stats(&segments).round_trips,
        trips.saturating_add(1)
    );
    // a key of another kind is read as no metadata; the snapshot is then read at every refresh
    server.cli(&["DEL", &meta_key_of("b")]);
    server.cli(&["SET", &meta_key_of("b"), "x"]);
    let loads = segment_stats(&segments).snapshot_loads;
    assert_eq!(pass(&segments, &mut at).await, 0);
    assert_eq!(pass(&segments, &mut at).await, 0);
    assert_eq!(
        segment_stats(&segments).snapshot_loads,
        loads.saturating_add(2)
    );
    assert_eq!(segments.meta_of("b"), None);
}

#[rstest]
#[tokio::test]
async fn a_user_without_hmget_turns_the_following_off() {
    let server = Server::start("meta-denied").await;
    let key = default_key("", "a", semaffore_config::Layout::Set);
    server.cli(&["SADD", &key, "alice"]);
    announce(&server, "a", "1");
    server.cli(&["ACL", "SETUSER", "default", "-hmget"]);
    let mut at = 0;
    let segments = segments(server.store().await, META_DEFS);
    assert_eq!(pass(&segments, &mut at).await, 0);
    assert_eq!(segment_stats(&segments).meta_reads, 1);
    // off: no second read; the snapshot is read in full at each refresh
    let loads = segment_stats(&segments).snapshot_loads;
    assert_eq!(pass(&segments, &mut at).await, 0);
    assert_eq!(segment_stats(&segments).meta_reads, 1);
    // both snapshots (`a` and `b`) are read again
    assert_eq!(
        segment_stats(&segments).snapshot_loads,
        loads.saturating_add(2)
    );
    assert_eq!(segments.meta_of("a"), None);
    assert_eq!(state(&segments, "a", "alice").await.0, SegmentState::Member);
}

/// Go `time.Parse(time.RFC3339Nano)`: which `updatedAt` of the metadata hash is read.
#[rstest]
#[case::utc("2026-12-20T10:00:00Z", true)]
#[case::nanoseconds_and_an_offset("2026-12-20T10:00:00.123456789+01:00", true)]
#[case::a_space("2026-12-20 10:00:00Z", false)]
#[case::a_small_t("2026-12-20t10:00:00Z", false)]
#[case::a_small_z("2026-12-20T10:00:00z", false)]
#[case::an_offset_without_a_colon("2026-12-20T10:00:00+0100", false)]
#[case::no_offset("2026-12-20T10:00:00", false)]
#[tokio::test]
async fn metadata_updated_at(#[case] at: &str, #[case] found: bool) {
    let server = Server::start("meta-time").await;
    let store = server.store().await;
    let key = meta_key_of("t");
    server.cli(&[
        "HSET",
        &key,
        "version",
        "1",
        "updatedAt",
        at,
        "layout",
        "set",
        "mode",
        "snapshot",
    ]);
    let read = store.metadata(std::slice::from_ref(&key)).await.unwrap();
    assert_eq!(
        matches!(read.first(), Some(semaffore_core::MetaRead::Found(_))),
        found
    );
}

/// The background reads of a store that goes away say the store is unavailable, never an empty answer: semaphore
/// keeps what it holds on such an error.
#[rstest]
#[tokio::test]
async fn metadata_and_version_reads_of_a_store_that_goes_away_are_unavailable() {
    let server = Server::start("reads-away").await;
    server.cli(&["SET", "ver", "1"]);
    let proxy = Cut::start(server.port).await;
    let store = connect(
        &[format!("127.0.0.1:{}", proxy.port)],
        ", timeouts: {connect: 60s, io: 5s}",
        &GlideOptions::default(),
    )
    .await;
    assert!(semaffore_testhelpers::wait_up(test_timeout(), async || store.ping().await).await);
    let keys = vec![meta_key_of("a")];
    let versions = vec!["ver".to_owned()];
    assert!(store.version("ver").await.unwrap().is_some(), "before");
    assert_eq!(store.metadata(&keys).await.unwrap().len(), 1, "before");

    proxy.down.send_replace(true);
    let got = [
        store.version("ver").await.err(),
        store.metadata(&keys).await.err(),
        store.watch(&versions, &keys).await.err(),
        store.size("ver").await.err(),
    ];
    assert_eq!(
        got,
        [(); 4].map(|()| Some(StoreError::Unavailable)),
        "version, metadata, watch, size"
    );
}

/// The commands of the user guide, "Quick local testing with `valkey-cli`" (`segments-sdk.md`): the hash they write is
/// used, and raising its `version` shows each change within one metadata interval, with no wait for the cache to end.
#[rstest]
#[case::set_snapshot("snapshot", "set", "semaphore:segment:{beta-testers}", "beta-testers")]
#[case::set_lookup("lookup", "set", "semaphore:segment:{beta-testers}", "beta-testers")]
#[case::keys_lookup(
    "lookup",
    "keys",
    "semaphore:segment:enterprise-accounts:acct-9",
    "enterprise-accounts"
)]
#[tokio::test]
async fn a_version_raised_by_hand_shows_the_change(
    #[case] mode: &str,
    #[case] layout: &str,
    #[case] member_key: &str,
    #[case] name: &str,
) {
    let server = Server::start("by-hand").await;
    let id = "acct-9";
    let add: &[&str] = match layout {
        "keys" => &["SET", member_key, "1"],
        _ => &["SADD", member_key, id],
    };
    let remove: &[&str] = match layout {
        "keys" => &["DEL", member_key],
        _ => &["SREM", member_key, id],
    };
    let meta = format!("semaphore:segment:{{{name}}}:meta");
    server.cli(add);
    server.cli(&[
        "HSET",
        &meta,
        "format",
        "1",
        "version",
        "1",
        "updatedAt",
        "2026-01-01T00:00:00Z",
        "layout",
        layout,
        "mode",
        mode,
    ]);
    let yaml =
        format!("segments:\n  - {{name: {name}, connection: v, mode: {mode}, layout: {layout}}}\n");
    let mut at = 0;
    let segments = segments(server.store().await, &yaml);
    pass(&segments, &mut at).await;
    assert_eq!(state(&segments, name, id).await.0, SegmentState::Member);
    // The same command each time: the version has to move on every change, not on the first alone.
    let bump: &[&str] = &["HINCRBY", &meta, "version", "1"];
    server.cli(remove);
    server.cli(bump);
    pass(&segments, &mut at).await;
    assert_eq!(state(&segments, name, id).await.0, SegmentState::NotMember);
    server.cli(add);
    server.cli(bump);
    pass(&segments, &mut at).await;
    assert_eq!(state(&segments, name, id).await.0, SegmentState::Member);
}
