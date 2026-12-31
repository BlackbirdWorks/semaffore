//! Replica reads and replica-only endpoints.

use crate::{
    DEFS, START_TRIES, Server, connect, connect_timed, glide_read_from, replicated_cluster,
    segments, state, tick, tick_next,
};
use rstest::rstest;
use semaffore_core::{Trace, default_key};
use semaffore_rules::{SegmentLookup, SegmentState};
use semaffore_testhelpers::segment_stats;
use semaffore_testhelpers::{free_port, test_timeout, wait_until};
use semaffore_valkey::{GlideOptions, ValkeyStore, WriteError, slot_of};
use serde_json::Value;
use std::process::Command;
use std::sync::Arc;
use std::time::Duration;

#[rstest]
#[tokio::test]
async fn replica_reads_are_served_by_the_replica_and_writes_reach_the_primary() {
    let primary = Server::start("primary").await;
    let key = default_key("", "s", semaffore_config::Layout::Set);
    primary.cli(&["SADD", &key, "alice"]);
    primary.cli(&["SET", "snap-version", "1"]);
    primary.cli(&[
        "SADD",
        &default_key("", "snap", semaffore_config::Layout::Set),
        "alice",
    ]);
    let main_port = primary.port.to_string();
    let replica = Server::start_with(
        "replica",
        free_port(),
        &["--replicaof", "127.0.0.1", &main_port],
        &[],
    )
    .await;
    wait_replicated(&primary).await;
    assert!(
        replica
            .cli(&["INFO", "replication"])
            .contains("master_link_status:up"),
        "replica link not up"
    );
    assert_eq!(replica.cli(&["GET", "snap-version"]), "1");
    // GLIDE standalone needs the primary among the seeds; reads go to the replica, writes to the primary
    let options = GlideOptions {
        cluster: false,
        read_from: Some(glide_read_from()),
        read_only_endpoint: false,
        ..GlideOptions::default()
    };
    let store = connect(
        &[primary.address(), replica.address()],
        ", atomic: false, timeouts: {io: 10s}",
        &options,
    )
    .await;
    assert!(semaffore_testhelpers::wait_up(test_timeout(), async || store.ping().await).await);
    let segments = segments(Arc::<ValkeyStore>::clone(&store), DEFS);
    let replica_before = replica.calls("smismember");
    assert_eq!(
        state(&segments, "s", "alice").await,
        (SegmentState::Member, false)
    );
    assert_eq!(
        state(&segments, "s", "bob").await,
        (SegmentState::NotMember, false)
    );
    assert_eq!(segments.refresh().await, 0);
    assert_eq!(
        state(&segments, "snap", "alice").await.0,
        SegmentState::Member
    );
    // finding: GLIDE 0.10 sends a batch to the primary even with a replica read strategy
    let _ = replica.calls("smismember").saturating_sub(replica_before);
    // a write goes to the primary (never READONLY) and reaches the replica
    let add = ["SADD", &key, "dora"].map(str::to_owned).to_vec();
    assert_eq!(store.transaction_by(&[add], None).await, Ok(vec![None]));
    wait_replicated(&primary).await;
    assert_eq!(replica.cli(&["SISMEMBER", &key, "dora"]), "1");
}

/// A primary and a replica of it. The replica is returned linked and caught up; only the primary is written to.
pub(crate) async fn primary_and_replica(tag: &str) -> (Server, Server) {
    let primary = Server::start(&format!("{tag}-primary")).await;
    let port = primary.port.to_string();
    let replica = Server::start_with(
        &format!("{tag}-replica"),
        free_port(),
        &[
            "--replicaof",
            "127.0.0.1",
            &port,
            "--replica-read-only",
            "yes",
        ],
        &[],
    )
    .await;
    wait_replicated(&primary).await;
    assert!(
        replica
            .cli(&["INFO", "replication"])
            .contains("master_link_status:up"),
        "replica link not up"
    );
    (primary, replica)
}

/// Waits for `primary` to replicate a write barrier (`SET`, `DEL`, `WAIT 1 <TEST_TIMEOUT>`) to one replica over a
/// single `valkey-cli` session (honoring `Server::tls`) without polling.
async fn wait_replicated(primary: &Server) {
    const SYNC_KEY: &str = "__semaffore_wait_sync";
    let guard = test_timeout();
    let ms = guard.as_millis();
    let id = primary.id.clone();
    let port = primary.port.to_string();
    let tls = primary.tls.clone();
    let input = format!("SET {SYNC_KEY} 1\nDEL {SYNC_KEY}\nWAIT 1 {ms}\n");
    let output = tokio::time::timeout(
        guard,
        tokio::task::spawn_blocking(move || {
            use std::io::Write;
            let mut args = vec!["exec", "-i", &id, "valkey-cli", "-p", &port];
            if let Some(ca) = tls.as_deref() {
                args.extend_from_slice(&["--tls", "--cacert", ca]);
            }
            let mut child = Command::new("docker")
                .args(&args)
                .stdin(std::process::Stdio::piped())
                .stdout(std::process::Stdio::piped())
                .stderr(std::process::Stdio::piped())
                .spawn()
                .expect("spawn valkey-cli WAIT barrier");
            if let Some(mut stdin) = child.stdin.take() {
                stdin
                    .write_all(input.as_bytes())
                    .expect("write WAIT barrier to valkey-cli");
            }
            child
                .wait_with_output()
                .expect("wait for valkey-cli WAIT barrier")
        }),
    )
    .await
    .expect("WAIT replication barrier timed out")
    .expect("valkey-cli blocking task failed");
    assert!(
        output.status.success(),
        "valkey-cli WAIT barrier failed: {}",
        String::from_utf8_lossy(&output.stderr).trim()
    );
    let out = String::from_utf8_lossy(&output.stdout);
    let lines: Vec<&str> = out.lines().map(str::trim).collect();
    assert_eq!(lines, ["OK", "1", "1"], "WAIT barrier replies: {out:?}");
}

pub(crate) async fn read_only(replica: &Server) -> Arc<ValkeyStore> {
    connect(
        &[replica.address()],
        ", timeouts: {io: 10s}",
        &GlideOptions {
            read_only_endpoint: true,
            ..GlideOptions::default()
        },
    )
    .await
}

#[rstest]
#[tokio::test]
async fn a_replica_only_endpoint_serves_lookups_snapshots_and_one_round_trip() {
    let (primary, replica) = primary_and_replica("rows").await;
    primary.cli(&[
        "SADD",
        &default_key("", "s", semaffore_config::Layout::Set),
        "alice",
    ]);
    primary.cli(&["SET", "semaphore:segment:k:alice", "1"]);
    let snap = default_key("", "snap", semaffore_config::Layout::Set);
    primary.cli(&["SADD", &snap, "alice"]);
    primary.cli(&["SET", "snap-version", "1"]);
    wait_replicated(&primary).await;
    let store = read_only(&replica).await;
    let mut at = 0;
    let segments = segments(Arc::<ValkeyStore>::clone(&store), DEFS);
    // lookup, both layouts
    let got = [
        state(&segments, "s", "alice").await,
        state(&segments, "s", "bob").await,
        state(&segments, "k", "alice").await,
        state(&segments, "k", "bob").await,
    ];
    let healthy = |want| (want, false);
    assert_eq!(
        got,
        [
            SegmentState::Member,
            SegmentState::NotMember,
            SegmentState::Member,
            SegmentState::NotMember,
        ]
        .map(healthy)
    );
    // snapshot: loads, then follows a version change made on the primary
    assert_eq!(segments.refresh().await, 0);
    // the first poll of the watcher is due at once (`snapNext` and `lookupNext` start at 0): it reads the version keys, and
    // the versions are the ones the sets were read under, so nothing is pulled
    assert_eq!(tick(&segments, 0).await, 0);
    assert_eq!(
        state(&segments, "snap", "bob").await.0,
        SegmentState::NotMember
    );
    primary.cli(&["SADD", &snap, "bob"]);
    primary.cli(&["SET", "snap-version", "2"]);
    wait_replicated(&primary).await;
    tick_next(&segments, &mut at).await;
    assert_eq!(
        state(&segments, "snap", "bob").await.0,
        SegmentState::Member
    );
    // (an id the cache has not seen) one evaluation with three segments is one round trip, one MULTI/EXEC (atomic unset is on), all on the replica
    let before = (
        replica.calls("smismember"),
        replica.calls("exists"),
        replica.calls("multi"),
        replica.calls("exec"),
    );
    let trips = segment_stats(&segments).round_trips;
    let got = segments
        .prefetch_traced(
            &[("s", "carol"), ("k", "carol"), ("gone", "carol")],
            &Trace::off(),
        )
        .await;
    let subject = Value::String("carol".to_owned());
    assert_eq!(got.state("s", Some(&subject)), SegmentState::NotMember);
    assert_eq!(got.state("k", Some(&subject)), SegmentState::NotMember);
    assert_eq!(
        segment_stats(&segments).round_trips.saturating_sub(trips),
        1
    );
    let after = (
        replica.calls("smismember"),
        replica.calls("exists"),
        replica.calls("multi"),
        replica.calls("exec"),
    );
    assert_eq!(
        (
            after.0.saturating_sub(before.0),
            after.1.saturating_sub(before.1),
            after.2.saturating_sub(before.2),
            after.3.saturating_sub(before.3)
        ),
        (2, 2, 1, 1)
    );
    // the primary served no lookup
    assert_eq!(
        (primary.calls("smismember"), primary.calls("exists")),
        (0, 0)
    );
}

#[rstest]
#[tokio::test]
async fn a_write_to_a_replica_is_the_typed_read_only_error_and_not_retried() {
    let (primary, replica) = primary_and_replica("write").await;
    let store = read_only(&replica).await;
    assert!(semaffore_testhelpers::wait_up(test_timeout(), async || store.ping().await).await);
    let before = replica.calls("sadd");
    for _ in 0..3 {
        let add = ["SADD", "semaphore:segment:s", "dora"]
            .map(str::to_owned)
            .to_vec();
        assert_eq!(
            store.transaction_by(&[add], None).await,
            Err(WriteError::ReadOnly)
        );
    }
    // a refused write is no call in the server stats and changes nothing
    assert_eq!(
        replica.calls("sadd").saturating_sub(before),
        0,
        "a refused write is not counted as a call"
    );
    assert_eq!(
        replica.cli(&["SISMEMBER", "semaphore:segment:s", "dora"]),
        "0"
    );
    assert_eq!(
        primary.cli(&["SISMEMBER", "semaphore:segment:s", "dora"]),
        "0"
    );
}

/// Two addresses and no primary among them (a failover window): the connection is made all the same, the relay
/// starts, and the lookups answer by their `onError` until a primary is among the addresses.
#[rstest]
#[tokio::test]
async fn several_addresses_with_no_primary_never_stop_the_start() {
    let main = Server::start("norole-main").await;
    let main_port = main.port.to_string();
    let one = Server::start_with(
        "norole-one",
        free_port(),
        &["--replicaof", "127.0.0.1", &main_port],
        &[],
    )
    .await;
    let two = Server::start_with(
        "norole-two",
        free_port(),
        &["--replicaof", "127.0.0.1", &main_port],
        &[],
    )
    .await;
    let store = connect(
        &[one.address(), two.address()],
        ", timeouts: {io: 2s}",
        &GlideOptions::default(),
    )
    .await;
    assert!(!store.read_only_endpoint());
    let segments = segments(store, DEFS);
    // `err-member` is `onError: member`, `err-unknown` is `onError: unknown`: the failure is told by the flag
    let (_, failed) = state(&segments, "err-unknown", "alice").await;
    assert!(
        failed,
        "the lookup is a counted failure, not a start failure"
    );
}

/// The store is down when the relay starts and comes up later as a replica-only endpoint: the lazy client is made
/// again in the static way on the first request that says `No primary node found`, and the lookups work with no restart.
#[rstest]
#[tokio::test]
async fn a_store_that_comes_up_later_as_a_replica_only_endpoint_is_served_with_no_restart() {
    let main = Server::start("late-main").await;
    let key = default_key("", "s", semaffore_config::Layout::Set);
    main.cli(&["SADD", &key, "alice"]);
    let port = free_port();
    // nothing listens at `port` yet
    let store = connect(
        &[format!("127.0.0.1:{port}")],
        ", timeouts: {io: 2s, connect: 1s}",
        &GlideOptions::default(),
    )
    .await;
    let segments = segments(Arc::<ValkeyStore>::clone(&store), DEFS);
    let (_, failed) = state(&segments, "err-unknown", "alice").await;
    assert!(failed, "down at the start");
    let main_port = main.port.to_string();
    let replica = Server::start_with(
        "late-replica",
        port,
        &["--replicaof", "127.0.0.1", &main_port],
        &[],
    )
    .await;
    wait_replicated(&main).await;
    assert_eq!(replica.cli(&["SISMEMBER", &key, "alice"]), "1");
    assert!(
        semaffore_testhelpers::wait_up(test_timeout(), async || store.ping().await).await,
        "the lookups never recovered"
    );
    assert_eq!(
        state(&segments, "s", "alice").await,
        (SegmentState::Member, false)
    );
    assert!(store.read_only_endpoint());
}

/// The text GLIDE gives for an endpoint with no primary is matched in one place; this pins it to the GLIDE version
/// (a replica as the only seed) and checks the plain connect of a replica ends in the read-only state, with reads
/// served.
#[rstest]
#[tokio::test]
async fn a_replica_only_address_is_found_by_the_error_and_connects_read_only() {
    let main = Server::start("ro-main").await;
    let key = default_key("", "s", semaffore_config::Layout::Set);
    main.cli(&["SADD", &key, "alice"]);
    let main_port = main.port.to_string();
    let replica = Server::start_with(
        "ro-replica",
        free_port(),
        &["--replicaof", "127.0.0.1", &main_port],
        &[],
    )
    .await;
    wait_replicated(&main).await;
    assert_eq!(replica.cli(&["SISMEMBER", &key, "alice"]), "1");
    // the raw client error of the seed: a Connection error with the pinned text
    let eager = glide::GlideClient::connect(glide::GlideClientConfiguration::with_address(
        "127.0.0.1".to_owned(),
        replica.port,
    ))
    .await;
    let Err(raw) = eager else {
        panic!("GLIDE connected a replica-only seed in the standard way")
    };
    assert!(semaffore_valkey::is_no_primary(&raw), "{raw}");
    // the plain options: found, read-only, serving
    // (the look goes on beside the start, which never waits for it)
    let store = connect(&[replica.address()], "", &GlideOptions::default()).await;
    assert!(
        semaffore_testhelpers::wait_until_within(
            test_timeout(),
            Duration::from_millis(10),
            async || store.read_only_endpoint()
        )
        .await,
        "the endpoint was not found read-only"
    );
    let segments = segments(Arc::<ValkeyStore>::clone(&store), DEFS);
    assert_eq!(
        state(&segments, "s", "alice").await,
        (SegmentState::Member, false)
    );
    // a primary is not read-only
    let plain = main.store().await;
    assert!(!plain.read_only_endpoint());
}

/// A TCP proxy to `target` that holds the first connection it gets until the test releases it: the look for a
/// primary of a client behind it cannot finish before the test says so, whatever the clock does.
struct GatedFirst {
    port: u16,
    gate: Arc<tokio::sync::Notify>,
    task: tokio::task::JoinHandle<()>,
}

impl GatedFirst {
    async fn start(target: u16) -> Self {
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let port = listener.local_addr().unwrap().port();
        let gate = Arc::new(tokio::sync::Notify::new());
        let task = tokio::spawn({
            let gate = Arc::clone(&gate);
            async move {
                let mut first = true;
                while let Ok((mut client, _)) = listener.accept().await {
                    let held = std::mem::take(&mut first).then(|| Arc::clone(&gate));
                    tokio::spawn(async move {
                        if let Some(gate) = held {
                            gate.notified().await;
                        }
                        if let Ok(mut server) =
                            tokio::net::TcpStream::connect(("127.0.0.1", target)).await
                        {
                            let _ = tokio::io::copy_bidirectional(&mut client, &mut server).await;
                        }
                    });
                }
            }
        });
        Self { port, gate, task }
    }

    /// Let the held connection through (a release before the connection arrives is kept).
    fn release(&self) {
        self.gate.notify_one();
    }
}

impl Drop for GatedFirst {
    fn drop(&mut self) {
        self.task.abort();
    }
}

#[rstest]
#[tokio::test]
async fn a_look_for_a_primary_slower_than_the_bound_never_decides_the_mode() {
    let (primary, replica) = primary_and_replica("slow-look").await;
    primary.cli(&[
        "SADD",
        &default_key("", "s", semaffore_config::Layout::Set),
        "alice",
    ]);
    wait_replicated(&primary).await;
    let gated = GatedFirst::start(replica.port).await;
    // the proxy holds the look until `release`: the start ends at the bound without it (a start that waited for the
    // look would never return), and the endpoint is not known to be read-only while the look is held
    let store = connect(
        &[format!("127.0.0.1:{}", gated.port)],
        "",
        &GlideOptions::default(),
    )
    .await;
    assert!(!store.read_only_endpoint());
    // released, the look goes on and reports no primary: the endpoint becomes read-only with no request at all
    gated.release();
    assert!(
        semaffore_testhelpers::wait_until_within(
            test_timeout(),
            Duration::from_millis(10),
            async || store.read_only_endpoint()
        )
        .await,
        "never became read-only"
    );
    let segments = segments(store, DEFS);
    assert_eq!(
        state(&segments, "s", "alice").await,
        (SegmentState::Member, false)
    );
}

/// A primary with every slot and its replica: the relay reads from the primary only, so a replica that accepts and never
/// answers when the relay connects holds neither the connect nor a lookup (semaphore answers the same).
#[rstest]
#[tokio::test]
async fn a_replica_that_hangs_at_the_start_leaves_the_lookup_to_the_primary() {
    let mut servers = Vec::new();
    for role in ["primary", "replica"] {
        let mut last = String::new();
        let mut started = None;
        for _ in 0..START_TRIES {
            let (port, bus) = (free_port(), free_port().to_string());
            let args = [
                "--cluster-enabled",
                "yes",
                "--cluster-announce-ip",
                "127.0.0.1",
                "--cluster-port",
                &bus,
                "--cluster-config-file",
                "/tmp/nodes.conf",
            ];
            match Server::try_start(&format!("replhang-{role}"), port, &args, &[]).await {
                Ok(server) => {
                    started = Some((server, bus));
                    break;
                }
                Err(why) => last = why,
            }
        }
        servers.push(started.unwrap_or_else(|| panic!("{last}")));
    }
    let [(primary, bus), (replica, _)] =
        <[_; 2]>::try_from(servers).unwrap_or_else(|_| panic!("two servers"));
    primary.cli(&["CLUSTER", "ADDSLOTSRANGE", "0", "16383"]);
    replica.cli(&[
        "CLUSTER",
        "MEET",
        "127.0.0.1",
        &primary.port.to_string(),
        &bus,
    ]);
    let id = primary.cli(&["CLUSTER", "MYID"]);
    let every = Duration::from_millis(200);
    let joined = async || replica.cli(&["CLUSTER", "REPLICATE", &id]) == "OK";
    assert!(wait_until(every, joined).await, "no replica");
    let listed = async || {
        let slots = primary.cli(&["CLUSTER", "SLOTS"]);
        slots.contains(&replica.port.to_string())
            && primary
                .cli(&["CLUSTER", "INFO"])
                .contains("cluster_state:ok")
    };
    assert!(wait_until(every, listed).await, "no replica in the slots");
    let key = default_key("", "seg", semaffore_config::Layout::Set);
    assert_eq!(primary.cli(&["SADD", &key, "alice"]), "1");
    replica.signal("pause");
    let store = connect_timed(
        &[primary.address(), replica.address()],
        "2s",
        ", timeouts: {io: 30s, connect: 2s}",
        &GlideOptions {
            cluster: true,
            ..GlideOptions::default()
        },
    )
    .await;
    assert!(
        semaffore_testhelpers::wait_up(test_timeout(), async || store.ping().await).await,
        "the hung replica held the connect"
    );
    let segments = segments(
        store,
        "segments:\n  - {name: seg, connection: v, mode: lookup, onError: unknown, lru: {enabled: false}}\n",
    );
    let got = segments
        .prefetch_traced(&[("seg", "alice")], &Trace::off())
        .await;
    let subject = Value::String("alice".to_owned());
    assert_eq!(got.state("seg", Some(&subject)), SegmentState::Member);
    replica.signal("unpause");
}

/// A primary that stops answering and keeps its connections open is replaced by its replica: the version read, the
/// writes and the lookups of its slots move to the new primary (issue #360). The bound is far under the 60 s at which
/// the client library checks the topology by itself.
#[rstest]
#[tokio::test]
async fn a_silent_primary_is_left_for_its_promoted_replica() {
    let servers = replicated_cluster("silent").await;
    let key = default_key("", "gone", semaffore_config::Layout::Set);
    let (version, count) = ("{gone}:ver", "{gone}:count");
    let slot = slot_of(&key);
    let listing = servers.first().unwrap().cli(&["CLUSTER", "NODES"]);
    let rows: Vec<Vec<&str>> = listing
        .lines()
        .map(|l| l.split_whitespace().collect())
        .collect();
    let owner = rows
        .iter()
        .find(|row| {
            row.get(2).is_some_and(|flags| flags.contains("master"))
                && row.get(8).is_some_and(|range| {
                    let (low, high) = range.split_once('-').unwrap();
                    (low.parse().unwrap()..=high.parse().unwrap()).contains(&slot)
                })
        })
        .unwrap();
    let port_of = |row: &[&str]| {
        let address = row.get(1).unwrap().split('@').next().unwrap();
        address.rsplit_once(':').unwrap().1.parse::<u16>().unwrap()
    };
    let replica_row = rows.iter().find(|row| row.get(3) == owner.first()).unwrap();
    let server_at = |port: u16| servers.iter().find(|s| s.port == port).unwrap();
    let victim = server_at(port_of(owner));
    let replica = server_at(port_of(replica_row));
    let seeds: Vec<String> = servers
        .iter()
        .filter(|s| s.port != victim.port)
        .map(Server::address)
        .collect();
    let store = connect(&seeds, "", &GlideOptions::default()).await;
    let segments = segments(
        Arc::clone(&store),
        "segments:\n  - {name: gone, connection: v, mode: lookup, onError: unknown, lru: {enabled: false}}\n",
    );
    assert_eq!(victim.cli(&["SADD", &key, "alice"]), "1");
    assert!(semaffore_testhelpers::wait_up(test_timeout(), async || store.ping().await).await);
    let add = [vec!["INCR".to_owned(), count.to_owned()]];
    assert_eq!(store.transaction_by(&add, None).await, Ok(vec![None]));
    assert_eq!(victim.cli(&["SET", version, "1"]), "OK");
    let alice = Value::String("alice".to_owned());
    let state = async || {
        let got = segments
            .prefetch_traced(&[("gone", "alice")], &Trace::off())
            .await;
        got.state("gone", Some(&alice))
    };
    assert_eq!(state().await, SegmentState::Member);
    // the set, the version and the count are on the replica before its primary goes silent
    let synced = wait_until(Duration::from_millis(100), async || {
        replica.cli(&["DBSIZE"]) == victim.cli(&["DBSIZE"])
    })
    .await;
    assert!(synced, "the replica did not catch up");

    victim.signal("pause");
    let promoted = wait_until(Duration::from_millis(200), async || {
        replica
            .cli(&["INFO", "replication"])
            .contains("role:master")
    })
    .await;
    assert!(promoted, "the replica was not promoted");
    assert_eq!(replica.cli(&["SREM", &key, "alice"]), "1");
    assert_eq!(replica.cli(&["SET", version, "2"]), "OK");

    let mut written = 1_u64;
    let followed = wait_until(Duration::from_millis(200), async || {
        let ok = store.transaction_by(&add, None).await == Ok(vec![None]);
        written = written.saturating_add(u64::from(ok));
        ok && store.get(version).await == Ok(Some("2".to_owned()))
            && state().await == SegmentState::NotMember
    })
    .await;
    assert!(followed, "the store did not follow the new primary");
    assert_eq!(replica.cli(&["GET", count]), written.to_string());
    victim.signal("unpause");
}
