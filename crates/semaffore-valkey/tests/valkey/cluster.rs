//! A store on a real cluster: slot groups, moved slots, and nodes that hang or go away.

use crate::{
    FAR, NOW, Proxy, ROTATED, Server, Wire, answers, cluster, connect, connect_bounded,
    connect_timed, docker, export_once, far_call, glide_read_from, password, record,
    replicated_cluster, seg, segments, segments_bounded, state, tick_next, usage_sink,
};
use rstest::rstest;
use semaffore_core::{
    Check, Members, ProbePlan, ProbeSegment, Segments, Store, Trace, default_key,
};
use semaffore_rules::SegmentStatus;
use semaffore_rules::{SegmentLookup, SegmentState};
use semaffore_testhelpers::capture_logs;
use semaffore_testhelpers::segment_stats;
use semaffore_testhelpers::{free_port, test_timeout, wait_until};
use semaffore_valkey::Retention;
use semaffore_valkey::{GlideOptions, ValkeyStore, slot_of};
use serde_json::Value;
use std::collections::HashSet;
use std::fmt::Write;
use std::sync::Arc;
use std::time::Duration;

const WORD_FIELD: &str = "password";

#[rstest]
#[case::atomic("")]
#[case::not_atomic(", atomic: false")]
#[tokio::test]
async fn cluster_keys_in_different_slots_are_answered_in_one_call(#[case] atomic: &str) {
    let (servers, nodes) = cluster("slots").await;
    let first = servers.first().unwrap();
    // the default set keys `semaphore:segment:{name}` carry the name as hash tag: different names, different slots
    let names = ["alpha", "bravo", "charlie", "delta"];
    let slots: std::collections::BTreeSet<u16> = names
        .iter()
        .map(|n| slot_of(&default_key("", n, semaffore_config::Layout::Set)))
        .collect();
    assert!(slots.len() >= 3, "the names must fall in different slots");
    let mut defs = String::from("segments:\n");
    for name in names {
        let key = default_key("", name, semaffore_config::Layout::Set);
        assert_eq!(first.cli(&["-c", "SADD", &key, "alice"]), "1");
        writeln!(defs, "  - {{name: {name}, connection: v, mode: lookup}}").unwrap();
    }
    let store = connect(
        &nodes,
        atomic,
        &GlideOptions {
            cluster: true,
            read_from: None,
            read_only_endpoint: false,
            ..GlideOptions::default()
        },
    )
    .await;
    // the start check holds keys of several slots: one transaction for each slot, as the lookups send them
    let plain: Vec<ProbeSegment> = names.iter().map(|n| seg(n, n, false, None)).collect();
    store.declare(&ProbePlan::of(&plain));
    assert_eq!(store.probe().await, Check::Passed, "{atomic}");
    let segments = segments(Arc::clone(&store), &defs);
    let got = segments
        .prefetch_traced(&names.map(|n| (n, "alice")), &Trace::off())
        .await;
    let subject = Value::String("alice".to_owned());
    for name in names {
        assert_eq!(
            got.state(name, Some(&subject)),
            SegmentState::Member,
            "{name} {atomic}"
        );
        assert!(
            got.answer(name, Some(&subject)).status != SegmentStatus::StoreError,
            "{name} {atomic}"
        );
    }
    assert_eq!(segment_stats(&segments).round_trips, 1);
}

const SLOT_NAMES: [&str; 4] = ["alpha", "bravo", "charlie", "delta"];

/// A lookup set of the keys layout and one set for each of [`SLOT_NAMES`], those of `unknown` with that
/// `missingKey`.
#[cfg(test)]
fn slot_definitions(unknown: &[&str]) -> String {
    let mut defs =
        String::from("segments:\n  - {name: keys, connection: v, mode: lookup, layout: keys}\n");
    for name in SLOT_NAMES {
        let missing = if unknown.contains(&name) {
            ", missingKey: unknown"
        } else {
            ""
        };
        writeln!(
            defs,
            "  - {{name: {name}, connection: v, mode: lookup, onError: unknown{missing}}}"
        )
        .unwrap();
    }
    defs
}

/// A failed hash slot group of a cluster call fails its own lookups only (semaphore `fillAll` on the indexes of the
/// group in `transaction`): the user may not run `EXISTS`, so the transaction of a `missingKey: unknown` set is
/// aborted as a whole, while the groups of the other slots are answered. All groups failing fails every lookup; no
/// command at all is no group and no call.
#[rstest]
#[case::one_group_fails(&["alpha"], &SLOT_NAMES, true)]
#[case::all_groups_fail(&SLOT_NAMES, &SLOT_NAMES, true)]
#[case::no_group(&[], &["keys"], false)]
#[tokio::test]
async fn a_failed_slot_group_leaves_only_its_own_lookups_unknown(
    #[case] unknown: &[&str],
    // the segments asked for
    #[case] asked: &[&str],
    #[case] calls: bool,
) {
    let (servers, nodes) = cluster("group").await;
    let names = SLOT_NAMES;
    let slots: std::collections::BTreeSet<u16> = names
        .iter()
        .map(|n| slot_of(&default_key("", n, semaffore_config::Layout::Set)))
        .collect();
    assert_eq!(slots.len(), names.len(), "one slot for each name");
    let first = servers.first().unwrap();
    for name in names {
        let key = default_key("", name, semaffore_config::Layout::Set);
        assert_eq!(first.cli(&["-c", "SADD", &key, "alice"]), "1");
    }
    for server in &servers {
        server.cli(&["ACL", "SETUSER", "default", "-exists"]);
    }
    let wanted: Vec<(&str, &str)> = asked
        .iter()
        // an empty id is answered without a command
        .map(|segment| (*segment, if *segment == "keys" { "" } else { "alice" }))
        .collect();
    let store = connect(
        &nodes,
        ", atomic: true",
        &GlideOptions {
            cluster: true,
            read_from: None,
            read_only_endpoint: false,
            ..GlideOptions::default()
        },
    )
    .await;
    let segments = segments(store, &slot_definitions(unknown));
    let got = segments.prefetch_traced(&wanted, &Trace::off()).await;
    for (segment, id) in &wanted {
        let subject = Value::String((*id).to_owned());
        let want = if unknown.contains(segment) {
            (SegmentState::Unknown, true)
        } else if *segment == "keys" {
            // an empty id is answered without a command
            (SegmentState::NotMember, false)
        } else {
            (SegmentState::Member, false)
        };
        assert_eq!(
            (
                got.state(segment, Some(&subject)),
                got.answer(segment, Some(&subject)).status == SegmentStatus::StoreError
            ),
            want,
            "{segment}"
        );
    }
    assert_eq!(got.tally().failed, calls, "the tally");
    assert_eq!(
        segment_stats(&segments).round_trips,
        u64::from(calls),
        "the round trips are not the failed calls"
    );
}

/// The first and last slot of the node at `port`, as the `CLUSTER NODES` line of the cluster says.
fn slots_served(server: &Server, port: u16) -> (u16, u16) {
    let nodes_line = server.cli(&["CLUSTER", "NODES"]);
    nodes_line
        .lines()
        .find(|l| l.contains(&format!(":{port}@")))
        .and_then(|l| l.split_whitespace().last())
        .and_then(|r| r.split_once('-'))
        .and_then(|(a, b)| Some((a.parse::<u16>().ok()?, b.parse::<u16>().ok()?)))
        .unwrap()
}

/// A node of a cluster that is down fails only the lookups of its own hash slots; the other nodes' lookups are
/// answered (semaphore `fillAll` on the indexes of the group). The slots of the node are read from the cluster.
#[rstest]
#[tokio::test]
async fn a_node_that_is_down_fails_only_its_own_lookups() {
    let (servers, nodes) = cluster("down").await;
    // the slots of the node that goes down
    let (low, high) = slots_served(servers.first().unwrap(), servers.get(1).unwrap().port);
    let owner = |name: &str| {
        let slot = slot_of(&default_key("", name, semaffore_config::Layout::Set));
        usize::from(!(low..=high).contains(&slot))
    };
    let on_victim: Vec<String> = (0..)
        .map(|n| format!("n{n}"))
        .filter(|n| owner(n) == 0)
        .take(2)
        .collect();
    let elsewhere: Vec<String> = (0..)
        .map(|n| format!("n{n}"))
        .filter(|n| owner(n) != 0)
        .take(4)
        .collect();
    let first = servers.first().unwrap();
    for name in on_victim.iter().chain(&elsewhere) {
        let key = default_key("", name, semaffore_config::Layout::Set);
        assert_eq!(first.cli(&["-c", "SADD", &key, "alice"]), "1", "{name}");
    }
    let mut defs = String::from("segments:\n");
    for name in on_victim.iter().chain(&elsewhere) {
        writeln!(
            defs,
            "  - {{name: {name}, connection: v, mode: lookup, onError: unknown}}"
        )
        .unwrap();
    }
    let wanted: Vec<(&str, &str)> = on_victim
        .iter()
        .chain(&elsewhere)
        .map(|n| (n.as_str(), "alice"))
        .collect();
    let mut stores = Vec::new();
    for atomic in [", atomic: true", ", atomic: false"] {
        let store = connect(
            &nodes,
            atomic,
            &GlideOptions {
                cluster: true,
                read_from: None,
                read_only_endpoint: false,
                ..GlideOptions::default()
            },
        )
        .await;
        stores.push((atomic, segments(store, &defs)));
    }
    servers.get(1).unwrap().signal("stop");
    for (atomic, segments) in &stores {
        let got = segments.prefetch_traced(&wanted, &Trace::off()).await;
        for (segment, id) in &wanted {
            let subject = Value::String((*id).to_owned());
            let want = if on_victim.iter().any(|n| n == segment) {
                (SegmentState::Unknown, true)
            } else {
                (SegmentState::Member, false)
            };
            assert_eq!(
                (
                    got.state(segment, Some(&subject)),
                    got.answer(segment, Some(&subject)).status == SegmentStatus::StoreError
                ),
                want,
                "{atomic}: {segment}"
            );
        }
        assert!(got.tally().failed, "{atomic}: the tally");
    }
}

/// A slot that moved to another primary after the slots were read: the first lookup is answered through the redirect,
/// and so are the ones after it, with and without a transaction.
#[rstest]
#[tokio::test]
async fn a_slot_that_moved_is_answered_by_its_new_primary() {
    let (servers, nodes) = cluster("moved").await;
    let (from, to) = (servers.first().unwrap(), servers.get(1).unwrap());
    let (low, high) = slots_served(from, from.port);
    let names: Vec<String> = (0..)
        .map(|n| format!("n{n}"))
        .filter(|n| {
            let slot = slot_of(&default_key("", n, semaffore_config::Layout::Set));
            (low..=high).contains(&slot)
        })
        .take(2)
        .collect();
    let mut defs = String::from("segments:\n");
    for (name, missing) in names.iter().zip(["", ", missingKey: unknown"]) {
        let key = default_key("", name, semaffore_config::Layout::Set);
        assert_eq!(from.cli(&["-c", "SADD", &key, "alice"]), "1", "{name}");
        writeln!(
            defs,
            "  - {{name: {name}, connection: v, mode: lookup, onError: unknown, lru: {{enabled: false}}{missing}}}"
        )
        .unwrap();
    }
    let wanted: Vec<(&str, &str)> = names.iter().map(|n| (n.as_str(), "alice")).collect();
    let mut stores = Vec::new();
    for atomic in [", atomic: true", ", atomic: false"] {
        let options = GlideOptions {
            cluster: true,
            ..GlideOptions::default()
        };
        let store = connect(&nodes, atomic, &options).await;
        assert!(
            semaffore_testhelpers::wait_up(test_timeout(), async || store.ping().await).await,
            "{atomic}"
        );
        stores.push((atomic, segments(store, &defs)));
    }
    let id_of = |server: &Server| server.cli(&["CLUSTER", "MYID"]);
    for name in &names {
        let key = default_key("", name, semaffore_config::Layout::Set);
        let slot = slot_of(&key).to_string();
        to.cli(&["CLUSTER", "SETSLOT", &slot, "IMPORTING", &id_of(from)]);
        from.cli(&["CLUSTER", "SETSLOT", &slot, "MIGRATING", &id_of(to)]);
        let port = to.port.to_string();
        from.cli(&["MIGRATE", "127.0.0.1", &port, &key, "0", "5000"]);
        for server in &servers {
            server.cli(&["CLUSTER", "SETSLOT", &slot, "NODE", &id_of(to)]);
        }
        assert_eq!(to.cli(&["SISMEMBER", &key, "alice"]), "1", "{name}: moved");
    }
    for (atomic, segments) in &stores {
        for round in 0..2 {
            let got = segments.prefetch_traced(&wanted, &Trace::off()).await;
            for (segment, id) in &wanted {
                let subject = Value::String((*id).to_owned());
                assert_eq!(
                    got.state(segment, Some(&subject)),
                    SegmentState::Member,
                    "{atomic}: round {round}: {segment}"
                );
            }
        }
    }
}

/// While a call waits for the hung node, the healthy nodes answer. The store and the segments give a lookup [`FAR`], so a
/// lookup of a healthy node that the hung one held would end only then, as unknown. Two rounds, the second with two calls
/// that wait: each asks for another id, for calls of one id share one command.
async fn healthy_stay_answered(
    atomic: &str,
    (store, segments): (&ValkeyStore, Arc<Segments>),
    hung: &str,
    only_healthy: &[(&str, &str)],
) {
    let mut held = tokio::task::JoinSet::new();
    for (round, id) in ["alice", "bob"].into_iter().enumerate() {
        let sent = store.lookup_sends();
        let (waiting, name) = (Arc::clone(&segments), hung.to_owned());
        held.spawn(async move { state(&waiting, &name, id).await });
        let asked = wait_until(Duration::from_millis(5), async || {
            store.lookup_sends() > sent
        })
        .await;
        assert!(asked, "{atomic}: round {round}: the hung node is not asked");
        let after = segments.prefetch_traced(only_healthy, &Trace::off()).await;
        for (segment, id) in only_healthy {
            let subject = Value::String((*id).to_owned());
            assert_eq!(
                after.state(segment, Some(&subject)),
                SegmentState::Member,
                "{atomic}: round {round}: {segment}"
            );
        }
        assert!(
            held.try_join_next().is_none(),
            "{atomic}: round {round}: the hung node answered"
        );
    }
}

/// A node of a cluster that hangs (accepts the connection and never answers) fails only the lookups of its own hash
/// slots; the lookups of the healthy nodes are answered at once (semaphore `askExists`, one answer for each node
/// group). Neither a call that holds only keys of the healthy nodes nor one made after the node was asked is held by the hung
/// node.
#[rstest]
#[tokio::test]
async fn a_hung_node_leaves_the_lookups_of_healthy_nodes_answered() {
    let (servers, nodes) = cluster("hung").await;
    let (low, high) = slots_served(servers.first().unwrap(), servers.get(1).unwrap().port);
    let on_victim = |name: &str| {
        let slot = slot_of(&default_key("", name, semaffore_config::Layout::Set));
        (low..=high).contains(&slot)
    };
    let hung: Vec<String> = (0..)
        .map(|n| format!("n{n}"))
        .filter(|n| on_victim(n))
        .take(2)
        .collect();
    let healthy: Vec<String> = (0..)
        .map(|n| format!("n{n}"))
        .filter(|n| !on_victim(n))
        .take(4)
        .collect();
    let first = servers.first().unwrap();
    let mut defs = String::from("segments:\n");
    // every second segment is checked: in the atomic store its lookups run in `MULTI`/`EXEC`, on the hung node too
    for (place, name) in hung.iter().chain(&healthy).enumerate() {
        let key = default_key("", name, semaffore_config::Layout::Set);
        assert_eq!(first.cli(&["-c", "SADD", &key, "alice"]), "1", "{name}");
        let missing = ["", ", missingKey: unknown"][place % 2];
        writeln!(
            defs,
            "  - {{name: {name}, connection: v, mode: lookup, onError: unknown, lru: {{enabled: false}}{missing}}}"
        )
        .unwrap();
    }
    let all: Vec<(&str, &str)> = hung
        .iter()
        .chain(&healthy)
        .map(|n| (n.as_str(), "alice"))
        .collect();
    let only_healthy: Vec<(&str, &str)> = healthy.iter().map(|n| (n.as_str(), "alice")).collect();
    let mut stores = Vec::new();
    // the client library waits longer than the lookup, so the silent node lasts the whole lookupTimeout
    for (atomic, lookup, io) in [
        (", atomic: true", "2s", "30s"),
        (", atomic: false", "2s", "30s"),
        (", atomic: true", FAR, FAR),
        (", atomic: false", FAR, FAR),
    ] {
        let store = connect_timed(
            &nodes,
            lookup,
            &format!("{atomic}, timeouts: {{io: {io}}}"),
            &GlideOptions {
                cluster: true,
                ..GlideOptions::default()
            },
        )
        .await;
        // the bound of the segments is the second one of a lookup: as far as that of the store where that one is far
        let call = if lookup == FAR {
            far_call()
        } else {
            semaffore_core::CallBound::default()
        };
        let segments = Arc::new(segments_bounded(Arc::clone(&store), &defs, call));
        // the connection is made before the pause: GLIDE connects every node of a cluster before the first request, so a
        // node that hangs while the client connects is served by the node clients (see the cold row below)
        assert!(
            semaffore_testhelpers::wait_up(test_timeout(), async || store.ping().await).await,
            "{atomic}: the cluster did not connect"
        );
        stores.push((atomic, store, segments));
    }
    let far = stores.split_off(2);
    servers.get(1).unwrap().signal("pause");
    for (atomic, _, segments) in &stores {
        let got = segments.prefetch_traced(&only_healthy, &Trace::off()).await;
        for (segment, id) in &only_healthy {
            let subject = Value::String((*id).to_owned());
            assert_eq!(
                got.state(segment, Some(&subject)),
                SegmentState::Member,
                "{atomic}: healthy only: {segment}"
            );
        }
        let got = segments.prefetch_traced(&all, &Trace::off()).await;
        for (segment, id) in &all {
            let subject = Value::String((*id).to_owned());
            let want = if hung.iter().any(|n| n == segment) {
                (SegmentState::Unknown, true)
            } else {
                (SegmentState::Member, false)
            };
            assert_eq!(
                (
                    got.state(segment, Some(&subject)),
                    got.answer(segment, Some(&subject)).status == SegmentStatus::StoreError
                ),
                want,
                "{atomic}: mixed: {segment}"
            );
        }
    }
    for (atomic, store, segments) in &far {
        let hung = hung.first().unwrap();
        healthy_stay_answered(atomic, (store, Arc::clone(segments)), hung, &only_healthy).await;
    }
    servers.get(1).unwrap().signal("unpause");
}

/// A node that hangs already when the connection is first made holds neither the connect beyond the connect timeout nor
/// the lookups of the healthy nodes (semaphore's library connects each node when it is first used). A lookup has [`FAR`], so that one of a healthy node
/// ends before it only when the hung node does not hold it: a short bound would fail it on a slow machine instead.
#[rstest]
#[tokio::test]
async fn a_node_hung_at_the_first_connect_holds_only_itself() {
    let (servers, nodes) = cluster("cold").await;
    let (low, high) = slots_served(servers.first().unwrap(), servers.get(1).unwrap().port);
    let on_victim = |name: &str| {
        let slot = slot_of(&default_key("", name, semaffore_config::Layout::Set));
        (low..=high).contains(&slot)
    };
    let hung = (0..1000)
        .map(|n| format!("n{n}"))
        .find(|n| on_victim(n))
        .unwrap();
    let healthy: Vec<String> = (0..)
        .map(|n| format!("n{n}"))
        .filter(|n| !on_victim(n))
        .take(4)
        .collect();
    let only_healthy: Vec<(&str, &str)> = healthy.iter().map(|n| (n.as_str(), "alice")).collect();
    let first = servers.first().unwrap();
    let mut defs = String::from("segments:\n");
    for name in std::iter::once(&hung).chain(&healthy) {
        let key = default_key("", name, semaffore_config::Layout::Set);
        assert_eq!(first.cli(&["-c", "SADD", &key, "alice"]), "1", "{name}");
        writeln!(
            defs,
            "  - {{name: {name}, connection: v, mode: lookup, onError: unknown, lru: {{enabled: false}}}}"
        )
        .unwrap();
    }
    servers.get(1).unwrap().signal("pause");
    // the hung node is a seed too, but not the first
    let store = connect_timed(
        &nodes,
        FAR,
        &format!(", timeouts: {{io: {FAR}, connect: 1s}}"),
        &GlideOptions {
            cluster: true,
            ..GlideOptions::default()
        },
    )
    .await;
    assert!(
        semaffore_testhelpers::wait_up(test_timeout(), async || store.ping().await).await,
        "the hung node held the connect"
    );
    let segments = Arc::new(segments_bounded(Arc::clone(&store), &defs, far_call()));
    healthy_stay_answered("cold", (&store, segments), &hung, &only_healthy).await;
    // the lookup of the hung node ends at its bound as one that was not answered, not as "not a member"
    let short = semaffore_core::CallBound::new(
        Some(Duration::from_millis(500)),
        Arc::new(semaffore_core::TimerWaiter),
    );
    let bounded = Arc::new(segments_bounded(Arc::clone(&store), &defs, short));
    assert_eq!(
        state(&bounded, &hung, "alice").await,
        (SegmentState::Unknown, true)
    );
    // one batch of hung and healthy keys: the hung node fails its own key only. No bound ends its node group: the
    // end of the node does, once the batch is sent, so no healthy node is given a short time to answer
    // (new segments: those above would join the hung key to a lookup still waiting, and leave it out of the batch)
    let mixed = Arc::new(segments_bounded(Arc::clone(&store), &defs, far_call()));
    let mut wanted = only_healthy.clone();
    wanted.push((hung.as_str(), "alice"));
    let sent = store.lookup_sends();
    let trace = Trace::off();
    let (got, ()) = tokio::join!(mixed.prefetch_traced(&wanted, &trace), async {
        let asked = wait_until(Duration::from_millis(5), async || {
            store.lookup_sends() > sent
        })
        .await;
        servers.get(1).unwrap().signal("kill");
        assert!(asked, "the batch is not sent");
    });
    let subject = Value::String("alice".to_owned());
    let states: Vec<SegmentState> = wanted
        .iter()
        .map(|(segment, _)| got.state(segment, Some(&subject)))
        .collect();
    let mut want = vec![SegmentState::Member; only_healthy.len()];
    want.push(SegmentState::Unknown);
    assert_eq!(states, want);
}

/// A cluster of three primaries with a replica each, every node behind a proxy that the clients are told to use.
async fn proxied_cluster(tag: &str, wire: &Arc<Wire>) -> Vec<(Server, Proxy)> {
    let mut nodes = Vec::new();
    for i in 0..6 {
        let (port, bus) = (free_port(), free_port().to_string());
        let proxy = Proxy::start(port, Arc::clone(wire)).await;
        let seen = proxy.port.to_string();
        let server = Server::start_with(
            &format!("{tag}{i}"),
            port,
            &[
                "--cluster-enabled",
                "yes",
                "--cluster-announce-ip",
                "127.0.0.1",
                "--cluster-announce-port",
                &seen,
                "--cluster-announce-bus-port",
                &bus,
                "--cluster-port",
                &bus,
                "--cluster-config-file",
                "/tmp/nodes.conf",
                "--cluster-node-timeout",
                "3000",
            ],
            &[],
        )
        .await;
        nodes.push((server, proxy));
    }
    let addresses: Vec<String> = nodes.iter().map(|(server, _)| server.address()).collect();
    let mut create = vec!["--cluster", "create"];
    create.extend(addresses.iter().map(String::as_str));
    create.extend(["--cluster-replicas", "1", "--cluster-yes"]);
    // the proxies run on this runtime, and the nodes talk to each other through them
    let first = nodes.first().unwrap().0.id.clone();
    let port = nodes.first().unwrap().0.port.to_string();
    let args: Vec<String> = create.iter().map(|a| (*a).to_owned()).collect();
    let out = tokio::task::spawn_blocking(move || {
        let mut all = vec!["exec", &first, "valkey-cli", "-p", &port];
        all.extend(args.iter().map(String::as_str));
        docker(&all)
    })
    .await
    .unwrap();
    assert!(out.contains("All 16384 slots covered"), "{out}");
    let ok = wait_until(Duration::from_millis(200), async || {
        nodes.iter().all(|(server, _)| {
            let info = server.cli(&["CLUSTER", "INFO"]);
            let role = server.cli(&["INFO", "replication"]);
            info.contains("cluster_state:ok")
                && info.contains("cluster_known_nodes:6")
                && (role.contains("role:master") || role.contains("master_link_status:up"))
        })
    })
    .await;
    assert!(ok, "cluster not ok");
    nodes
}

/// The container and the port of one node, for `valkey-cli`.
struct Node {
    container: String,
    port: String,
}

fn cli_of(node: &Node, args: &[&str]) -> String {
    let mut all = vec!["exec", &node.container, "valkey-cli", "-p", &node.port];
    all.extend_from_slice(args);
    docker(&all)
}

/// The rows of `CLUSTER NODES` as `node` says them, split into their fields.
fn listing(node: &Node) -> Vec<Vec<String>> {
    cli_of(node, &["CLUSTER", "NODES"])
        .lines()
        .map(|line| line.split_whitespace().map(str::to_owned).collect())
        .collect()
}

fn is_primary(row: &[String]) -> bool {
    row.get(2).is_some_and(|flags| flags.contains("master"))
}

/// The id of the primary that `CLUSTER NODES` text gives `slot` to.
fn owner_of(nodes: &str, slot: u16) -> Option<String> {
    nodes.lines().find_map(|line| {
        let mut fields = line.split_whitespace();
        let id = fields.next()?;
        let flags = fields.nth(1)?;
        let owns = flags.contains("master")
            && fields.skip(5).any(|range| {
                let (low, high) = range.split_once('-').unwrap_or((range, range));
                matches!((low.parse::<u16>(), high.parse::<u16>()), (Ok(l), Ok(h)) if (l..=h).contains(&slot))
            });
        owns.then(|| id.to_owned())
    })
}

/// The nodes a hand-over of one slot is between.
struct Parties {
    slot: String,
    from: Node,
    from_id: String,
    to: Node,
    to_id: String,
    standby: Node,
}

impl Parties {
    fn of(nodes: &[(Server, Proxy)], slot: u16) -> Self {
        let listing = nodes.first().unwrap().0.cli(&["CLUSTER", "NODES"]);
        let rows: Vec<Vec<&str>> = listing
            .lines()
            .map(|l| l.split_whitespace().collect())
            .collect();
        let primary = |row: &[&str]| row.get(2).is_some_and(|flags| flags.contains("master"));
        let owner = rows
            .iter()
            .find(|row| {
                primary(row)
                    && row.get(8).is_some_and(|range| {
                        let (low, high) = range.split_once('-').unwrap();
                        (low.parse().unwrap()..=high.parse().unwrap()).contains(&slot)
                    })
            })
            .unwrap();
        let replica = rows.iter().find(|row| row.get(3) == owner.first()).unwrap();
        let other = rows
            .iter()
            .find(|row| primary(row) && row.first() != owner.first())
            .unwrap();
        // the listing names each node by the port of its proxy
        let node_of = |row: &[&str]| {
            let address = row.get(1).unwrap().split('@').next().unwrap();
            let port: u16 = address.rsplit_once(':').unwrap().1.parse().unwrap();
            let (server, _) = nodes.iter().find(|(_, proxy)| proxy.port == port).unwrap();
            Node {
                container: server.id.clone(),
                port: server.port.to_string(),
            }
        };
        let id_of = |row: &[&str]| (*row.first().unwrap()).to_owned();
        Self {
            slot: slot.to_string(),
            from: node_of(owner),
            from_id: id_of(owner),
            to: node_of(other),
            to_id: id_of(other),
            standby: node_of(replica),
        }
    }

    /// Ends a migration: both sides say that the target owns the slot.
    fn finish(&self) {
        for node in [&self.to, &self.from] {
            cli_of(
                node,
                &["CLUSTER", "SETSLOT", &self.slot, "NODE", &self.to_id],
            );
        }
    }

    /// Gives every slot of the target to the third primary, and waits until every node says so. The set is on the
    /// source, so the target holds no key and its slots are handed over in one command on each node, where a reshard
    /// moves them one at a time.
    async fn empty_target(&self, nodes: &[(Server, Proxy)]) {
        for (server, _) in nodes {
            server.cli(&["CONFIG", "SET", "cluster-allow-replica-migration", "no"]);
        }
        let rows = listing(&self.from);
        let third = rows
            .iter()
            .find(|row| {
                is_primary(row)
                    && ![&self.from_id, &self.to_id]
                        .iter()
                        .any(|id| row.first() == Some(*id))
            })
            .unwrap();
        let third_id = third.first().unwrap().clone();
        let target = rows
            .iter()
            .find(|row| row.first() == Some(&self.to_id))
            .unwrap();
        let (low, high) = target.get(8).unwrap().split_once('-').unwrap();
        let (to_port, third_port) = (self.to.port.as_str(), third.get(1).unwrap().clone());
        // a replica takes no slot command: it follows what the primaries say
        for (server, _) in nodes
            .iter()
            .filter(|(server, _)| server.cli(&["INFO", "replication"]).contains("role:master"))
        {
            assert_eq!(
                server.cli(&["CLUSTER", "DELSLOTSRANGE", low, high]),
                "OK",
                "{to_port}"
            );
        }
        let (taker, _) = nodes
            .iter()
            .find(|(_, proxy)| third_port.contains(&format!(":{}@", proxy.port)))
            .unwrap();
        // a newer epoch, so that no node takes an old claim of the target over this one
        taker.cli(&["CLUSTER", "BUMPEPOCH"]);
        // a ping the target sent before it gave the slots up can hand them back to the taker before it claims them
        let claimed = wait_until(Duration::from_millis(200), async || {
            let claimed = taker.cli(&["CLUSTER", "ADDSLOTSRANGE", low, high]) == "OK";
            if !claimed {
                taker.cli(&["CLUSTER", "DELSLOTSRANGE", low, high]);
            }
            claimed
        })
        .await;
        assert!(claimed, "the slots of the target were never taken over");
        let slot: u16 = low.parse().unwrap();
        let empty = wait_until(Duration::from_millis(200), async || {
            nodes.iter().all(|(server, _)| {
                let info = server.cli(&["CLUSTER", "INFO"]);
                info.contains("cluster_state:ok")
                    && owner_of(&server.cli(&["CLUSTER", "NODES"]), slot).as_ref()
                        == Some(&third_id)
                    && server
                        .cli(&["CLUSTER", "NODES"])
                        .lines()
                        .find(|line| line.starts_with(&self.to_id))
                        .is_some_and(|line| line.split_whitespace().count() == 8)
            })
        })
        .await;
        assert!(empty, "the target still owns slots");
    }

    /// Waits until every node names one owner of the slot, and another than the source.
    async fn wait_moved(&self, nodes: &[(Server, Proxy)]) {
        let slot: u16 = self.slot.parse().unwrap();
        let agreed = wait_until(Duration::from_millis(200), async || {
            let owners: HashSet<Option<String>> = nodes
                .iter()
                .map(|(server, _)| owner_of(&server.cli(&["CLUSTER", "NODES"]), slot))
                .collect();
            owners.len() == 1
                && owners
                    .iter()
                    .all(|owner| owner.as_ref().is_some_and(|id| *id != self.from_id))
        })
        .await;
        assert!(agreed, "the nodes do not agree on the new owner");
    }

    /// The changes made before and after the end of an unfinished migration are read.
    async fn follows_to_the_end(&self, store: &ValkeyStore, key: &str, mut all: Members) {
        for (member, finish) in [("during", false), ("after", true)] {
            if finish {
                self.finish();
            }
            self.add(key, member);
            all.insert(member);
            let followed = wait_until(Duration::from_millis(200), async || {
                store.members(key).await.ok().flatten().as_ref() == Some(&all)
            })
            .await;
            assert!(followed, "the change {member} the end was not followed");
        }
    }

    /// Adds a member as a client that follows redirects does.
    fn add(&self, key: &str, member: &str) {
        assert_eq!(cli_of(&self.from, &["-c", "SADD", key, member]), "1");
    }

    /// Moves the key of an unfinished migration back to the source.
    fn hand_back(&self, key: &str) {
        // the migration is given up: the source takes the key again only when it no longer counts it as going
        cli_of(&self.from, &["CLUSTER", "SETSLOT", &self.slot, "STABLE"]);
        // the command and the `ASKING` it needs on the importing node go on one connection
        let script = format!(
            "printf 'ASKING\\nMIGRATE 127.0.0.1 {} {key} 0 60000\\n' | valkey-cli -p {}",
            self.from.port, self.to.port
        );
        let out = docker(&["exec", &self.to.container, "sh", "-c", &script]);
        assert_eq!(out.lines().collect::<Vec<_>>(), ["OK", "OK"], "{key}");
    }

    /// Blocks until the key is served elsewhere.
    fn hand_over(&self, key: &str, change: Change) {
        let Self {
            slot,
            from,
            from_id,
            to,
            to_id,
            standby,
        } = self;
        if change == Change::Cut {
            // every connection of clients to the owner ends, the one that scans with them
            cli_of(from, &["CLIENT", "KILL", "TYPE", "normal"]);
            return;
        }
        if change != Change::Failover {
            cli_of(to, &["CLUSTER", "SETSLOT", slot, "IMPORTING", from_id]);
            cli_of(from, &["CLUSTER", "SETSLOT", slot, "MIGRATING", to_id]);
            cli_of(from, &["MIGRATE", "127.0.0.1", &to.port, key, "0", "60000"]);
            if change == Change::Migration {
                self.finish();
            }
            return;
        }
        cli_of(standby, &["CLUSTER", "FAILOVER"]);
        // the proxies are not held up by this: it runs on a thread of the blocking pool
        let demoted = wait_until(Duration::from_millis(50), async || {
            cli_of(from, &["INFO", "replication"]).contains("role:slave")
        });
        assert!(
            tokio::runtime::Handle::current().block_on(demoted),
            "the replica was not promoted"
        );
    }
}

/// How the slot of a set changes server.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum Change {
    Failover,
    Migration,
    /// A migration that moved the key and has not ended.
    Unfinished,
    /// The same, to a node that owns no slot, as one that was just added: it has no client of its own.
    UnfinishedToEmpty,
    /// The slot stays: the connection that scans is closed, and another one takes its place.
    Cut,
}

/// The slot of a set changes server in the middle of its scan, by a failover and by a migration, or the connection
/// that scans is closed: no set that is read misses a member (issue #368), and after a failover, a `MOVED` or a closed
/// connection the scan starts again (issue #410). Also while a migration has moved the key and has not ended, where the old owner
/// answers `ASK`: the set is read, and the changes before and after the end of the migration are followed. Also where `CLUSTER SLOTS` names no host, so that the cluster client, which follows
/// redirects, scans.
/// Where no host is named, the client library cannot follow a `MOVED` (it has no host either) and asks other nodes
/// until its own limit of slot reads lets it read the slots again, 15 to 30 s: there the scan that met the change
/// publishes no part of the set, a store that connects afterwards reads it whole, and in the end so does the store that
/// met the change. One cluster for each case: each changes who owns what.

#[rstest]
#[case::asked("asked", Change::Unfinished, false, "")]
#[case::cut("cut", Change::Cut, false, "")]
#[case::asked_empty("asked-empty", Change::UnfinishedToEmpty, false, "")]
#[case::failed("failed", Change::Failover, false, "")]
#[case::moved("moved", Change::Migration, false, "")]
#[case::nohost_failed("nohost-failed", Change::Failover, true, "")]
#[case::nohost_moved("nohost-moved", Change::Migration, true, "")]
#[case::nohost_plain("nohost-plain", Change::Migration, true, ", atomic: false")]
#[tokio::test(flavor = "multi_thread")]
async fn a_scan_whose_slot_changes_server_holds_every_member(
    #[case] tag: &str,
    #[case] change: Change,
    #[case] unnamed: bool,
    #[case] extra: &str,
) {
    let wire = Arc::new(Wire::default());
    let nodes = proxied_cluster(tag, &wire).await;
    if unnamed {
        for (server, _) in &nodes {
            server.cli(&[
                "CONFIG",
                "SET",
                "cluster-preferred-endpoint-type",
                "unknown-endpoint",
            ]);
        }
    }
    let key = default_key("", "big", semaffore_config::Layout::Set);
    let parties = Arc::new(Parties::of(&nodes, slot_of(&key)));
    cli_of(
        &parties.from,
        &[
            "EVAL",
            "for i=1,5000 do redis.call('SADD',KEYS[1],'u'..i) end",
            "1",
            &key,
        ],
    );
    assert_eq!(cli_of(&parties.from, &["WAIT", "1", "10000"]), "1");
    let all: Members = (1..=5000).map(|i| format!("u{i}")).collect();
    let seeds: Vec<String> = nodes
        .iter()
        .map(|(_, proxy)| format!("127.0.0.1:{}", proxy.port))
        .collect();
    if change == Change::UnfinishedToEmpty {
        parties.empty_target(&nodes).await;
    }
    let store = connect(&seeds, extra, &GlideOptions::default()).await;
    assert!(semaffore_testhelpers::wait_up(test_timeout(), async || store.ping().await).await);

    let (moved, hand) = (key.clone(), Arc::clone(&parties));
    // the page of the scan that meets the change
    let at = 3;
    *wire.hand_over.lock() = Some((at, Box::new(move || hand.hand_over(&moved, change))));

    let read = if unnamed {
        let met = store.members(&key).await;
        assert!(
            met.as_ref().map_or(true, |set| set.as_ref() == Some(&all)),
            "{tag}: a part of the set was read"
        );
        parties.wait_moved(&nodes).await;
        let later = connect(&seeds, extra, &GlideOptions::default()).await;
        assert!(semaffore_testhelpers::wait_up(test_timeout(), async || later.ping().await).await);
        let read = later.members(&key).await.unwrap();
        // the store that met the change is not left on the old owner: it reads the slots again after its limit
        let recovered = wait_until(Duration::from_millis(200), async || {
            store.members(&key).await.ok().flatten().as_ref() == Some(&all)
        })
        .await;
        assert!(
            recovered,
            "{tag}: the store that met the change never read the set"
        );
        read
    } else {
        let mut read = None;
        let complete = wait_until(Duration::from_millis(200), async || {
            read = store.members(&key).await.ok().flatten();
            read.is_some()
        })
        .await;
        assert!(complete, "{tag}: the set was never read");
        read
    };
    assert!(wire.hand_over.lock().is_none(), "{tag}: no hand-over");
    let read = read.unwrap();
    let missing = all.iter().filter(|id| !read.contains(id)).count();
    assert_eq!(missing, 0, "{tag}");
    if !unnamed && matches!(change, Change::Failover | Change::Migration | Change::Cut) {
        // the pages up to the change and then a whole read, not only the rest of one: what was read before the change
        // was thrown away
        let order = std::sync::atomic::Ordering::SeqCst;
        let first = wire.scans.load(order);
        assert_eq!(store.members(&key).await, Ok(Some(all.clone())), "{tag}");
        let pages = wire.scans.load(order).saturating_sub(first);
        assert!(
            first >= pages.saturating_add(at),
            "{tag}: {first} pages, {pages} a read"
        );
    }
    if matches!(change, Change::Unfinished | Change::UnfinishedToEmpty) {
        parties.follows_to_the_end(&store, &key, all).await;
    }
}

/// The connection to one node goes silent while the node stays primary: its client is replaced, and the snapshot
/// follows the store again.
#[rstest]
#[tokio::test(flavor = "multi_thread")]
async fn a_silent_node_connection_is_replaced_in_a_cluster() {
    let wire = Arc::new(Wire::default());
    let nodes = proxied_cluster("hush", &wire).await;
    let key = default_key("", "held", semaffore_config::Layout::Set);
    let parties = Parties::of(&nodes, slot_of(&key));
    cli_of(&parties.from, &["SADD", &key, "alice"]);
    let seeds: Vec<String> = nodes
        .iter()
        .map(|(_, proxy)| format!("127.0.0.1:{}", proxy.port))
        .collect();
    let store = connect(&seeds, "", &GlideOptions::default()).await;
    assert!(semaffore_testhelpers::wait_up(test_timeout(), async || store.ping().await).await);
    assert_eq!(
        store.members(&key).await,
        Ok(Some(std::iter::once("alice").collect()))
    );

    wire.silenced
        .fetch_add(1, std::sync::atomic::Ordering::SeqCst);
    cli_of(&parties.from, &["SADD", &key, "bob"]);
    let both: Members = ["alice", "bob"].into_iter().collect();
    let followed = wait_until(Duration::from_millis(200), async || {
        store.members(&key).await == Ok(Some(both.clone()))
    })
    .await;
    assert!(followed, "the silent node connection was never replaced");
}

/// The safe order on a cluster: each node has its own client, and the cluster client has one more.
#[rstest]
#[tokio::test]
async fn a_rotated_password_file_is_read_again_on_a_cluster() {
    let log = capture_logs();
    let (servers, nodes) = cluster("rotate").await;
    let (old, new) = (password(1), password(2));
    let each = |rule: &[&str]| {
        for server in &servers {
            let mut args = vec!["ACL", "SETUSER", "relay"];
            args.extend_from_slice(rule);
            assert_eq!(server.cli(&args), "OK");
        }
    };
    each(&["on", &format!(">{old}"), "~*", "&*", "+@all"]);
    let file = tempfile::NamedTempFile::new().unwrap();
    std::fs::write(file.path(), &old).unwrap();
    let extra = format!(
        ", username: relay, {WORD_FIELD}: {{fromFile: \"{}\"}}",
        file.path().display()
    );
    let store = connect(&nodes, &extra, &GlideOptions::default()).await;
    assert!(semaffore_testhelpers::wait_up(test_timeout(), async || store.ping().await).await);
    let set = default_key("", "s", semaffore_config::Layout::Set);
    let snap = default_key("", "snap", semaffore_config::Layout::Set);
    // `-c` follows the redirect to the node of the key
    let on_cluster = |args: &[&str]| {
        let mut all = vec!["-c"];
        all.extend_from_slice(args);
        servers.first().unwrap().cli(&all)
    };
    on_cluster(&["SADD", &set, "alice", "bob"]);
    on_cluster(&["SADD", &snap, "alice"]);
    on_cluster(&["SET", "snap-version", "1"]);
    let mut at = 0;
    let segments = segments(store, ROTATED);
    // the exporter has its own client, and no lookup of another store would make it again
    let sink = usage_sink(
        connect(&nodes, &extra, &GlideOptions::default()).await,
        Retention::default(),
    );
    export_once(&sink, &[record("s", "a", 3, NOW)]).await;
    assert_eq!(segments.follow_meta().await, 0);
    assert_eq!(segments.refresh().await, 0);
    assert_eq!(tick_next(&segments, &mut at).await, 0);
    assert!(answers(&segments, "alice").await);

    each(&[&format!(">{new}")]);
    std::fs::write(file.path(), &new).unwrap();
    each(&[&format!("<{old}")]);
    for server in &servers {
        server.cli(&["CLIENT", "KILL", "USER", "relay"]);
    }
    export_once(&sink, &[record("s", "a", 4, NOW)]).await;

    assert!(
        wait_until(Duration::from_millis(200), async || {
            answers(&segments, "bob").await
        })
        .await,
        "the lookups never answered again: {}",
        log.text()
    );
    on_cluster(&["SADD", &snap, "carol"]);
    on_cluster(&["SET", "snap-version", "2"]);
    assert!(
        wait_until(Duration::from_millis(200), async || {
            tick_next(&segments, &mut at).await;
            state(&segments, "snap", "carol").await.0 == SegmentState::Member
        })
        .await,
        "the snapshot never followed the change: {}",
        log.text()
    );
    assert_eq!(
        on_cluster(&["HGET", "semaphore:usage:v1:{s}:d:2099-12-31", "a"]),
        "7"
    );
    assert!(!log.text().contains(&old) && !log.text().contains(&new));
}

/// An endpoint that gives another connection id from page to page is one server while its run id stays (#370 review,
/// Low 2).
#[rstest]
#[tokio::test]
async fn a_scan_of_one_run_id_goes_on_over_another_connection_id() {
    let server = Server::start("ids").await;
    let wire = Arc::new(Wire::default());
    let proxy = Proxy::start(server.port, Arc::clone(&wire)).await;
    let store = connect(
        &[format!("127.0.0.1:{}", proxy.port)],
        "",
        &GlideOptions::default(),
    )
    .await;
    assert!(semaffore_testhelpers::wait_up(test_timeout(), async || store.ping().await).await);
    let key = default_key("", "big", semaffore_config::Layout::Set);
    server.cli(&[
        "EVAL",
        "for i=1,5000 do redis.call('SADD',KEYS[1],'u'..i) end",
        "1",
        &key,
    ]);
    wire.varying_ids
        .store(true, std::sync::atomic::Ordering::SeqCst);
    let read = store.members(&key).await.unwrap().unwrap();
    assert_eq!(read.len(), 5000);
    assert!(wire.ids.load(std::sync::atomic::Ordering::SeqCst) > 1);
}

/// A cluster whose `CLUSTER SLOTS` names no host: there is no node client, and the cluster client scans.
async fn hostless(tag: &str) -> (Vec<Server>, Arc<ValkeyStore>) {
    let (servers, nodes) = cluster(tag).await;
    for server in &servers {
        server.cli(&[
            "CONFIG",
            "SET",
            "cluster-preferred-endpoint-type",
            "unknown-endpoint",
        ]);
    }
    let store = connect(&nodes, "", &GlideOptions::default()).await;
    assert!(semaffore_testhelpers::wait_up(test_timeout(), async || store.ping().await).await);
    (servers, store)
}

/// A refused scan says nothing of `INFO` and `MULTI`: they are asked again once the ACL is fixed (#370 review, Low 3).
/// A primary that cannot be read is not the same primary (Low 4).
#[rstest]
#[tokio::test]
async fn an_unpinned_scan_is_checked_by_what_it_can_read() {
    let log = capture_logs();
    let (servers, store) = hostless("unpinned").await;
    let key = default_key("", "s", semaffore_config::Layout::Set);
    for server in &servers {
        server.cli(&["-c", "SADD", &key, "alice"]);
    }
    let acl = |rule: &str| {
        for server in &servers {
            server.cli(&["ACL", "SETUSER", "default", rule]);
        }
    };
    let all = Some(std::iter::once("alice").collect::<Members>());
    assert_eq!(store.members(&key).await, Ok(all.clone()));

    let told =
        |read: Result<_, semaffore_core::StoreError>| read.map_err(|err| (err.to_string(), err));
    let refused = |text: &str, err: semaffore_core::StoreError| Err((text.to_owned(), err));
    acl("-sscan");
    assert_eq!(
        told(store.members(&key).await),
        refused(
            "the segment store sent a malformed reply",
            semaffore_core::StoreError::Protocol
        )
    );
    assert_eq!(
        log.lines_with("is not allowed to this user"),
        0,
        "{}",
        log.text()
    );
    acl("+sscan");

    acl("-cluster|slots");
    // a scan with no primary to compare is not taken
    assert_eq!(
        told(store.members(&key).await),
        refused(
            "the segment store is unavailable",
            semaffore_core::StoreError::Unavailable
        )
    );
    acl("+cluster|slots");
    assert_eq!(store.members(&key).await, Ok(all));
}

/// The task that makes a node's client again ends when the node leaves the slot table (#370 review, Low 5). Its
/// connect has the long connect timeout here, so only that ends it within the row.
#[rstest]
#[tokio::test(flavor = "multi_thread")]
async fn a_node_that_leaves_the_slot_table_is_not_made_again() {
    let (servers, nodes) = cluster("gone").await;
    let store = connect(
        &nodes,
        ", timeouts: {connect: 120s}",
        &GlideOptions::default(),
    )
    .await;
    assert!(semaffore_testhelpers::wait_up(test_timeout(), async || store.ping().await).await);
    let key = default_key("", "held", semaffore_config::Layout::Set);
    let slot: u32 = servers[0]
        .cli(&["CLUSTER", "KEYSLOT", &key])
        .parse()
        .unwrap();
    // `--cluster create` deals the slots in order
    let (owner, low, high) = match slot {
        0..=5460 => (0, "0", "5460"),
        5461..=10922 => (1, "5461", "10922"),
        _ => (2, "10923", "16383"),
    };
    servers[owner].cli(&["-c", "SADD", &key, "alice"]);
    assert!(store.members(&key).await.unwrap().is_some());

    servers[owner].signal("pause");
    let started = wait_until(Duration::from_millis(200), async || {
        let _unanswered = store.members(&key).await;
        store.node_remakes_running() == 1
    })
    .await;
    assert!(
        started,
        "the client of the silent node was never made again"
    );

    let others: Vec<&Server> = servers
        .iter()
        .enumerate()
        .filter_map(|(at, server)| (at != owner).then_some(server))
        .collect();
    for server in &others {
        assert_eq!(server.cli(&["CLUSTER", "DELSLOTSRANGE", low, high]), "OK");
    }
    assert_eq!(
        others[0].cli(&["CLUSTER", "ADDSLOTSRANGE", low, high]),
        "OK"
    );
    others[0].cli(&["CLUSTER", "BUMPEPOCH"]);
    let ended = wait_until(Duration::from_millis(200), async || {
        let _moved = store.members(&key).await;
        store.node_remakes_running() == 0
    })
    .await;
    assert!(ended, "the task of a node that left the table goes on");
    servers[owner].signal("unpause");
}

/// The answers of one call for `alice` (a member) and `bob` (not one) in each segment: each is what is stored, or the
/// `onError` answer of the segment. Gives how many were the latter.
async fn never_wrong(segments: &Segments, names: &[String], at: &str) -> usize {
    let wanted: Vec<(&str, &str)> = names
        .iter()
        .flat_map(|n| [(n.as_str(), "alice"), (n.as_str(), "bob")])
        .collect();
    let got = segments.prefetch_traced(&wanted, &Trace::off()).await;
    let mut failed = 0_usize;
    for (name, id) in wanted {
        let subject = Value::String(id.to_owned());
        let answer = (
            got.state(name, Some(&subject)),
            got.answer(name, Some(&subject)).status == SegmentStatus::StoreError,
        );
        let stored = if id == "alice" {
            SegmentState::Member
        } else {
            SegmentState::NotMember
        };
        if answer == (SegmentState::Unknown, true) {
            failed = failed.saturating_add(1);
        } else {
            assert_eq!(answer, (stored, false), "{at}: {name}: {id}");
        }
    }
    failed
}

/// One step of moving every key of `keys` from the first node to the second: the slots are marked, then the keys are
/// migrated, then every node is told the new owner, the target first as Valkey's reshard does: a source told first
/// sends a key to a target that sends it back until that one is told too.
fn migrate(servers: &[Server], step: &str, slots: &[String], keys: &[String]) {
    let (from, to) = (servers.first().unwrap(), servers.get(1).unwrap());
    let id_of = |server: &Server| server.cli(&["CLUSTER", "MYID"]);
    let port = to.port.to_string();
    for (slot, key) in slots.iter().zip(keys) {
        match step {
            "marked" => {
                let importing = to.cli(&["CLUSTER", "SETSLOT", slot, "IMPORTING", &id_of(from)]);
                assert_eq!(importing, "OK");
                let migrating = from.cli(&["CLUSTER", "SETSLOT", slot, "MIGRATING", &id_of(to)]);
                assert_eq!(migrating, "OK");
            }
            "keys moved" => {
                let moved = from.cli(&["MIGRATE", "127.0.0.1", &port, key, "0", "5000"]);
                assert_eq!(moved, "OK");
            }
            _ => {
                let others = servers.iter().filter(|server| server.port != to.port);
                for server in std::iter::once(to).chain(others) {
                    let told = server.cli(&["CLUSTER", "SETSLOT", slot, "NODE", &id_of(to)]);
                    assert_eq!(told, "OK");
                }
            }
        }
    }
}

/// `alice` stored in each of the segments `names` through `from`, the last of the keys layout: the definitions of the
/// segments and the key of each.
#[cfg(test)]
#[track_caller]
fn store_alice(from: &Server, names: &[String]) -> (String, Vec<String>) {
    let mut defs = String::from("segments:\n");
    let mut keys = Vec::new();
    for (at, name) in names.iter().enumerate() {
        // the last is of the keys layout: one key for each member, in the slot of the name
        let (extra, key) = if at == 2 {
            let prefix = default_key("", name, semaffore_config::Layout::Keys);
            (", layout: keys", format!("{prefix}alice"))
        } else {
            ("", default_key("", name, semaffore_config::Layout::Set))
        };
        let stored = if at == 2 {
            from.cli(&["-c", "SET", &key, "1"])
        } else {
            from.cli(&["-c", "SADD", &key, "alice"])
        };
        assert!(stored == "1" || stored == "OK", "{name}: {stored}");
        keys.push(key);
        writeln!(
            defs,
            "  - {{name: {name}, connection: v, mode: lookup, onError: unknown, lru: {{enabled: false}}{extra}}}"
        )
        .unwrap();
    }
    (defs, keys)
}

/// Every key of one node's request moves to another node while lookups run: at each step of the migration the node
/// answers the whole request with `ASK` or `MOVED`, and every lookup is answered with the stored membership: none fails.
#[rstest]
#[tokio::test(flavor = "multi_thread")]
async fn a_node_request_answered_with_redirects_alone_fails_no_lookup() {
    let (servers, nodes) = cluster("redirects").await;
    let from = servers.first().unwrap();
    let (low, high) = slots_served(from, from.port);
    let names: Vec<String> = (0..)
        .map(|n| format!("r{n}"))
        .filter(|n| {
            let slot = slot_of(&default_key("", n, semaffore_config::Layout::Set));
            (low..=high).contains(&slot)
        })
        .take(3)
        .collect();
    let (defs, keys) = store_alice(from, &names);
    let mut stores = Vec::new();
    for atomic in [", atomic: false", ", atomic: true"] {
        // the redirects alone are asked about: no bound of a call may end one on a slow machine
        let options = GlideOptions {
            cluster: true,
            default_io_timeout: Some(Duration::from_secs(60)),
            ..GlideOptions::default()
        };
        let store = connect_bounded(&nodes, atomic, &options, FAR).await;
        assert!(
            semaffore_testhelpers::wait_up(test_timeout(), async || store.ping().await).await,
            "{atomic}"
        );
        let segments = Arc::new(segments_bounded(store, &defs, far_call()));
        assert_eq!(never_wrong(&segments, &names, atomic).await, 0);
        stores.push((atomic, segments));
    }

    // lookups that run through the whole migration, on both stores; each step waits for calls of each that started
    // after the one before
    let running: Vec<_> = stores
        .iter()
        .map(|(atomic, segments)| {
            let (calls, seen) = tokio::sync::watch::channel(0_u64);
            let (atomic, segments, names) = (*atomic, Arc::clone(segments), names.clone());
            let task = tokio::spawn(async move {
                while !calls.is_closed() {
                    assert_eq!(never_wrong(&segments, &names, atomic).await, 0, "{atomic}");
                    calls.send_modify(|n| *n = n.saturating_add(1));
                }
            });
            (seen, task)
        })
        .collect();
    let slots: Vec<String> = keys.iter().map(|k| slot_of(k).to_string()).collect();
    for step in ["marked", "keys moved", "owner changed"] {
        // `docker exec` blocks its thread: the running lookups and the client's connections must go on meanwhile
        tokio::task::block_in_place(|| migrate(&servers, step, &slots, &keys));
        for (atomic, segments) in &stores {
            for _ in 0..3 {
                let failed = never_wrong(segments, &names, step).await;
                assert_eq!(failed, 0, "{step}{atomic}");
            }
        }
        for (seen, _) in &running {
            let mut seen = seen.clone();
            let after = (*seen.borrow()).saturating_add(2);
            assert!(
                seen.wait_for(|n| *n >= after).await.is_ok(),
                "{step}: the running lookups stopped"
            );
        }
    }
    for (seen, task) in running {
        drop(seen);
        task.await.unwrap();
    }
    for (atomic, segments) in &stores {
        assert_eq!(never_wrong(segments, &names, atomic).await, 0, "{atomic}");
    }
}

/// A key that goes back to the source while its set is scanned on the target of an unfinished migration (`ASK`): the
/// target answers the next page with an empty last one. That part of a set, or no set, is never what is read.
// the `SSCAN` before which the key goes back: 1 asks the source, 2 is the first page on the target
#[rstest]
#[case::back_first("back-first", 2)]
#[case::back_mid("back-mid", 3)]
#[tokio::test(flavor = "multi_thread")]
async fn a_scan_on_the_target_of_a_migration_that_is_undone_publishes_no_part_of_a_set(
    #[case] tag: &str,
    #[case] at: usize,
) {
    let wire = Arc::new(Wire::default());
    let nodes = proxied_cluster(tag, &wire).await;
    let key = default_key("", "big", semaffore_config::Layout::Set);
    let parties = Arc::new(Parties::of(&nodes, slot_of(&key)));
    cli_of(
        &parties.from,
        &[
            "EVAL",
            "for i=1,5000 do redis.call('SADD',KEYS[1],'u'..i) end",
            "1",
            &key,
        ],
    );
    let all: Members = (1..=5000).map(|i| format!("u{i}")).collect();
    let seeds: Vec<String> = nodes
        .iter()
        .map(|(_, proxy)| format!("127.0.0.1:{}", proxy.port))
        .collect();
    // the page that the key goes back before is held up for as long as that takes: no timeout may end it
    let extra = ", timeouts: {io: 10s}";
    let store = connect(&seeds, extra, &GlideOptions::default()).await;
    assert!(semaffore_testhelpers::wait_up(test_timeout(), async || store.ping().await).await);
    assert_eq!(store.members(&key).await, Ok(Some(all.clone())), "{tag}");
    let (moved, hand) = (key.clone(), Arc::clone(&parties));
    tokio::task::spawn_blocking(move || hand.hand_over(&moved, Change::Unfinished))
        .await
        .unwrap();

    let (moved, hand) = (key.clone(), Arc::clone(&parties));
    let done = wire.scans.load(std::sync::atomic::Ordering::SeqCst);
    *wire.hand_over.lock() = Some((
        done.saturating_add(at),
        Box::new(move || hand.hand_back(&moved)),
    ));
    let read = store.members(&key).await;
    assert!(
        wire.hand_over.lock().is_none(),
        "{tag}: the key did not go back"
    );
    // the scan is thrown away and started again on the source, which holds the key: the whole set
    assert_eq!(read, Ok(Some(all.clone())), "{tag}");
    // the next pass reads it whole
    assert_eq!(store.members(&key).await, Ok(Some(all)), "{tag}");
}

/// One primary that owns every slot, with `replicas` replicas: a cluster of one shard. The primary is first.
async fn one_shard_cluster(tag: &str, replicas: usize) -> Vec<Server> {
    let mut servers: Vec<Server> = Vec::new();
    for i in 0..=replicas {
        let (server, bus) = Server::cluster_node(&format!("{tag}{i}"), &[]).await;
        if let Some(primary) = servers.first() {
            let port = server.port.to_string();
            primary.cli(&["CLUSTER", "MEET", "127.0.0.1", &port, &bus]);
        } else {
            server.cli(&["CLUSTER", "ADDSLOTSRANGE", "0", "16383"]);
        }
        servers.push(server);
    }
    let id = servers.first().unwrap().cli(&["CLUSTER", "MYID"]);
    for replica in servers.iter().skip(1) {
        let joined = wait_until(Duration::from_millis(100), async || {
            replica.cli(&["CLUSTER", "REPLICATE", &id]) == "OK"
        })
        .await;
        assert!(joined, "the replica did not join");
    }
    let ready = wait_until(Duration::from_millis(100), async || {
        servers.iter().skip(1).all(|replica| {
            replica
                .cli(&["INFO", "replication"])
                .contains("master_link_status:up")
                && replica
                    .cli(&["CLUSTER", "INFO"])
                    .contains("cluster_state:ok")
        })
    })
    .await;
    assert!(ready, "cluster not ok");
    let listed = wait_until(Duration::from_millis(100), async || {
        servers.iter().all(|server| {
            let slots = server.cli(&["CLUSTER", "SLOTS"]);
            servers
                .iter()
                .all(|other| slots.lines().any(|line| line == other.port.to_string()))
        })
    })
    .await;
    assert!(listed, "not every node lists every replica");
    servers
}

async fn wait_replicated_all(servers: &[Server], key: &str, count: &str) {
    let done = wait_until(Duration::from_millis(100), async || {
        servers
            .iter()
            .skip(1)
            .all(|r| r.cli(&["-c", "SCARD", key]) == count)
    })
    .await;
    assert!(done, "the replicas did not catch up");
}

/// The options of a library caller that wants replica reads. `cluster` is left unset: the server is asked.
fn replica_reads() -> GlideOptions {
    GlideOptions {
        read_from: Some(glide_read_from()),
        ..GlideOptions::default()
    }
}

const WHOLE: usize = 5000;

/// The set `key` of [`WHOLE`] members, written at `primary` and caught up on every other node that holds it.
fn add_members(primary: &Server, key: &str) {
    let members: Vec<String> = (0..WHOLE).map(|i| format!("m{i}")).collect();
    let mut add = vec!["-c", "SADD", key];
    add.extend(members.iter().map(String::as_str));
    assert_eq!(primary.cli(&add), WHOLE.to_string());
}

/// With two replicas a cursor of one must not be sent to the other: the snapshot reads (`SSCAN`, `SCARD`, the
/// version and the metadata) go to the primary, as semaphore's do (`isSnapshotCommand`); lookups use the replicas.
#[rstest]
#[tokio::test]
async fn replica_reads_in_a_cluster_take_the_snapshot_reads_to_the_primary() {
    let servers = one_shard_cluster("two", 2).await;
    let primary = servers.first().unwrap();
    let key = default_key("", "big", semaffore_config::Layout::Set);
    add_members(primary, &key);
    assert_eq!(primary.cli(&["SET", "ver", "7"]), "OK");
    wait_replicated_all(&servers, &key, &WHOLE.to_string()).await;
    let nodes: Vec<String> = servers.iter().map(Server::address).collect();
    let options = GlideOptions {
        cluster: true,
        ..replica_reads()
    };
    let store = connect(&nodes, "", &options).await;
    assert!(semaffore_testhelpers::wait_up(test_timeout(), async || store.ping().await).await);
    for attempt in 0..3 {
        let got = store.members(&key).await.map(|m| m.map(|m| m.len()));
        assert_eq!(got, Ok(Some(WHOLE)), "scan {attempt}");
    }
    assert_eq!(store.size(&key).await, Ok(Some(WHOLE)));
    assert_eq!(store.version("ver").await, Ok(Some("v:7".to_owned())));
    let replica_calls =
        |command: &str| -> u64 { servers.iter().skip(1).map(|s| s.calls(command)).sum() };
    // many keys, more than go out at once: the metadata by `HMGET`, each answer at its place
    let names: Vec<String> = (0..40).map(|i| format!("ver{i}")).collect();
    for (at, name) in names.iter().enumerate() {
        assert_eq!(primary.cli(&["SET", name, &at.to_string()]), "OK");
    }
    let metas: Vec<String> = (0..40).map(|i| format!("meta{i}")).collect();
    let watched = store.watch(&names, &metas).await.unwrap();
    let versions: Vec<_> = watched.versions.into_iter().map(Result::ok).collect();
    let want: Vec<_> = (0..40).map(|i| Some(Some(format!("v:{i}")))).collect();
    assert_eq!(versions, want);
    assert_eq!(watched.meta.len(), 40);
    let primary_hmget = primary.calls("hmget");
    assert!(primary_hmget >= 40, "{primary_hmget} HMGET on the primary");
    for command in ["sscan", "scard", "get", "hmget"] {
        assert_eq!(replica_calls(command), 0, "{command} went to a replica");
    }
    // reads that start while the connection is first dialled go to the primary too
    for attempt in 0..5 {
        let early = connect(&nodes, "", &replica_reads()).await;
        assert_eq!(early.size(&key).await, Ok(Some(WHOLE)), "size {attempt}");
        let version = early.version("ver").await;
        assert_eq!(version, Ok(Some("v:7".to_owned())), "version {attempt}");
    }
    for command in ["scard", "get"] {
        assert_eq!(replica_calls(command), 0, "{command} went to a replica");
    }
    let segments = segments(
        Arc::clone(&store),
        "segments:\n  - {name: big, connection: v, mode: lookup, lru: {enabled: false}}\n",
    );
    assert_eq!(
        state(&segments, "big", "m1").await,
        (SegmentState::Member, false)
    );
    assert!(replica_calls("smismember") > 0, "no lookup on a replica");
}

/// A cluster is found also when the caller asks for replica reads and does not say that it is one: snapshots and
/// lookups of every shard are answered, and still are when a replica is gone.
#[rstest]
#[tokio::test]
async fn replica_reads_find_the_cluster_and_outlast_a_replica() {
    let servers = replicated_cluster("replica").await;
    let first = servers.first().unwrap();
    // one name in each shard's range of slots
    let names = ["alpha", "bravo", "charlie", "delta"];
    let keys = names.map(|n| default_key("", n, semaffore_config::Layout::Set));
    let mut defs = String::from("segments:\n");
    for (name, key) in names.iter().zip(&keys) {
        add_members(first, key);
        assert_eq!(
            first.cli(&["-c", "SET", &format!("{{{name}}}:ver"), name]),
            "OK"
        );
        writeln!(
            defs,
            "  - {{name: {name}, connection: v, mode: lookup, lru: {{enabled: false}}}}"
        )
        .unwrap();
    }
    // every key is on the replica of its shard: the replicas together hold as many keys as the primaries
    let synced = wait_until(Duration::from_millis(100), async || {
        let keys_of = |role: &str| -> usize {
            servers
                .iter()
                .filter(|s| s.cli(&["ROLE"]).starts_with(role))
                .map(|s| s.cli(&["DBSIZE"]).parse::<usize>().unwrap())
                .sum()
        };
        keys_of("slave") == keys_of("master")
    })
    .await;
    assert!(synced, "the replicas did not catch up");
    let nodes: Vec<String> = servers.iter().map(Server::address).collect();
    let store = connect(&nodes, "", &replica_reads()).await;
    assert!(semaffore_testhelpers::wait_up(test_timeout(), async || store.ping().await).await);
    let segments = segments(Arc::clone(&store), &defs);
    let versions = names.map(|n| format!("{{{n}}}:ver"));
    let want: Vec<_> = names.iter().map(|n| Some(format!("v:{n}"))).collect();
    let replica = servers
        .iter()
        .find(|s| s.cli(&["ROLE"]).starts_with("slave"))
        .unwrap();
    for stopped in [false, true] {
        if stopped {
            replica.signal("stop");
        }
        let answered = wait_until(Duration::from_millis(200), async || {
            let mut whole = true;
            for (name, key) in names.iter().zip(&keys) {
                whole &= store.members(key).await.map(|m| m.map(|m| m.len())) == Ok(Some(WHOLE));
                whole &= state(&segments, name, "m1").await == (SegmentState::Member, false);
            }
            let watched = store.watch(&versions, &[]).await;
            whole
                && watched.is_ok_and(|w| {
                    w.versions
                        .into_iter()
                        .map(Result::ok)
                        .eq(want.iter().cloned().map(Some))
                })
        })
        .await;
        assert!(answered, "replica stopped: {stopped}");
    }
}

/// Twelve lookup segments over the three primaries, each with a breaker whose cool-down outlasts the test: after a
/// primary dies, every one of them answers again only because a reconnect let it probe when the store did answer.
#[rstest]
#[case::one_request_at_a_time("revive-one", 1)]
#[case::six_at_a_time("revive-six", 6)]
#[tokio::test]
async fn every_segment_answers_after_a_failover_without_the_cool_down(
    #[case] tag: &str,
    #[case] requests: usize,
) {
    let servers = replicated_cluster(tag).await;
    let nodes: Vec<String> = servers.iter().map(Server::address).collect();
    let options = GlideOptions {
        cluster: true,
        ..GlideOptions::default()
    };
    let store = connect(&nodes, "", &options).await;
    let names: Vec<String> = (0..12).map(|i| format!("b{i}")).collect();
    let mut defs = String::from("segments:\n");
    for name in &names {
        writeln!(
            defs,
            "  - {{name: {name}, connection: v, mode: lookup, breaker: {{failures: 1, cooldown: 1h}}}}"
        )
        .unwrap();
    }
    let segments = segments(store, &defs);
    let next = std::sync::atomic::AtomicUsize::new(0);
    // one call for all twelve, as a bulk evaluation makes: how many it could not answer, about an id no cache holds
    let call = async || {
        let id = format!(
            "u{}",
            next.fetch_add(1, std::sync::atomic::Ordering::Relaxed)
        );
        let asked: Vec<(&str, &str)> = names.iter().map(|n| (n.as_str(), id.as_str())).collect();
        let got = segments.prefetch_traced(&asked, &Trace::off()).await;
        let subject = Value::String(id.clone());
        let failed = names
            .iter()
            .filter(|name| got.answer(name, Some(&subject)).status == SegmentStatus::StoreError);
        failed.count()
    };
    let failing = async || {
        let calls = (0..requests).map(|_| call());
        futures_util::future::join_all(calls)
            .await
            .into_iter()
            .sum::<usize>()
    };
    assert_eq!(failing().await, 0);
    let primary = servers.first().unwrap();
    docker(&["kill", &primary.id]);
    let mut lost = false;
    let promoted = wait_until(Duration::from_millis(50), async || {
        lost |= failing().await > 0;
        servers.iter().skip(3).any(|replica| {
            replica
                .cli(&["INFO", "replication"])
                .contains("role:master")
        })
    })
    .await;
    assert!(lost && promoted, "lost {lost}, promoted {promoted}");
    let back = wait_until(Duration::from_millis(50), async || failing().await == 0).await;
    assert!(back, "a breaker waits for its cool-down");
}
