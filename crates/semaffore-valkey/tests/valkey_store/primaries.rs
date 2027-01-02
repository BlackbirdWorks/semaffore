//! A cluster whose primaries are asked one by one (the start check, the reads of a poll), against two scripted nodes
//! that own half the slots each; and against one node whose address the relay cannot read from the slot table.

use std::collections::BTreeSet;
use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering};
use std::sync::{Arc, Mutex};
use std::time::Duration;

use rstest::rstest;
use semaffore_config::Connection;
use semaffore_core::{
    Awaited as _, CallTimer, Check, Class, Command, Reply, Store as _, TimedCall,
};
use semaffore_testhelpers::{test_timeout, wait_until};
use semaffore_valkey::{GlideOptions, ValkeyStore, slot_of};
use tokio::io::{AsyncReadExt as _, AsyncWriteExt as _};
use tokio::net::{TcpListener, TcpStream};

/// `CLUSTER SLOTS`: the lower half at `first`, the rest at `second`.
fn slots(first: u16, second: u16) -> String {
    let range = |from: u16, to: u16, port: u16, id: &str| {
        include_str!("../fixtures/down_node_01.txt")
            .replace('\n', "\r\n")
            .replace("@from@", &from.to_string())
            .replace("@to@", &to.to_string())
            .replace("@port@", &port.to_string())
            .replacen("@_@", &(id.repeat(40)), 1)
    };
    format!(
        "*2\r\n{}{}",
        range(0, 8191, first, "0"),
        range(8192, 16383, second, "1")
    )
}

/// Answers a connection. Once `broken` is set, `PING` gets `on_ping`, or nothing when there is none.
async fn serve(
    mut socket: TcpStream,
    slots: String,
    broken: Arc<AtomicBool>,
    on_ping: Option<&'static str>,
    gets: Arc<AtomicUsize>,
) {
    let mut chunk = [0_u8; 4096];
    let mut pending = String::new();
    while let Ok(read @ 1..) = socket.read(&mut chunk).await {
        pending.push_str(&String::from_utf8_lossy(
            chunk.get(..read).unwrap_or_default(),
        ));
        while let Some((words, used)) = semaffore_testhelpers::resp_command(&pending) {
            pending.drain(..used);
            let reply = match (
                words.first().map(String::as_str),
                words.get(1).map(String::as_str),
            ) {
                (Some("HELLO"), _) => {
                    include_str!("../fixtures/down_node_02.txt").replace('\n', "\r\n")
                }
                (Some("CLUSTER"), Some("SLOTS")) => slots.clone(),
                (Some("PING"), _) if broken.load(Ordering::SeqCst) => match on_ping {
                    Some(error) => format!("-{error}\r\n"),
                    None => continue,
                },
                (Some("PING"), _) => "+PONG\r\n".to_owned(),
                (Some("EXISTS"), _) => ":1\r\n".to_owned(),
                (Some("GET"), _) => {
                    gets.fetch_add(1, Ordering::SeqCst);
                    "$1\r\n1\r\n".to_owned()
                }
                _ => "+OK\r\n".to_owned(),
            };
            if socket.write_all(reply.as_bytes()).await.is_err() {
                return;
            }
        }
    }
}

/// The command results a store told its timer.
#[derive(Debug, Default)]
struct Told(Mutex<Vec<bool>>);

impl CallTimer for Told {
    fn now(&self) -> Duration {
        Duration::ZERO
    }
    fn ran(&self, call: &TimedCall<'_>, _: Duration) {
        if let TimedCall::Command { failed } = call {
            self.0.lock().unwrap().push(*failed);
        }
    }
}

/// A store over the cluster that the node at `port` belongs to.
async fn cluster_store(port: u16, told: &Arc<Told>) -> ValkeyStore {
    let yaml = format!(
        "version: 2\nconnections:\n  v: {{type: valkey, addresses: [\"127.0.0.1:{port}\"], timeouts: {{connect: 1m, io: 1s}}}}\n  fs: {{type: file, path: flags}}\nflags: {{sources: [{{connection: fs, key: a.json}}]}}\n"
    );
    let bootstrap = semaffore_testhelpers::bootstrap(&yaml).unwrap();
    let Some(Connection::Valkey(conn)) = bootstrap.connections.get("v") else {
        panic!("no valkey connection");
    };
    let options = GlideOptions {
        cluster: true,
        ..GlideOptions::default()
    };
    options.pass_trace.calls().set(Arc::<Told>::clone(told));
    ValkeyStore::connect_with("v", conn, &options, &|_| None)
        .await
        .unwrap()
}

/// A store over two primaries; the first answers `PING` with `error` and the second not at all, once `broken` is set.
/// `gets` counts the `GET`s of each.
async fn two_primaries(
    error: &'static str,
    broken: &Arc<AtomicBool>,
    gets: &[Arc<AtomicUsize>; 2],
    told: &Arc<Told>,
) -> ValkeyStore {
    let first = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let second = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let (port, other) = (
        first.local_addr().unwrap().port(),
        second.local_addr().unwrap().port(),
    );
    let reply = slots(port, other);
    let nodes = [(first, Some(error)), (second, None)];
    for ((listener, on_ping), gets) in nodes.into_iter().zip(gets) {
        let (reply, broken, gets) = (reply.clone(), Arc::clone(broken), Arc::clone(gets));
        tokio::spawn(async move {
            while let Ok((socket, _)) = listener.accept().await {
                let node = (Arc::clone(&broken), Arc::clone(&gets));
                tokio::spawn(serve(socket, reply.clone(), node.0, on_ping, node.1));
            }
        });
    }
    cluster_store(port, told).await
}

/// The error reply of one primary is the outcome of the check, not the timeout of a silent one that ends later.
#[rstest]
#[case::loading("LOADING Valkey is loading the dataset in memory")]
#[case::no_login("NOAUTH Authentication required.")]
#[tokio::test(flavor = "multi_thread")]
async fn a_server_error_wins_over_a_later_timeout(#[case] error: &'static str) {
    let broken = Arc::new(AtomicBool::new(false));
    let store = two_primaries(error, &broken, &Default::default(), &Arc::default()).await;
    assert!(
        wait_until(test_timeout(), async || store.check_dial().await
            == Check::Passed)
        .await
    );
    broken.store(true, Ordering::SeqCst);
    let got = store.check_dial().await;
    assert!(
        matches!(got, Check::Failed(class, _) if class != Class::Timeout),
        "{got:?}"
    );
}

/// One poll over two shards is one command, as semaphore's one `DoMulti`.
#[rstest]
#[tokio::test(flavor = "multi_thread")]
async fn a_poll_over_two_shards_records_one_command() {
    let (broken, gets, told) = (Arc::default(), Default::default(), Arc::<Told>::default());
    let store = two_primaries("ERR unused", &broken, &gets, &told).await;
    assert!(
        wait_until(test_timeout(), async || store.check_dial().await
            == Check::Passed)
        .await
    );
    let keys = ["b".to_owned(), "a".to_owned()];
    assert!(slot_of(&keys[0]) <= 8191 && slot_of(&keys[1]) > 8191);
    told.0.lock().unwrap().clear();
    let read = store.watch(&keys, &[]).await.unwrap();
    assert!(read.versions.iter().all(Result::is_ok), "{read:?}");
    let asked: Vec<usize> = gets
        .iter()
        .map(|node| node.load(Ordering::SeqCst))
        .collect();
    assert_eq!(
        (asked, told.0.lock().unwrap().as_slice()),
        (vec![1, 1], &[false][..])
    );
}

/// One call of plain lookups over two shards is one command, as semaphore's one `DoMulti`.
#[rstest]
#[tokio::test(flavor = "multi_thread")]
async fn plain_lookups_over_two_shards_record_one_command() {
    let (broken, gets, told) = (Arc::default(), Default::default(), Arc::<Told>::default());
    let store = two_primaries("ERR unused", &broken, &gets, &told).await;
    assert!(
        wait_until(test_timeout(), async || store.check_dial().await
            == Check::Passed)
        .await
    );
    let commands = ["b", "a"].map(|key| Command::Exists {
        key: key.to_owned(),
    });
    told.0.lock().unwrap().clear();
    let replies = store.round_trip(&commands).await;
    assert_eq!(
        (replies, told.0.lock().unwrap().as_slice()),
        (
            Ok(vec![Ok(Reply::Exists(true)), Ok(Reply::Exists(true))]),
            &[false][..]
        )
    );
}

/// The keys of the read, each of its own slot: more than are sent at once when they go slot by slot.
const HELD: usize = 20;

/// Answers a connection as a cluster of one node that names itself with an empty host, which the cluster client takes
/// for the address it asked and the relay's table leaves out. No `GET` is answered until [`HELD`] of them have come.
async fn serve_held(mut socket: TcpStream, port: u16) {
    let slots = format!(
        "*1\r\n*3\r\n:0\r\n:16383\r\n*3\r\n$0\r\n\r\n:{port}\r\n$40\r\n{}\r\n",
        "0".repeat(40)
    );
    let mut chunk = [0_u8; 4096];
    let mut pending = String::new();
    let mut gets = 0_usize;
    while let Ok(read @ 1..) = socket.read(&mut chunk).await {
        pending.push_str(&String::from_utf8_lossy(
            chunk.get(..read).unwrap_or_default(),
        ));
        while let Some((words, used)) = semaffore_testhelpers::resp_command(&pending) {
            pending.drain(..used);
            let reply = match (
                words.first().map(String::as_str),
                words.get(1).map(String::as_str),
            ) {
                (Some("HELLO"), _) => {
                    include_str!("../fixtures/down_node_02.txt").replace('\n', "\r\n")
                }
                (Some("CLUSTER"), Some("SLOTS")) => slots.clone(),
                (Some("PING"), _) => "+PONG\r\n".to_owned(),
                (Some("GET"), _) => {
                    gets = gets.saturating_add(1);
                    match gets.cmp(&HELD) {
                        std::cmp::Ordering::Less => continue,
                        std::cmp::Ordering::Equal => "$1\r\n1\r\n".repeat(HELD),
                        std::cmp::Ordering::Greater => "$1\r\n1\r\n".to_owned(),
                    }
                }
                _ => "+OK\r\n".to_owned(),
            };
            if socket.write_all(reply.as_bytes()).await.is_err() {
                return;
            }
        }
    }
}

/// With no key's owner known, a read goes to the cluster client as one pipeline, not one request for each slot.
#[rstest]
#[tokio::test(flavor = "multi_thread")]
async fn a_read_with_no_known_owner_goes_in_one_pipeline() {
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let port = listener.local_addr().unwrap().port();
    tokio::spawn(async move {
        while let Ok((socket, _)) = listener.accept().await {
            tokio::spawn(serve_held(socket, port));
        }
    });
    let store = cluster_store(port, &Arc::default()).await;
    assert!(
        wait_until(test_timeout(), async || store.check_dial().await
            == Check::Passed)
        .await
    );
    let mut slots = BTreeSet::new();
    let keys: Vec<String> = (0..1000)
        .map(|n| format!("set-{n}"))
        .filter(|key| slots.insert(slot_of(key)))
        .take(HELD)
        .collect();
    let read = store.watch(&keys, &[]).await.unwrap();
    assert!(read.versions.iter().all(Result::is_ok), "{read:?}");
}
