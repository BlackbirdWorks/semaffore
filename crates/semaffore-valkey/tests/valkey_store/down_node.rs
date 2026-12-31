//! A lookup of a cluster that is refused because one node is being dialled, against a scripted node that owns half the
//! slots and names, for the other half, an address where nothing listens.

use std::collections::BTreeSet;
use std::sync::Arc;
use std::time::Duration;

use rstest::rstest;
use semaffore_config::Connection;
use semaffore_core::{Command, Store};
use semaffore_testhelpers::{free_port, test_timeout, wait_until};
use semaffore_valkey::{GlideOptions, ValkeyStore, slot_of};
use tokio::io::{AsyncReadExt as _, AsyncWriteExt as _};
use tokio::net::{TcpListener, TcpStream};
use tokio::task::JoinHandle;

const LAST_LIVE_SLOT: u16 = 8191;

/// `CLUSTER SLOTS`: the lower half at `live`, the rest at `dead`.
fn slots(live: u16, dead: u16) -> String {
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
        range(0, LAST_LIVE_SLOT, live, "0"),
        range(LAST_LIVE_SLOT.saturating_add(1), 16383, dead, "1")
    )
}

/// A key of the live node whose lookup is never answered.
const SILENT: &str = "silent";

/// Answers every command of a connection: the handshake, the slots, and `OK` for the rest. From a command on `SILENT`
/// on, the connection answers nothing.
async fn serve(mut socket: TcpStream, slots: String) {
    let mut chunk = [0_u8; 4096];
    let mut pending = String::new();
    let mut silent = false;
    while let Ok(read @ 1..) = socket.read(&mut chunk).await {
        pending.push_str(&String::from_utf8_lossy(
            chunk.get(..read).unwrap_or_default(),
        ));
        while let Some((words, used)) = parse(&pending) {
            pending.drain(..used);
            silent |= words.get(1).is_some_and(|word| word == SILENT);
            if silent {
                continue;
            }
            let reply = match (
                words.first().map(String::as_str),
                words.get(1).map(String::as_str),
            ) {
                (Some("HELLO"), _) => {
                    include_str!("../fixtures/down_node_02.txt").replace('\n', "\r\n")
                }
                (Some("CLUSTER"), Some("SLOTS")) => slots.clone(),
                (Some("PING"), _) => "+PONG\r\n".to_owned(),
                _ => "+OK\r\n".to_owned(),
            };
            if socket.write_all(reply.as_bytes()).await.is_err() {
                return;
            }
        }
    }
}

/// The words of the first command of `text` and its length, `None` while it is not whole.
fn parse(text: &str) -> Option<(Vec<String>, usize)> {
    let mut lines = text
        .split_inclusive("\r\n")
        .map(|line| (line.strip_suffix("\r\n"), line.len()));
    let (header, mut used) = lines.next()?;
    let count: usize = header?.strip_prefix('*')?.parse().ok()?;
    let mut words = Vec::new();
    for _ in 0..count {
        let (size, size_len) = lines.next()?;
        size?;
        let (word, word_len) = lines.next()?;
        words.push(word?.to_owned());
        used = used.checked_add(size_len)?.checked_add(word_len)?;
    }
    Some((words, used))
}

async fn cluster_store(port: u16) -> Arc<ValkeyStore> {
    let yaml = format!(
        "version: 2\nconnections:\n  v: {{type: valkey, addresses: [\"127.0.0.1:{port}\"], lookupTimeout: 1m, timeouts: {{connect: 1m, io: 1m}}}}\n  fs: {{type: file, path: flags}}\nflags: {{sources: [{{connection: fs, key: a.json}}]}}\n"
    );
    let bootstrap = semaffore_testhelpers::bootstrap(&yaml).unwrap();
    let Some(Connection::Valkey(conn)) = bootstrap.connections.get("v") else {
        panic!("no valkey connection");
    };
    let options = GlideOptions {
        cluster: true,
        ..GlideOptions::default()
    };
    let store = ValkeyStore::connect_with("v", conn, &options, &|_| None)
        .await
        .unwrap();
    assert!(
        semaffore_testhelpers::wait_up(test_timeout(), async || store.ping().await).await,
        "the fake never answered"
    );
    Arc::new(store)
}

/// The commands of one lookup on the node where nothing listens.
#[derive(Clone, Copy)]
enum Commands {
    /// Sent as they are, one request for each node.
    Plain,
    /// `EXISTS` and `SMISMEMBER` of one key: a transaction of its slot.
    Transactions,
    Both,
}

/// Keys of three slots of the node where nothing listens.
fn dead_keys() -> Vec<String> {
    let mut slots = BTreeSet::new();
    (0..1000)
        .map(|n| format!("set-{n}"))
        .filter(|key| slot_of(key) > LAST_LIVE_SLOT && slots.insert(slot_of(key)))
        .take(3)
        .collect()
}

fn members(key: &str) -> Command {
    Command::Members {
        key: key.to_owned(),
        ids: vec!["alice".to_owned()],
    }
}

fn lookup_of(commands: Commands) -> Vec<Command> {
    let transaction = |key: &String| [Command::Exists { key: key.clone() }, members(key)];
    let keys = dead_keys();
    match commands {
        Commands::Plain => keys.iter().map(|key| members(key)).collect(),
        Commands::Transactions => keys.iter().flat_map(transaction).collect(),
        Commands::Both => keys
            .iter()
            .take(2)
            .flat_map(transaction)
            .chain(keys.iter().skip(2).map(|key| members(key)))
            .collect(),
    }
}

/// A store over a cluster whose second node cannot be dialled, once it has told so.
async fn with_a_dead_node() -> (Arc<ValkeyStore>, JoinHandle<()>) {
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let live = listener.local_addr().unwrap().port();
    let reply = slots(live, free_port());
    let fake = tokio::spawn(async move {
        while let Ok((socket, _)) = listener.accept().await {
            tokio::spawn(serve(socket, reply.clone()));
        }
    });
    let store = cluster_store(live).await;
    let lookup = lookup_of(Commands::Plain);
    let counted = wait_until(Duration::from_millis(5), async || {
        // the call fails: nothing listens at the node of the keys
        let _ = store.round_trip(&lookup).await;
        store.refused_while_dialing() > 0
    })
    .await;
    assert!(counted, "no refusal was counted");
    (store, fake)
}

/// semaphore counts a lookup refused at once during a dial, whichever node of a cluster is dialled: once, however many
/// of its commands and requests are refused.
#[rstest]
#[case::plain(Commands::Plain)]
#[case::transactions(Commands::Transactions)]
#[case::both(Commands::Both)]
#[tokio::test]
async fn a_lookup_refused_for_a_node_that_is_dialled_is_counted_once(#[case] commands: Commands) {
    let (store, fake) = with_a_dead_node().await;
    let before = store.refused_while_dialing();
    let _ = store.round_trip(&lookup_of(commands)).await;
    assert_eq!(store.refused_while_dialing(), before.saturating_add(1));
    fake.abort();
}

/// The refusal is counted when it is made: a call that waits for a silent node and is dropped has counted it.
#[rstest]
#[case::plain(Commands::Plain)]
#[case::transactions(Commands::Transactions)]
#[tokio::test]
async fn a_dropped_lookup_has_counted_its_refusal(#[case] commands: Commands) {
    let (store, fake) = with_a_dead_node().await;
    let before = store.refused_while_dialing();
    assert!(slot_of(SILENT) <= LAST_LIVE_SLOT, "a key of the live node");
    let mut lookup = lookup_of(commands);
    lookup.push(members(SILENT));
    let counted = wait_until(Duration::from_millis(5), async || {
        store.refused_while_dialing() > before
    });
    tokio::select! {
        _ = store.round_trip(&lookup) => panic!("the call ended though a node is silent"),
        counted = counted => assert!(counted, "no refusal was counted"),
    }
    assert_eq!(store.refused_while_dialing(), before.saturating_add(1));
    fake.abort();
}
