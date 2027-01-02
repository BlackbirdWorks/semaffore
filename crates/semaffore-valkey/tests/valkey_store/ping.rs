//! The start check of a cluster whose primaries are asked one by one, against two scripted nodes that own half the
//! slots each.

use std::sync::Arc;
use std::sync::atomic::{AtomicBool, Ordering};

use rstest::rstest;
use semaffore_config::Connection;
use semaffore_core::{Awaited as _, Check, Class};
use semaffore_testhelpers::{test_timeout, wait_until};
use semaffore_valkey::{GlideOptions, ValkeyStore};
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
                _ => "+OK\r\n".to_owned(),
            };
            if socket.write_all(reply.as_bytes()).await.is_err() {
                return;
            }
        }
    }
}

/// A store over two primaries; the first answers `PING` with `error` and the second not at all, once `broken` is set.
async fn two_primaries(error: &'static str, broken: &Arc<AtomicBool>) -> ValkeyStore {
    let first = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let second = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let (port, other) = (
        first.local_addr().unwrap().port(),
        second.local_addr().unwrap().port(),
    );
    let reply = slots(port, other);
    for (listener, on_ping) in [(first, Some(error)), (second, None)] {
        let (reply, broken) = (reply.clone(), Arc::clone(broken));
        tokio::spawn(async move {
            while let Ok((socket, _)) = listener.accept().await {
                tokio::spawn(serve(socket, reply.clone(), Arc::clone(&broken), on_ping));
            }
        });
    }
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
    ValkeyStore::connect_with("v", conn, &options, &|_| None)
        .await
        .unwrap()
}

/// The error reply of one primary is the outcome of the check, not the timeout of a silent one that ends later.
#[rstest]
#[case::loading("LOADING Valkey is loading the dataset in memory")]
#[case::no_login("NOAUTH Authentication required.")]
#[tokio::test(flavor = "multi_thread")]
async fn a_server_error_wins_over_a_later_timeout(#[case] error: &'static str) {
    let broken = Arc::new(AtomicBool::new(false));
    let store = two_primaries(error, &broken).await;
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
