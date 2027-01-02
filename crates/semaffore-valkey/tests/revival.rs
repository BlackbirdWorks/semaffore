//! The reconnect that a lookup starts on a cluster, against a scripted node: it owns half the slots and, until the
//! failover is told, answers for the other half as a node does while their primary is gone.
//!
//! A test binary of its own: its rows read the log, and GLIDE installs a subscriber of its own with the first client
//! of a binary that has none, so no other test may make a client beside them.

#![cfg(test)]

use parking_lot::Mutex;
use std::collections::BTreeSet;
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering};
use std::time::Duration;

use rstest::rstest;
use semaffore_config::Connection;
use semaffore_core::{BoxFuture, Check, Class, Command, ProbePlan, Store, Waiter, run_bounded};
use semaffore_testhelpers::{
    ManualWaiter, capture_logs, free_port, install_logs, test_timeout, wait_until,
    within_test_timeout,
};
use semaffore_valkey::{GlideOptions, RetryWaiter, ValkeyStore, slot_of};
use tokio::io::{AsyncReadExt as _, AsyncWriteExt as _};
use tokio::net::{TcpListener, TcpStream};
use tokio::sync::oneshot;
use tokio::task::{JoinHandle, JoinSet};

const LAST_LIVE_SLOT: u16 = 8191;
const EVERY: Duration = Duration::from_millis(20);

struct Node {
    live: u16,
    dead: u16,
    /// What a lookup of the other half is answered with before the failover; with `EXEC` only its transactions fail.
    refusal: &'static str,
    failed_over: AtomicBool,
    /// The slots stay as before the failover, as a node that answers again keeps them.
    keeps_table: AtomicBool,
    /// The lower half is asked for at the node that is `dead`: a key of it that is moving there.
    asks_away: AtomicBool,
    /// Redirects the lower half to `live` itself so a slot reload runs without `dead` answering again.
    self_moved: AtomicBool,
    /// The lookups of the other half that were refused.
    refused: AtomicUsize,
    /// Every command on a key that the node received, its words joined.
    received: Mutex<Vec<String>>,
}

impl Node {
    /// `CLUSTER SLOTS`: the upper half at the node that is gone, until the failover.
    fn slots(&self) -> String {
        let range = |from: u16, to: u16, port: u16, id: &str| {
            include_str!("fixtures/revival_01.txt")
                .replace('\n', "\r\n")
                .replace("@from@", &from.to_string())
                .replace("@to@", &to.to_string())
                .replace("@port@", &port.to_string())
                .replacen("@_@", &(id.repeat(40)), 1)
        };
        let moved =
            self.failed_over.load(Ordering::SeqCst) && !self.keeps_table.load(Ordering::SeqCst);
        let upper = if moved { self.live } else { self.dead };
        format!(
            "*2\r\n{}{}",
            range(0, LAST_LIVE_SLOT, self.live, "0"),
            range(LAST_LIVE_SLOT.saturating_add(1), 16383, upper, "1")
        )
    }

    fn reply(&self, words: &[String]) -> String {
        let command = words.first().map(String::as_str);
        if matches!(command, Some("SMISMEMBER" | "EXISTS")) {
            let mut received = self.received.lock();
            received.push(words.join(" "));
        }
        match (command, words.get(1).map(String::as_str)) {
            (Some("HELLO"), _) => include_str!("fixtures/revival_02.txt").replace('\n', "\r\n"),
            (Some("CLUSTER"), Some("SLOTS")) => self.slots(),
            (Some("PING"), _) => "+PONG\r\n".to_owned(),
            // `EXEC` as the refusal: a transaction fails as a whole, and a command on its own is answered
            (Some("EXEC"), _)
                if self.refusal == "EXEC" && !self.failed_over.load(Ordering::SeqCst) =>
            {
                "-CLUSTERDOWN The cluster is down\r\n".to_owned()
            }
            (Some("SMISMEMBER" | "EXISTS"), Some(key))
                if slot_of(key) > LAST_LIVE_SLOT
                    && self.refusal != "EXEC"
                    && !self.failed_over.load(Ordering::SeqCst) =>
            {
                self.refused.fetch_add(1, Ordering::SeqCst);
                if self.refusal == "MOVED" {
                    format!("-MOVED {} 127.0.0.1:{}\r\n", slot_of(key), self.dead)
                } else {
                    "-CLUSTERDOWN The cluster is down\r\n".to_owned()
                }
            }
            (Some("SMISMEMBER" | "EXISTS"), Some(key)) if self.asks_away.load(Ordering::SeqCst) => {
                format!("-ASK {} 127.0.0.1:{}\r\n", slot_of(key), self.dead)
            }
            (Some("SMISMEMBER" | "EXISTS"), Some(key))
                if self.self_moved.load(Ordering::SeqCst) =>
            {
                format!("-MOVED {} 127.0.0.1:{}\r\n", slot_of(key), self.live)
            }
            (Some("SMISMEMBER"), _) => "*1\r\n:1\r\n".to_owned(),
            (Some("EXISTS"), _) => ":1\r\n".to_owned(),
            _ => "+OK\r\n".to_owned(),
        }
    }
}

/// Answers every command of a connection.
async fn serve(mut socket: TcpStream, node: Arc<Node>) {
    let mut chunk = [0_u8; 4096];
    let mut pending = String::new();
    while let Ok(read @ 1..) = socket.read(&mut chunk).await {
        pending.push_str(&String::from_utf8_lossy(
            chunk.get(..read).unwrap_or_default(),
        ));
        while let Some((words, used)) = semaffore_testhelpers::resp_command(&pending) {
            pending.drain(..used);
            if socket
                .write_all(node.reply(&words).as_bytes())
                .await
                .is_err()
            {
                return;
            }
        }
    }
}

/// A listener of the node: it owns the task of every connection it serves.
struct Served {
    stop: oneshot::Sender<()>,
    accepts: JoinHandle<()>,
}

impl Served {
    fn start(listener: TcpListener, node: Arc<Node>) -> Self {
        let (stop, stopped) = oneshot::channel();
        let accepts = tokio::spawn(listen(listener, node, stopped));
        Self { stop, accepts }
    }

    /// Closes the listener and every connection, and waits until their tasks are gone.
    async fn stop(self) {
        // a listener that has ended takes no word: the join below tells how it ended
        let _ = self.stop.send(());
        within_test_timeout("the listener to stop", self.accepts)
            .await
            .unwrap()
            .unwrap();
    }
}

/// Serves every connection that comes, until told to stop.
async fn listen(listener: TcpListener, node: Arc<Node>, mut stopped: oneshot::Receiver<()>) {
    let mut connections = JoinSet::new();
    loop {
        tokio::select! {
            _ = &mut stopped => break,
            accepted = listener.accept() => {
                let Ok((socket, _)) = accepted else { break };
                connections.spawn(serve(socket, Arc::clone(&node)));
            }
        }
    }
    connections.shutdown().await;
}

/// The waiter of the rows that tick by hand: a tick ends a pause only. The bounds of a probe and of a round, the
/// minutes of `lookupTimeout` and `timeouts.connect`, never end.
struct Paced(Arc<ManualWaiter>);

impl Waiter for Paced {
    fn wait(&self, delay: Duration) -> BoxFuture<'_, ()> {
        if delay >= Duration::from_mins(1) {
            Box::pin(std::future::pending())
        } else {
            self.0.wait(delay)
        }
    }
}

async fn cluster_store(port: u16, connect: &str) -> Arc<ValkeyStore> {
    cluster_store_waiting(port, connect, None).await
}

async fn cluster_store_waiting(
    port: u16,
    connect: &str,
    retry_waiter: Option<RetryWaiter>,
) -> Arc<ValkeyStore> {
    // before the first client of the binary: GLIDE installs a subscriber of its own when there is none, and the rows
    // that read the log would then never see a line
    install_logs();
    let yaml = format!(
        "version: 2\nconnections:\n  v: {{type: valkey, addresses: [\"127.0.0.1:{port}\"], lookupTimeout: 1m, timeouts: {{connect: {connect}, io: 1m}}}}\n  fs: {{type: file, path: flags}}\nflags: {{sources: [{{connection: fs, key: a.json}}]}}\n"
    );
    let bootstrap = semaffore_testhelpers::bootstrap(&yaml).unwrap();
    let Some(Connection::Valkey(conn)) = bootstrap.connections.get("v") else {
        panic!("no valkey connection");
    };
    let options = GlideOptions {
        cluster: true,
        retry_waiter,
        ..GlideOptions::default()
    };
    let store = ValkeyStore::connect_with("v", conn, &options, &|_| None)
        .await
        .unwrap();
    assert!(
        semaffore_testhelpers::wait_up(test_timeout(), async || store.ping().await).await,
        "the node never answered"
    );
    Arc::new(store)
}

/// A lookup whose slot has no primary asks for a reconnect, and none is counted while the node still refuses the slot:
/// the count is what lets the open breakers probe, so it comes when the failover has happened.
#[rstest]
#[case::moved_to_a_node_that_is_gone("MOVED")]
#[case::cluster_down("CLUSTERDOWN")]
#[tokio::test]
async fn a_reconnect_is_counted_when_the_slot_is_answered(#[case] refusal: &'static str) {
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let node = Arc::new(Node {
        live: listener.local_addr().unwrap().port(),
        dead: free_port(),
        refusal,
        failed_over: AtomicBool::new(false),
        keeps_table: AtomicBool::new(false),
        asks_away: AtomicBool::new(false),
        self_moved: AtomicBool::new(false),
        refused: AtomicUsize::new(0),
        received: Mutex::default(),
    });
    let fake = Served::start(listener, Arc::clone(&node));
    let store = cluster_store(node.live, "1m").await;
    let key = (0..1000)
        .map(|n| format!("set-{n}"))
        .find(|key| slot_of(key) > LAST_LIVE_SLOT)
        .unwrap();
    let lookup = [Command::Members {
        key,
        ids: vec!["alice".to_owned()],
    }];
    // lookups until the node has refused several sends: the reconnect is running by then
    let refused = wait_until(EVERY, async || {
        let answer = store.round_trip(&lookup).await;
        assert!(!matches!(answer.as_deref(), Ok([Ok(_)])), "{answer:?}");
        node.refused.load(Ordering::SeqCst) >= 5
    })
    .await;
    let early = store.reconnects();
    node.failed_over.store(true, Ordering::SeqCst);
    let counted = wait_until(EVERY, async || store.reconnects() > 0).await;
    fake.stop().await;
    assert_eq!((refused, early, counted), (true, 0, true));
}

/// One lookup of a node that takes no connection is enough to start the reconnect: a breaker may open on that one
/// failure and send nothing after it, and the answers of the other nodes start the count of failures again. It goes on
/// past the connect timeout for the same reason: nothing else would start another one.
#[rstest]
#[case::back_within_the_connect_timeout("1m", None)]
#[case::back_after_the_connect_timeout("500ms", Some("could not be opened again"))]
#[tokio::test]
async fn one_unanswered_lookup_of_a_node_is_followed_until_the_node_answers(
    #[case] connect: &str,
    #[case] back_after: Option<&str>,
) {
    let log = capture_logs();
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let node = Arc::new(Node {
        live: listener.local_addr().unwrap().port(),
        dead: free_port(),
        refusal: "MOVED",
        failed_over: AtomicBool::new(false),
        keeps_table: AtomicBool::new(false),
        asks_away: AtomicBool::new(false),
        self_moved: AtomicBool::new(false),
        refused: AtomicUsize::new(0),
        received: Mutex::default(),
    });
    let live = Served::start(listener, Arc::clone(&node));
    let store = cluster_store(node.live, connect).await;
    let key = (0..1000)
        .map(|n| format!("set-{n}"))
        .find(|key| slot_of(key) > LAST_LIVE_SLOT)
        .unwrap();
    let lookup = [Command::Members {
        key,
        ids: vec!["alice".to_owned()],
    }];
    let answer = store.round_trip(&lookup).await;
    assert!(!matches!(answer.as_deref(), Ok([Ok(_)])), "{answer:?}");
    if let Some(line) = back_after {
        assert!(wait_until(EVERY, async || log.lines_with(line) > 0).await);
    }
    // the node is back, with no further lookup to tell of it
    let back = TcpListener::bind(("127.0.0.1", node.dead)).await.unwrap();
    node.failed_over.store(true, Ordering::SeqCst);
    let returned = Served::start(back, Arc::clone(&node));
    let counted = wait_until(EVERY, async || store.reconnects() > 0).await;
    live.stop().await;
    returned.stop().await;
    assert!(counted, "no reconnect after one unanswered lookup");
}

/// The reconnect asks with a command of its own: what a request asked is sent by that request alone (one evaluation,
/// one round trip), and never again in the background.
#[rstest]
#[case::set_layout(true)]
#[case::keys_layout(false)]
#[tokio::test]
async fn a_reconnect_does_not_send_the_lookups_of_a_request_again(#[case] members: bool) {
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let node = Arc::new(Node {
        live: listener.local_addr().unwrap().port(),
        dead: free_port(),
        refusal: "CLUSTERDOWN",
        failed_over: AtomicBool::new(false),
        keeps_table: AtomicBool::new(false),
        asks_away: AtomicBool::new(false),
        self_moved: AtomicBool::new(false),
        refused: AtomicUsize::new(0),
        received: Mutex::default(),
    });
    let fake = Served::start(listener, Arc::clone(&node));
    let store = cluster_store(node.live, "1m").await;
    let key = (0..1000)
        .map(|n| format!("set-{n}:alice"))
        .find(|key| slot_of(key) > LAST_LIVE_SLOT)
        .unwrap();
    let (command, asked) = if members {
        let asked = format!("SMISMEMBER {key} alice");
        let ids = vec!["alice".to_owned()];
        (Command::Members { key, ids }, asked)
    } else {
        let asked = format!("EXISTS {key}");
        (Command::Exists { key }, asked)
    };
    let answer = store.round_trip(&[command]).await;
    assert!(!matches!(answer.as_deref(), Ok([Ok(_)])), "{answer:?}");
    let of_the_request = || {
        let received = node.received.lock();
        received.iter().filter(|words| **words == asked).count()
    };
    let sent = of_the_request();
    let refused = node.refused.load(Ordering::SeqCst);
    // the reconnect asks several times more
    let probed = wait_until(EVERY, async || {
        node.refused.load(Ordering::SeqCst) >= refused.saturating_add(5)
    })
    .await;
    let again = of_the_request();
    fake.stop().await;
    assert_eq!((probed, again), (true, sent));
}

/// One probe for each node, whatever the number of slots its lookups failed on.
#[rstest]
#[tokio::test]
async fn a_reconnect_asks_each_node_once() {
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let node = Arc::new(Node {
        live: listener.local_addr().unwrap().port(),
        dead: free_port(),
        refusal: "CLUSTERDOWN",
        failed_over: AtomicBool::new(false),
        keeps_table: AtomicBool::new(false),
        asks_away: AtomicBool::new(false),
        self_moved: AtomicBool::new(false),
        refused: AtomicUsize::new(0),
        received: Mutex::default(),
    });
    let fake = Served::start(listener, Arc::clone(&node));
    let store = cluster_store(node.live, "1m").await;
    let lookups: Vec<Command> = (0..1000)
        .map(|n| format!("set-{n}"))
        .filter(|key| slot_of(key) > LAST_LIVE_SLOT)
        .take(2)
        .map(|key| Command::Exists { key })
        .collect();
    let answer = store.round_trip(&lookups).await;
    let refused = node.refused.load(Ordering::SeqCst);
    let probed = wait_until(EVERY, async || {
        node.refused.load(Ordering::SeqCst) >= refused.saturating_add(5)
    })
    .await;
    let asked: BTreeSet<String> = {
        let received = node.received.lock();
        let sent = |words: &&String| {
            !lookups.iter().any(|lookup| {
                matches!(lookup, Command::Exists { key } if **words == format!("EXISTS {key}"))
            })
        };
        received.iter().filter(sent).cloned().collect()
    };
    fake.stop().await;
    assert!(!matches!(answer.as_deref(), Ok([Ok(_), ..])), "{answer:?}");
    assert_eq!(
        (lookups.len(), probed, asked.len()),
        (2, true, 1),
        "{asked:?}"
    );
}

/// A lookup that is told its slot has no primary while the reconnect waits to end keeps it: one more round follows,
/// with no further lookup.
#[rstest]
#[tokio::test]
async fn a_failure_that_arrives_as_the_reconnect_ends_gets_one_more_round() {
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let node = Arc::new(Node {
        live: listener.local_addr().unwrap().port(),
        dead: free_port(),
        refusal: "MOVED",
        failed_over: AtomicBool::new(false),
        keeps_table: AtomicBool::new(false),
        asks_away: AtomicBool::new(false),
        self_moved: AtomicBool::new(false),
        refused: AtomicUsize::new(0),
        received: Mutex::default(),
    });
    let fake = Served::start(listener, Arc::clone(&node));
    let waiter = Arc::new(ManualWaiter::new());
    let hand = RetryWaiter(Arc::new(Paced(Arc::clone(&waiter))));
    let store = cluster_store_waiting(node.live, "1m", Some(hand)).await;
    let key = (0..1000)
        .map(|n| format!("set-{n}"))
        .find(|key| slot_of(key) > LAST_LIVE_SLOT)
        .unwrap();
    let lookup = [Command::Members {
        key,
        ids: vec!["alice".to_owned()],
    }];
    let answer = store.round_trip(&lookup).await;
    assert!(!matches!(answer.as_deref(), Ok([Ok(_)])), "{answer:?}");
    node.failed_over.store(true, Ordering::SeqCst);
    let first = wait_until(EVERY, async || {
        waiter.tick();
        store.reconnects() > 0
    })
    .await;
    // the waits that no tick has let through stay: the reconnect cannot end
    waiter.withdraw();
    node.failed_over.store(false, Ordering::SeqCst);
    let answer = store.round_trip(&lookup).await;
    assert!(!matches!(answer.as_deref(), Ok([Ok(_)])), "{answer:?}");
    node.failed_over.store(true, Ordering::SeqCst);
    let second = wait_until(EVERY, async || {
        waiter.tick();
        store.reconnects() > 1
    })
    .await;
    fake.stop().await;
    assert_eq!((first, second), (true, true));
}

/// The slot read after an answer keeps the node that still owns the slots, and so what was counted for it: its next
/// answer is held back and it is asked a second time before it counts.
#[rstest]
#[tokio::test]
async fn a_node_that_the_slot_read_kept_keeps_its_count() {
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let port = listener.local_addr().unwrap().port();
    // both halves stay at the one node, whatever it answers
    let node = Arc::new(Node {
        live: port,
        dead: port,
        refusal: "CLUSTERDOWN",
        failed_over: AtomicBool::new(false),
        keeps_table: AtomicBool::new(false),
        asks_away: AtomicBool::new(false),
        self_moved: AtomicBool::new(false),
        refused: AtomicUsize::new(0),
        received: Mutex::default(),
    });
    let fake = Served::start(listener, Arc::clone(&node));
    let waiter = Arc::new(ManualWaiter::new());
    let hand = RetryWaiter(Arc::new(Paced(Arc::clone(&waiter))));
    let store = cluster_store_waiting(node.live, "1m", Some(hand)).await;
    let key = (0..1000)
        .map(|n| format!("set-{n}"))
        .find(|key| slot_of(key) > LAST_LIVE_SLOT)
        .unwrap();
    let asked = format!("EXISTS {key}");
    let lookup = [Command::Exists { key }];
    let probes = || {
        let received = node.received.lock();
        received.iter().filter(|words| **words != asked).count()
    };
    let answer = store.round_trip(&lookup).await;
    assert!(!matches!(answer.as_deref(), Ok([Ok(_)])), "{answer:?}");
    node.failed_over.store(true, Ordering::SeqCst);
    let first = wait_until(EVERY, async || {
        waiter.tick();
        store.reconnects() > 0
    })
    .await;
    waiter.withdraw();
    node.failed_over.store(false, Ordering::SeqCst);
    let before = probes();
    let answer = store.round_trip(&lookup).await;
    assert!(!matches!(answer.as_deref(), Ok([Ok(_)])), "{answer:?}");
    node.failed_over.store(true, Ordering::SeqCst);
    let second = wait_until(EVERY, async || {
        waiter.tick();
        store.reconnects() > 1
    })
    .await;
    let again = probes().saturating_sub(before);
    fake.stop().await;
    assert_eq!((first, second, again), (true, true, 2));
}

fn key_where(wanted: impl Fn(u16) -> bool) -> String {
    (0..1000)
        .map(|n| format!("set-{n}"))
        .find(|key| wanted(slot_of(key)))
        .unwrap()
}

/// The node that a reconnect counted is dropped by a later read of the slots, which no reconnect makes: what was
/// counted for it is forgotten, so served lookups have nothing left to look up.
#[rstest]
#[tokio::test]
async fn a_counted_node_that_another_slot_read_drops_is_forgotten() {
    let first = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let second = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let (live, dead) = (
        first.local_addr().unwrap().port(),
        second.local_addr().unwrap().port(),
    );
    let node = || {
        Arc::new(Node {
            live,
            dead,
            refusal: "CLUSTERDOWN",
            failed_over: AtomicBool::new(false),
            keeps_table: AtomicBool::new(true),
            asks_away: AtomicBool::new(false),
            self_moved: AtomicBool::new(false),
            refused: AtomicUsize::new(0),
            received: Mutex::default(),
        })
    };
    // the upper half is the second node's: the first refuses nothing, the second refuses until its failover
    let (stays, leaves) = (node(), node());
    stays.failed_over.store(true, Ordering::SeqCst);
    let fakes = [
        Served::start(first, Arc::clone(&stays)),
        Served::start(second, Arc::clone(&leaves)),
    ];
    let waiter = Arc::new(ManualWaiter::new());
    let hand = RetryWaiter(Arc::new(Paced(Arc::clone(&waiter))));
    let store = cluster_store_waiting(live, "1m", Some(hand)).await;
    let upper = [Command::Exists {
        key: key_where(|slot| slot > LAST_LIVE_SLOT),
    }];
    let lower = [Command::Exists {
        key: key_where(|slot| slot <= LAST_LIVE_SLOT),
    }];
    let healthy = store.round_trip(&lower).await;
    assert!(matches!(healthy.as_deref(), Ok([Ok(_)])), "{healthy:?}");
    let noted_while_healthy = store.recovery_noted();
    let refused = store.round_trip(&upper).await;
    assert!(!matches!(refused.as_deref(), Ok([Ok(_)])), "{refused:?}");
    leaves.failed_over.store(true, Ordering::SeqCst);
    let counted = wait_until(EVERY, async || {
        waiter.tick();
        store.reconnects() > 0
    })
    .await;
    let noted_after_the_count = store.recovery_noted();
    // the second node gives its slots up, and only a redirect of the first node's lookup says that they moved
    stays.keeps_table.store(false, Ordering::SeqCst);
    leaves.keeps_table.store(false, Ordering::SeqCst);
    stays.asks_away.store(true, Ordering::SeqCst);
    let forgotten = wait_until(EVERY, async || {
        let followed = store.round_trip(&lower).await;
        assert!(followed.is_ok(), "{followed:?}");
        !store.recovery_noted()
    })
    .await;
    for fake in fakes {
        fake.stop().await;
    }
    assert_eq!(
        (
            noted_while_healthy,
            counted,
            noted_after_the_count,
            forgotten
        ),
        (false, true, true, true)
    );
}

/// The bounds of a probe (`lookupTimeout`) and of a round (`timeouts.connect`) are waits of the injected waiter, not of
/// a timer of the adapter's own.
#[rstest]
#[tokio::test]
async fn a_reconnect_takes_its_bounds_from_the_waiter() {
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let node = Arc::new(Node {
        live: listener.local_addr().unwrap().port(),
        dead: free_port(),
        refusal: "CLUSTERDOWN",
        failed_over: AtomicBool::new(false),
        keeps_table: AtomicBool::new(false),
        asks_away: AtomicBool::new(false),
        self_moved: AtomicBool::new(false),
        refused: AtomicUsize::new(0),
        received: Mutex::default(),
    });
    let fake = Served::start(listener, Arc::clone(&node));
    let waiter = Arc::new(ManualWaiter::new());
    let hand = RetryWaiter(Arc::<ManualWaiter>::clone(&waiter));
    let store = cluster_store_waiting(node.live, "2m", Some(hand)).await;
    let before = waiter.delays().len();
    let answer = store.round_trip(&[exists_of_the_dead_half()]).await;
    assert!(!matches!(answer.as_deref(), Ok([Ok(_)])), "{answer:?}");
    let bounds = [Duration::from_mins(1), Duration::from_mins(2)];
    let asked = wait_until(EVERY, async || {
        let delays = waiter.delays().split_off(before);
        bounds.iter().all(|bound| delays.contains(bound))
    })
    .await;
    fake.stop().await;
    assert!(asked, "{:?}", waiter.delays().split_off(before));
}

/// When a shard ID (>= `SLOTS`) leaves the slot table without serving another lookup, `Shards::serves` returns
/// `false` so `forget_gone` clears its recovery count.
#[rstest]
#[tokio::test]
async fn removed_shard_is_forgotten_by_recovery_after_failover() {
    let first = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let second = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let (live, dead) = (
        first.local_addr().unwrap().port(),
        second.local_addr().unwrap().port(),
    );
    let node = || {
        Arc::new(Node {
            live,
            dead,
            refusal: "CLUSTERDOWN",
            failed_over: AtomicBool::new(false),
            keeps_table: AtomicBool::new(true),
            asks_away: AtomicBool::new(false),
            self_moved: AtomicBool::new(false),
            refused: AtomicUsize::new(0),
            received: Mutex::default(),
        })
    };
    let (stays, leaves) = (node(), node());
    stays.failed_over.store(true, Ordering::SeqCst);
    let fakes = [
        Served::start(first, Arc::clone(&stays)),
        Served::start(second, Arc::clone(&leaves)),
    ];
    let waiter = Arc::new(ManualWaiter::new());
    let hand = RetryWaiter(Arc::new(Paced(Arc::clone(&waiter))));
    let store = cluster_store_waiting(live, "1m", Some(hand)).await;
    let upper = [Command::Exists {
        key: key_where(|slot| slot > LAST_LIVE_SLOT),
    }];
    let lower = [Command::Exists {
        key: key_where(|slot| slot <= LAST_LIVE_SLOT),
    }];
    assert!(matches!(
        store.round_trip(&lower).await.as_deref(),
        Ok([Ok(_)])
    ));
    assert!(!matches!(
        store.round_trip(&upper).await.as_deref(),
        Ok([Ok(_)])
    ));
    leaves.failed_over.store(true, Ordering::SeqCst);
    let counted = wait_until(EVERY, async || {
        waiter.tick();
        store.reconnects() > 0
    })
    .await;
    assert!(counted);
    assert!(store.recovery_noted());
    // Move all slots onto `stays` and trigger reload via a redirect to `live`; `leaves` never serves again.
    stays.keeps_table.store(false, Ordering::SeqCst);
    leaves.keeps_table.store(false, Ordering::SeqCst);
    stays.self_moved.store(true, Ordering::SeqCst);
    let forgotten = wait_until(EVERY, async || {
        let _ = store.round_trip(&lower).await;
        stays.self_moved.store(false, Ordering::SeqCst);
        !store.recovery_noted()
    })
    .await;
    for fake in fakes {
        fake.stop().await;
    }
    assert!(forgotten, "removed shard stayed noted in recovery");
}

fn exists_of_the_dead_half() -> Command {
    Command::Exists {
        key: key_where(|slot| slot > LAST_LIVE_SLOT),
    }
}

/// `#564`: a `MULTI`/`EXEC` returning `CLUSTERDOWN` while another shard is already queued in `Recovery` still records
/// the `CLUSTERDOWN` shard for probing and recovers once it answers again.
#[rstest]
#[tokio::test]
async fn clusterdown_while_another_node_is_waiting_still_probes_the_shard() {
    let first = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let second = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let (live, dead) = (
        first.local_addr().unwrap().port(),
        second.local_addr().unwrap().port(),
    );
    let make = || {
        Arc::new(Node {
            live,
            dead,
            refusal: "CLUSTERDOWN",
            failed_over: AtomicBool::new(false),
            keeps_table: AtomicBool::new(true),
            asks_away: AtomicBool::new(false),
            self_moved: AtomicBool::new(false),
            refused: AtomicUsize::new(0),
            received: Mutex::default(),
        })
    };
    let (one, two) = (make(), make());
    let fakes = [
        Served::start(first, Arc::clone(&one)),
        Served::start(second, Arc::clone(&two)),
    ];
    let waiter = Arc::new(ManualWaiter::new());
    let hand = RetryWaiter(Arc::new(Paced(Arc::clone(&waiter))));
    let store = cluster_store_waiting(live, "1m", Some(hand)).await;
    let lower_key = key_where(|slot| slot <= LAST_LIVE_SLOT);
    let upper_key = key_where(|slot| slot > LAST_LIVE_SLOT);
    let upper_tx = [
        Command::Exists {
            key: upper_key.clone(),
        },
        Command::Members {
            key: upper_key.clone(),
            ids: vec!["alice".to_owned()],
        },
    ];
    // First fail a lookup on the lower shard, each node sending it on to `dead`, so `Recovery` is non-idle.
    one.asks_away.store(true, Ordering::SeqCst);
    two.asks_away.store(true, Ordering::SeqCst);
    let _ = store
        .round_trip(&[Command::Exists { key: lower_key }])
        .await;
    assert!(store.recovery_noted(), "nothing is waiting for a reconnect");
    one.asks_away.store(false, Ordering::SeqCst);
    two.asks_away.store(false, Ordering::SeqCst);
    // Now send `MULTI`/`EXEC` to the upper shard, which returns `CLUSTERDOWN` while `Recovery` is non-idle.
    let _ = store.round_trip(&upper_tx).await;
    let before_probe = two.received.lock().len();
    // Flip `two` to healthy and verify the upper slot itself is probed and increments `reconnects`.
    two.failed_over.store(true, Ordering::SeqCst);
    let recovered = wait_until(EVERY, async || {
        waiter.tick();
        store.reconnects() > 0
            && two.received.lock().len() > before_probe
            && two
                .received
                .lock()
                .iter()
                .skip(before_probe)
                .any(|cmd| cmd.contains(&upper_key))
    })
    .await;
    for fake in fakes {
        fake.stop().await;
    }
    assert!(recovered);
}

/// Two nodes with half the slots each, both serving theirs, and a store over them whose pauses end by hand.
struct Pair {
    one: Arc<Node>,
    two: Arc<Node>,
    fakes: [Served; 2],
    waiter: Arc<ManualWaiter>,
    store: Arc<ValkeyStore>,
}

/// `refusal` is that of [`Node::refusal`], for a node whose `failed_over` a row takes back.
async fn pair(refusal: &'static str) -> Pair {
    let first = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let second = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let (live, dead) = (
        first.local_addr().unwrap().port(),
        second.local_addr().unwrap().port(),
    );
    let make = || {
        Arc::new(Node {
            live,
            dead,
            refusal,
            failed_over: AtomicBool::new(true),
            keeps_table: AtomicBool::new(true),
            asks_away: AtomicBool::new(false),
            self_moved: AtomicBool::new(false),
            refused: AtomicUsize::new(0),
            received: Mutex::default(),
        })
    };
    let (one, two) = (make(), make());
    let fakes = [
        Served::start(first, Arc::clone(&one)),
        Served::start(second, Arc::clone(&two)),
    ];
    let waiter = Arc::new(ManualWaiter::new());
    let hand = RetryWaiter(Arc::new(Paced(Arc::clone(&waiter))));
    let store = cluster_store_waiting(live, "1m", Some(hand)).await;
    Pair {
        one,
        two,
        fakes,
        waiter,
        store,
    }
}

/// Redirects one lookup of the lower half, which makes the store read the slots again.
async fn redirected_once(store: &ValkeyStore, node: &Node) {
    let lower = [Command::Exists {
        key: key_where(|slot| slot <= LAST_LIVE_SLOT),
    }];
    node.self_moved.store(true, Ordering::SeqCst);
    let _ = store.round_trip(&lower).await;
    node.self_moved.store(false, Ordering::SeqCst);
}

/// A primary that takes no connection is classed `refused`, so the ungated start check tries again and reports the
/// recovery once the primary is back.
#[rstest]
#[tokio::test]
async fn the_check_of_a_refused_primary_is_retried_until_it_is_back() {
    let Pair {
        two,
        fakes: [first, second],
        waiter,
        store,
        ..
    } = pair("CLUSTERDOWN").await;
    let key = key_where(|slot| slot > LAST_LIVE_SLOT);
    store.declare(&ProbePlan {
        keys: vec![key],
        ..ProbePlan::default()
    });
    assert_eq!(store.probe().await, Check::Passed);
    second.stop().await;
    let refused = wait_until(EVERY, async || {
        store.probe().await == Check::Failed(Class::Refused, "")
    })
    .await;
    assert!(refused, "a refused primary is not classed refused");
    let paused = waiter.waits();
    let ended = AtomicBool::new(false);
    let paced = Paced(Arc::clone(&waiter));
    let check = async {
        let verdict = run_bounded(store.as_ref(), Duration::from_hours(1), false, &paced).await;
        ended.store(true, Ordering::SeqCst);
        verdict
    };
    let back = async {
        assert!(wait_until(EVERY, async || waiter.waits() > paused).await);
        let listener = TcpListener::bind(("127.0.0.1", two.dead)).await.unwrap();
        let second = Served::start(listener, Arc::clone(&two));
        let done = wait_until(EVERY, async || {
            waiter.tick();
            ended.load(Ordering::SeqCst)
        })
        .await;
        (second, done)
    };
    let (verdict, (second, done)) = within_test_timeout("the check to be retried", async {
        tokio::join!(check, back)
    })
    .await
    .unwrap();
    first.stop().await;
    second.stop().await;
    assert!(done);
    assert_eq!(verdict.check, Check::Passed);
    assert!(verdict.attempts > 1, "{verdict:?}");
}

/// An address that the slots no longer name gives its id up, and gets a new one when it is named again.
#[rstest]
#[tokio::test]
async fn a_node_id_is_dropped_with_its_address_and_never_given_again() {
    let Pair {
        one,
        two,
        fakes,
        store,
        ..
    } = pair("CLUSTERDOWN").await;
    let mut seen = vec![store.node_ids()];
    for (keeps, want) in [(false, (1, 2)), (true, (2, 3))] {
        one.keeps_table.store(keeps, Ordering::SeqCst);
        two.keeps_table.store(keeps, Ordering::SeqCst);
        let read = wait_until(EVERY, async || {
            redirected_once(&store, &one).await;
            store.node_ids() == want
        })
        .await;
        assert!(read, "{:?}", store.node_ids());
        seen.push(store.node_ids());
    }
    for fake in fakes {
        fake.stop().await;
    }
    assert_eq!(seen, [(2, 2), (1, 2), (2, 3)]);
}

/// A node noted because its transaction found no primary is named as the slot table names it, so the read of the slots
/// that a reconnect makes keeps its count: noted again, it is held back and asked a second time before it is counted.
#[rstest]
#[tokio::test]
async fn a_node_noted_by_a_transaction_keeps_its_count_over_a_slot_read() {
    let Pair {
        two,
        fakes,
        waiter,
        store,
        ..
    } = pair("EXEC").await;
    let upper_key = key_where(|slot| slot > LAST_LIVE_SLOT);
    let upper_tx = [
        Command::Exists {
            key: upper_key.clone(),
        },
        Command::Members {
            key: upper_key.clone(),
            ids: vec!["alice".to_owned()],
        },
    ];
    two.failed_over.store(false, Ordering::SeqCst);
    // the probe is a command on its own, on a key beside the looked up one
    let probes = || {
        two.received
            .lock()
            .iter()
            .filter(|command| command.contains(&format!("{upper_key}{{")))
            .count()
    };
    let mut asked = Vec::new();
    for counted in 1..=2 {
        let before = probes();
        let _ = store.round_trip(&upper_tx).await;
        let done = wait_until(EVERY, async || {
            waiter.tick();
            store.reconnects() >= counted
        })
        .await;
        assert!(done, "reconnect {counted} was not counted");
        asked.push(probes().saturating_sub(before));
    }
    for fake in fakes {
        fake.stop().await;
    }
    assert_eq!(asked, [1, 2], "the slot read forgot the count of the node");
}
