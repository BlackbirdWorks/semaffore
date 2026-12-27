//! What a lookup call does with the replies of a server (semaphore `TestProvider_ErrorRepliesAreNeverAnAnswer` and
//! the shape rows of `TestContainsFailures`), against a scripted server that speaks just enough RESP: an error
//! reply fails its own lookups only, never as an answer; a reply of a shape its command does not return fails the
//! whole call.
#![cfg(test)]

use semaffore_testhelpers::NoSpan;
use std::collections::VecDeque;
use std::collections::{BTreeMap, HashSet};
use std::sync::atomic::{AtomicI64, AtomicUsize, Ordering};
use std::sync::{Arc, Mutex, PoisonError};
use std::time::Duration;

use semaffore_config::Connection;
use semaffore_core::{
    Attr, Awaited, Command, Component, Due, FlushSettings, Flusher, MetaRead, OnExhausted, Parent,
    Reply, SegmentSetup, Segments, ServerStart, Settlement, Span, SpanEnd, SpanKind, Store,
    StoreError, SystemTicker, Trace, Tracer, UsageError, UsageLedger, UsageRecord, UsageSink,
};
use semaffore_rules::SegmentStatus;
use semaffore_rules::{SegmentLookup, SegmentState};
use semaffore_testhelpers::{ManualWaiter, watch_pass};
use semaffore_testhelpers::{capture_logs, install_logs, wait_until};
use semaffore_valkey::{GlideOptions, ValkeyStore, ValkeyValue, slot_of};
use semaffore_valkey::{Layout, Retention, ValkeyUsageSink};
use semaffore_valkey::{MAX_SCAN_PAGES, Scan, Step};
use tokio::io::{AsyncReadExt, AsyncWriteExt};
use tokio::net::{TcpListener, TcpStream};

const WRONG_TYPE: &str = "-WRONGTYPE Operation against a key holding the wrong kind of value\r\n";

/// What the scripted server answers instead of the usual reply.
#[derive(Clone, Default)]
struct Script {
    /// The reply to a lookup command that runs alone, or the item of `EXEC` for it.
    element: Option<String>,
    /// The reply when a lookup command is queued in `MULTI` (the server then aborts the transaction at `EXEC`).
    queued: Option<String>,
    /// The reply to `EXEC` itself.
    exec: Option<String>,
    /// When set, `element` is the reply only of the lookups whose key holds this text.
    only_key: Option<&'static str>,
    /// The reply to `CLUSTER SLOTS` of a fake that is one node of several.
    slots: Option<String>,
    /// Set to a count of `EXEC`s: the first is answered by `exec`, no later one gets an answer.
    held_exec: Option<Arc<AtomicUsize>>,
    /// The keys of the lookups that arrived outside `MULTI`, in the order of arrival.
    looked_up: Arc<Mutex<Vec<String>>>,
    /// The node never answers a lookup, nor anything that comes after it on that connection.
    mute: bool,
    /// The node never answers the write of the usage retentions note, nor anything after it on that connection.
    mute_note: bool,
    /// How many times the usage retentions note was written.
    notes: Arc<AtomicUsize>,
    /// The connection is closed at `EXEC`: the answer of the transaction is lost.
    drop_at_exec: bool,
    /// The reply to `GET`.
    get: Option<String>,
    /// How many `GET`s arrived.
    gets: Arc<AtomicUsize>,
    /// The reply to `SSCAN`, as bytes: a member need not be UTF-8.
    scan: Option<Vec<u8>>,
    /// How many `SSCAN`s arrived.
    scans: Arc<AtomicUsize>,
    /// The replies to the next `SSCAN`s and `CLIENT ID`s, one each, before `scan` and the usual answer.
    pages: Queue,
    ids: Queue,
    /// The replies of `INFO server`, in order.
    runs: Queue,
    /// What `CLUSTER SLOTS` answers once two `SSCAN`s have arrived.
    slots_after: Option<String>,
    /// The command of this name is refused when it is queued in `MULTI`.
    refused_queued: Option<&'static str>,
    /// The cursors the `SSCAN`s asked.
    cursors: Arc<Mutex<Vec<String>>>,
    /// The reply to the command of this name, as bytes.
    raw: Option<(&'static str, Vec<u8>)>,
}

type Shared = Arc<Mutex<Script>>;

type Queue = Arc<Mutex<VecDeque<String>>>;

fn next_of(queue: &Queue) -> Option<String> {
    queue
        .lock()
        .unwrap_or_else(PoisonError::into_inner)
        .pop_front()
}

struct Fake {
    port: u16,
    script: Shared,
    task: tokio::task::JoinHandle<()>,
}

impl Drop for Fake {
    fn drop(&mut self) {
        self.task.abort();
    }
}

impl Fake {
    async fn start() -> Self {
        Self::start_as(false).await
    }

    /// With `cluster` the fake says it is one node of a cluster that owns every slot.
    async fn start_as(cluster: bool) -> Self {
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let port = listener.local_addr().unwrap().port();
        let script = Shared::default();
        let shared = Arc::clone(&script);
        let task = tokio::spawn(async move {
            while let Ok((socket, _)) = listener.accept().await {
                tokio::spawn(serve(socket, Arc::clone(&shared), cluster.then_some(port)));
            }
        });
        Self { port, script, task }
    }

    fn set(&self, script: Script) {
        *self.script.lock().unwrap_or_else(PoisonError::into_inner) = script;
    }
}

/// One command as words, `None` when the bytes are not yet a whole command.
fn parse(buffer: &[u8]) -> Option<(Vec<String>, usize)> {
    let text = std::str::from_utf8(buffer).ok()?;
    let mut lines = text.split("\r\n");
    let count: usize = lines.next()?.strip_prefix('*')?.parse().ok()?;
    let mut used = text.find("\r\n")?.checked_add(2)?;
    let mut words = Vec::new();
    for _ in 0..count {
        let header = lines.next()?;
        let len: usize = header.strip_prefix('$')?.parse().ok()?;
        used = used.checked_add(header.len())?.checked_add(2)?;
        let word = lines.next()?;
        if word.len() != len {
            return None;
        }
        used = used.checked_add(len)?.checked_add(2)?;
        // the payload is whole only with its terminator
        if used > buffer.len() {
            return None;
        }
        words.push(word.to_owned());
    }
    Some((words, used))
}

fn usual(words: &[String]) -> String {
    match words.first().map(|w| w.to_ascii_uppercase()).as_deref() {
        Some("SMISMEMBER") => {
            let flags: String = words
                .iter()
                .skip(2)
                .map(|id| if id == "alice" { ":1\r\n" } else { ":0\r\n" })
                .collect();
            format!("*{}\r\n{flags}", words.len().saturating_sub(2))
        }
        Some("EXISTS") => {
            let there = !words.get(1).is_some_and(|key| key.contains("absent"));
            format!(":{}\r\n", u8::from(there))
        }
        _ => "+OK\r\n".to_owned(),
    }
}

/// A command arrives in `MULTI`: queued, or refused with `refusal` (the server then aborts at `EXEC`).
fn queue(
    items: &mut Vec<Vec<String>>,
    words: Vec<String>,
    refusal: Option<&String>,
    aborted: &mut bool,
) -> String {
    let Some(raw) = refusal else {
        items.push(words);
        return "+QUEUED\r\n".to_owned();
    };
    *aborted = true;
    raw.clone()
}

fn is_lookup(words: &[String]) -> bool {
    matches!(
        words.first().map(|w| w.to_ascii_uppercase()).as_deref(),
        Some("SMISMEMBER" | "EXISTS")
    )
}

/// The connection is made in the background: the rows start once the server has answered.
async fn connected(store: Arc<ValkeyStore>) -> Arc<ValkeyStore> {
    assert!(
        store
            .wait_up(semaffore_testhelpers::scaled(Duration::from_secs(60)))
            .await,
        "the fake server never answered"
    );
    store
}

/// `CLUSTER SLOTS` of a cluster of one node that owns all the slots.
fn slots_of(port: u16) -> String {
    format!(
        "*1\r\n*3\r\n:0\r\n:16383\r\n*4\r\n$9\r\n127.0.0.1\r\n:{port}\r\n$40\r\n{}\r\n*0\r\n",
        "0".repeat(40)
    )
}

/// Is the reply of `script` meant for this command?
fn scripted(script: &Script, words: &[String]) -> bool {
    script
        .only_key
        .is_none_or(|part| words.get(1).is_some_and(|key| key.contains(part)))
}

/// What the rows of a lost answer make of a command.
enum LostAnswer {
    Close,
    Reply(Vec<u8>),
}

/// The reply a row put in line for this `SSCAN` or `CLIENT ID`; the cursor of an `SSCAN` is noted.
fn queued_reply(script: &Script, name: &str, words: &[String]) -> Option<LostAnswer> {
    let reply = match name {
        "SSCAN" => {
            script
                .cursors
                .lock()
                .unwrap_or_else(PoisonError::into_inner)
                .extend(words.get(2).cloned());
            next_of(&script.pages)
        }
        "CLIENT" if words.get(1).is_some_and(|word| word == "ID") => next_of(&script.ids),
        "INFO" if words.get(1).is_some_and(|word| word == "server") => next_of(&script.runs),
        _ => None,
    };
    reply.map(|raw| LostAnswer::Reply(raw.into_bytes()))
}

fn lost_answer_reply(script: &Script, name: &str) -> Option<LostAnswer> {
    if script.drop_at_exec && name == "EXEC" {
        return Some(LostAnswer::Close);
    }
    if let Some((command, raw)) = &script.raw
        && *command == name
    {
        return Some(LostAnswer::Reply(raw.clone()));
    }
    if name == "SSCAN" {
        script.scans.fetch_add(1, Ordering::SeqCst);
        return script.scan.clone().map(LostAnswer::Reply);
    }
    if name != "GET" {
        return None;
    }
    script.gets.fetch_add(1, Ordering::SeqCst);
    script
        .get
        .clone()
        .map(|raw| LostAnswer::Reply(raw.into_bytes()))
}

/// The reply of one command of a transaction, at `EXEC`.
fn in_transaction(script: &Script, words: &[String]) -> String {
    let name = words
        .first()
        .map_or_else(String::new, |word| word.to_ascii_uppercase());
    if let Some(LostAnswer::Reply(raw)) = queued_reply(script, &name, words) {
        return String::from_utf8_lossy(&raw).into_owned();
    }
    if name == "INFO" {
        return "$10\r\n# Server\r\n\r\n".to_owned();
    }
    match &script.element {
        Some(raw) if is_lookup(words) && scripted(script, words) => raw.clone(),
        Some(_) | None => usual(words),
    }
}

/// Keeps the key of a lookup that arrived outside `MULTI`.
fn note_lookup(script: &Script, queued: Option<&Vec<Vec<String>>>, words: &[String]) {
    if queued.is_none() && is_lookup(words) {
        script
            .looked_up
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
            .extend(words.get(1).cloned());
    }
}

/// What `CLUSTER SLOTS` answers: the slots of the row, else one node at `port`.
fn cluster_slots(script: &Script, port: Option<u16>) -> String {
    let handed_over = script
        .cursors
        .lock()
        .unwrap_or_else(PoisonError::into_inner)
        .len()
        >= 2;
    let after = script.slots_after.as_ref().filter(|_| handed_over);
    after
        .or(script.slots.as_ref())
        .cloned()
        .unwrap_or_else(|| port.map_or_else(String::new, slots_of))
}

/// The answer to the handshake of a connection.
fn hello(cluster: bool) -> String {
    let mode = if cluster {
        "$7\r\ncluster"
    } else {
        "$10\r\nstandalone"
    };
    format!(
        "%7\r\n$6\r\nserver\r\n$6\r\nvalkey\r\n$7\r\nversion\r\n$5\r\n9.0.0\r\n$5\r\nproto\r\n:3\r\n$2\r\nid\r\n:1\r\n$4\r\nmode\r\n{mode}\r\n$4\r\nrole\r\n$6\r\nmaster\r\n$7\r\nmodules\r\n*0\r\n"
    )
}

/// The refusal of a command that is queued in `MULTI`, if the row has one for it.
fn refused_when_queued(script: &Script, name: &str, lookup: bool) -> Option<String> {
    if script.refused_queued == Some(name) {
        return Some(format!(
            "-NOPERM no permissions to run the '{name}' command\r\n"
        ));
    }
    script.queued.clone().filter(|_| lookup)
}

async fn serve(mut socket: TcpStream, shared: Shared, cluster: Option<u16>) {
    let mut pending = Vec::new();
    let mut queued: Option<Vec<Vec<String>>> = None;
    let mut aborted = false;
    let mut silent = false;
    let mut chunk = [0_u8; 4096];
    loop {
        let Ok(n) = socket.read(&mut chunk).await else {
            return;
        };
        if n == 0 {
            return;
        }
        pending.extend_from_slice(chunk.get(..n).unwrap_or_default());
        while let Some((words, used)) = parse(&pending) {
            pending.drain(..used);
            let script = shared
                .lock()
                .unwrap_or_else(PoisonError::into_inner)
                .clone();
            let name = words
                .first()
                .map_or_else(String::new, |w| w.to_ascii_uppercase());
            if name == "SET" && words.get(1).is_some_and(|key| key.ends_with(":retention")) {
                script.notes.fetch_add(1, Ordering::SeqCst);
                silent |= script.mute_note;
            }
            // inside a transaction the line is taken when it runs
            let lined = queued
                .is_none()
                .then(|| queued_reply(&script, &name, &words))
                .flatten();
            match lined.or_else(|| lost_answer_reply(&script, &name)) {
                Some(LostAnswer::Close) => return,
                Some(LostAnswer::Reply(raw)) => {
                    if socket.write_all(&raw).await.is_err() {
                        return;
                    }
                    continue;
                }
                None => {}
            }
            note_lookup(&script, queued.as_ref(), &words);
            silent |= script.mute && (name == "MULTI" || is_lookup(&words));
            if silent {
                continue;
            }
            let reply = match name.as_str() {
                "CLUSTER" if cluster.is_some() => cluster_slots(&script, cluster),
                "HELLO" => hello(cluster.is_some()),
                "INFO" if queued.is_none() => {
                    "$28\r\n# Replication\r\nrole:master\r\n\r\n".to_owned()
                }
                "PING" => "+PONG\r\n".to_owned(),
                "MULTI" => {
                    queued = Some(Vec::new());
                    aborted = false;
                    "+OK\r\n".to_owned()
                }
                "EXEC"
                    if script
                        .held_exec
                        .as_ref()
                        .is_some_and(|execs| execs.fetch_add(1, Ordering::SeqCst) > 0) =>
                {
                    silent = true;
                    continue;
                }
                "EXEC" => {
                    let items = queued.take().unwrap_or_default();
                    if let Some(raw) = script.exec {
                        raw
                    } else if aborted {
                        "-EXECABORT Transaction discarded because of previous errors.\r\n"
                            .to_owned()
                    } else {
                        let body: String =
                            items.iter().map(|w| in_transaction(&script, w)).collect();
                        format!("*{}\r\n{body}", items.len())
                    }
                }
                _ => match (&mut queued, is_lookup(&words)) {
                    (Some(items), lookup) => {
                        let refusal = refused_when_queued(&script, &name, lookup);
                        queue(items, words, refusal.as_ref(), &mut aborted)
                    }
                    (None, true) if scripted(&script, &words) => {
                        script.element.unwrap_or_else(|| usual(&words))
                    }
                    (None, true) | (_, false) => usual(&words),
                },
            };
            if socket.write_all(reply.as_bytes()).await.is_err() {
                return;
            }
        }
    }
}

/// The lookup, connect and request timeouts of every store here: far above what a loaded machine needs, so the outcome
/// of a lookup comes from the reply of the server, never from a clock. A minute is the largest `io` accepted.
const TIMEOUTS: &str = "lookupTimeout: 1m, timeouts: {connect: 1m, io: 1m}";

/// For the rows with a node that never answers, where the lookup timeout is what ends the wait: still far above what a
/// loaded machine needs to answer the other node, and below `io`, so the client library waits longer than the lookup.
const SILENT_TIMEOUTS: &str = "lookupTimeout: 10s, timeouts: {connect: 1m, io: 1m}";

async fn store(port: u16, extra: &str) -> Arc<ValkeyStore> {
    store_at(&[port], extra).await
}

async fn store_at(ports: &[u16], extra: &str) -> Arc<ValkeyStore> {
    store_at_with(ports, TIMEOUTS, extra, &GlideOptions::default()).await
}

async fn store_at_with(
    ports: &[u16],
    timeouts: &str,
    extra: &str,
    options: &GlideOptions,
) -> Arc<ValkeyStore> {
    // the one subscriber of the binary is installed before any store, ahead of the logger of the Valkey client
    install_logs();
    let addresses = ports
        .iter()
        .map(|port| format!("\"127.0.0.1:{port}\""))
        .collect::<Vec<_>>()
        .join(", ");
    let yaml = format!(
        "version: 2\nconnections:\n  v: {{type: valkey, addresses: [{addresses}], {timeouts}{extra}}}\n  fs: {{type: file, path: flags}}\nflags: {{sources: [{{connection: fs, key: a.json}}]}}\n"
    );
    let bootstrap = semaffore_testhelpers::bootstrap(&yaml).unwrap();
    let Some(Connection::Valkey(conn)) = bootstrap.connections.get("v") else {
        panic!("no valkey connection");
    };
    Arc::new(
        ValkeyStore::connect_with("v", conn, options, &|_| None)
            .await
            .unwrap(),
    )
}

async fn store_in_cluster(port: u16, extra: &str) -> Arc<ValkeyStore> {
    store_in_cluster_with(port, TIMEOUTS, extra).await
}

async fn store_in_cluster_with(port: u16, timeouts: &str, extra: &str) -> Arc<ValkeyStore> {
    let options = GlideOptions {
        cluster: true,
        ..GlideOptions::default()
    };
    store_in_cluster_of(port, timeouts, extra, &options).await
}

async fn store_in_cluster_of(
    port: u16,
    timeouts: &str,
    extra: &str,
    options: &GlideOptions,
) -> Arc<ValkeyStore> {
    install_logs();
    let yaml = format!(
        "version: 2\nconnections:\n  v: {{type: valkey, addresses: [\"127.0.0.1:{port}\"], {timeouts}{extra}}}\n  fs: {{type: file, path: flags}}\nflags: {{sources: [{{connection: fs, key: a.json}}]}}\n"
    );
    let bootstrap = semaffore_testhelpers::bootstrap(&yaml).unwrap();
    let Some(Connection::Valkey(conn)) = bootstrap.connections.get("v") else {
        panic!("no valkey connection");
    };
    Arc::new(
        ValkeyStore::connect_with("v", conn, options, &|_| None)
            .await
            .unwrap(),
    )
}

fn segments(store: Arc<ValkeyStore>) -> Segments {
    let mut stores: BTreeMap<String, Arc<dyn Store>> = BTreeMap::new();
    stores.insert("v".to_owned(), store);
    let setup = SegmentSetup {
        states: semaffore_core::ConnStates::default(),
        call: semaffore_core::CallBound::default(),
        stores,
        prefixes: BTreeMap::new(),
        clock: Arc::new(SystemTicker::start()),
        lru: None,
        max_id: 0,
        normalize: semaffore_core::Normalize::None,
    };
    let yaml = "segments:
  - {name: beta, connection: v, mode: lookup, onError: unknown}
  - {name: flags, connection: v, mode: lookup, layout: keys, onError: unknown}
  - {name: gamma, connection: v, mode: lookup, onError: unknown}
";
    setup.build(
        &semaffore_testhelpers::segments_document(&semaffore_testhelpers::segments_file(yaml))
            .unwrap()
            .segments,
    )
}

type Seen = Vec<((&'static str, &'static str), (SegmentState, bool))>;

async fn ask(segments: &Segments, wanted: &[(&'static str, &'static str)]) -> (Seen, bool) {
    let got = segments.prefetch_traced(wanted, &Trace::off()).await;
    let seen = wanted
        .iter()
        .map(|&(name, id)| {
            let subject = serde_json::Value::String(id.to_owned());
            (
                (name, id),
                (
                    got.state(name, Some(&subject)),
                    got.answer(name, Some(&subject)).status == SegmentStatus::StoreError,
                ),
            )
        })
        .collect();
    (seen, got.tally().failed)
}

fn all(wanted: &[(&'static str, &'static str)], state: (SegmentState, bool)) -> Seen {
    wanted.iter().map(|&key| (key, state)).collect()
}

/// Go `TestProvider_ErrorRepliesAreNeverAnAnswer`: each of the seven error replies, as the reply of a command alone,
/// of a command queued in a transaction, and of `EXEC`; no lookup is answered, and the next call reads the store again.
/// A command split by a TCP read is whole only with the terminator of its last payload.
#[test]
fn a_command_is_whole_only_with_its_last_terminator() {
    let whole = b"*1\r\n$4\r\nPING\r\n";
    let rows: [(&[u8], Option<usize>); 5] = [
        (b"*1\r\n$4\r\nPING", None),
        (b"*1\r\n$4\r\nPING\r", None),
        (b"*1\r\n$4\r\nPI", None),
        (whole, Some(whole.len())),
        (b"*1\r\n$4\r\nPING\r\n*1\r\n", Some(whole.len())),
    ];
    for (bytes, used) in rows {
        assert_eq!(parse(bytes).map(|(_, used)| used), used, "{bytes:?}");
    }
}

/// Go `isDenied`: a server that does not know a command or a subcommand refuses it as much as an ACL does, so the
/// check of the store fails for good; another error reply is no refusal.
#[tokio::test]
async fn the_check_reads_an_unknown_command_or_subcommand_as_denied() {
    let denied = semaffore_core::Check::Failed(semaffore_core::Class::Permission, "SMISMEMBER");
    let rows = [
        (
            "-ERR unknown subcommand 'SMISMEMBER'. Try HELP.\r\n",
            denied,
        ),
        ("-ERR unknown command 'SMISMEMBER'\r\n", denied),
        (
            "-ERR something broke\r\n",
            semaffore_core::Check::Failed(semaffore_core::Class::Other, ""),
        ),
    ];
    for (reply, want) in rows {
        let fake = Fake::start().await;
        let store = connected(store(fake.port, ", atomic: false").await).await;
        store.declare(&semaffore_core::ProbePlan::of(&[
            semaffore_core::ProbeSegment {
                name: "beta".to_owned(),
                snapshot: false,
                layout: semaffore_config::Layout::Set,
                missing: semaffore_config::MissingKey::NotMember,
                key: "seg:beta".to_owned(),
                version_key: None,
                meta_key: None,
            },
        ]));
        fake.set(Script {
            raw: Some(("SMISMEMBER", reply.as_bytes().to_vec())),
            ..Script::default()
        });
        assert_eq!(store.probe().await, want, "{reply}");
    }
}

#[tokio::test]
async fn an_error_reply_is_never_an_answer() {
    let replies = [
        ("ERR", "-ERR something broke\r\n"),
        (
            "LOADING",
            "-LOADING Valkey is loading the dataset in memory\r\n",
        ),
        (
            "READONLY",
            "-READONLY You can't write against a read only replica.\r\n",
        ),
        ("MOVED", "-MOVED 3999 127.0.0.1:6381\r\n"),
        ("CLUSTERDOWN", "-CLUSTERDOWN The cluster is down\r\n"),
        ("NOAUTH", "-NOAUTH Authentication required.\r\n"),
        ("WRONGTYPE", WRONG_TYPE),
    ];
    let wanted = [("beta", "alice"), ("beta", "nobody")];
    for (kind, raw) in replies {
        for (place, extra) in [
            ("command alone", ", atomic: false"),
            ("command queued in a transaction", ", atomic: true"),
            ("EXEC", ", atomic: true"),
        ] {
            let fake = Fake::start().await;
            let segments = segments(connected(store(fake.port, extra).await).await);
            let raw = raw.to_owned();
            fake.set(match place {
                "command alone" => Script {
                    element: Some(raw),
                    ..Script::default()
                },
                "EXEC" => Script {
                    exec: Some(raw),
                    ..Script::default()
                },
                _ => Script {
                    queued: Some(raw),
                    ..Script::default()
                },
            });
            let (seen, failed) = ask(&segments, &wanted).await;
            assert_eq!(
                seen,
                all(&wanted, (SegmentState::Unknown, true)),
                "{kind}/{place}"
            );
            assert!(failed, "{kind}/{place}: the tally");
            fake.set(Script::default());
            let (seen, failed) = ask(&segments, &wanted).await;
            assert_eq!(
                seen,
                vec![
                    (("beta", "alice"), (SegmentState::Member, false)),
                    (("beta", "nobody"), (SegmentState::NotMember, false)),
                ],
                "{kind}/{place}: the next call reads the store again"
            );
            assert!(!failed, "{kind}/{place}: healed tally");
        }
    }
}

/// Go `TestContainsFailures`, the shape rows: a reply that is no reply of its command means the stream cannot be
/// trusted, so every lookup of the call fails, also the ones whose own reply was well formed. Go's row "a list with a
/// value that is not 0 or 1" has no row here: GLIDE turns every integer of an `SMISMEMBER` reply into a boolean before
/// the relay sees it, so the value 7 cannot be told from 1 (the count of an `EXISTS` reaches the relay as it is).
#[tokio::test]
async fn a_reply_of_the_wrong_shape_fails_the_whole_call() {
    struct Row {
        name: &'static str,
        element: &'static str,
        wanted: &'static [(&'static str, &'static str)],
    }
    let rows = [
        Row {
            name: "a reply of the wrong type",
            element: "+OK\r\n",
            wanted: &[("beta", "alice"), ("flags", "alice")],
        },
        Row {
            name: "a count that is not 0 or 1",
            element: ":7\r\n",
            wanted: &[("flags", "alice")],
        },
        Row {
            name: "a list of the wrong length",
            element: "*1\r\n:1\r\n",
            wanted: &[("beta", "alice"), ("beta", "carol")],
        },
        Row {
            name: "a stream that does not parse",
            element: "?garbage\r\n",
            wanted: &[("beta", "alice"), ("flags", "alice")],
        },
    ];
    for row in rows {
        for extra in [", atomic: false", ", atomic: true"] {
            let fake = Fake::start().await;
            let segments = segments(connected(store(fake.port, extra).await).await);
            fake.set(Script {
                element: Some(row.element.to_owned()),
                ..Script::default()
            });
            let (seen, failed) = ask(&segments, row.wanted).await;
            assert_eq!(
                seen,
                all(row.wanted, (SegmentState::Unknown, true)),
                "{} ({extra})",
                row.name
            );
            assert!(failed, "{} ({extra}): the tally", row.name);
        }
    }
}

/// Go `TestContainsFailures`, row "server down": nothing listens, so every lookup is unknown and failed.
#[tokio::test]
async fn a_server_that_is_down_fails_every_lookup() {
    let port = semaffore_testhelpers::free_port();
    let segments = segments(store(port, "").await);
    let wanted = [("beta", "alice"), ("flags", "alice")];
    let (seen, failed) = ask(&segments, &wanted).await;
    assert_eq!(seen, all(&wanted, (SegmentState::Unknown, true)));
    assert!(failed, "the tally");
}

/// Go `isMalformed` and `read`: a reply that is no reply of its command on the batch of one hash slot of a cluster
/// fails every lookup of the call, also the ones of the other slots that answered whole (a failed node fails only its
/// own). A stream that does not parse is not a row here: the GLIDE cluster client ends that connection and reports a
/// lost connection (`channel closed`), which cannot be told from a node that is down.
#[tokio::test]
async fn a_malformed_reply_on_one_cluster_group_fails_the_whole_call() {
    let wanted = [("beta", "alice"), ("gamma", "alice")];
    for extra in [", atomic: false", ", atomic: true"] {
        let fake = Fake::start_as(true).await;
        let segments = segments(connected(store_in_cluster(fake.port, extra).await).await);
        fake.set(Script {
            element: Some("+OK\r\n".to_owned()),
            only_key: Some("beta"),
            ..Script::default()
        });
        let (seen, failed) = ask(&segments, &wanted).await;
        assert_eq!(seen, all(&wanted, (SegmentState::Unknown, true)), "{extra}");
        assert!(failed, "{extra}: the tally");
        fake.set(Script::default());
        let (seen, failed) = ask(&segments, &wanted).await;
        assert_eq!(
            seen,
            all(&wanted, (SegmentState::Member, false)),
            "{extra}: the next call reads the store again"
        );
        assert!(!failed, "{extra}: healed tally");
    }
}

/// `CLUSTER SLOTS` of two nodes: the first owns the slots up to `end`, the second the rest.
fn split_slots(first: u16, second: u16, end: u16) -> String {
    let range = |from: u16, to: u16, port: u16, id: char| {
        format!(
            "*3\r\n:{from}\r\n:{to}\r\n*4\r\n$9\r\n127.0.0.1\r\n:{port}\r\n$40\r\n{}\r\n*0\r\n",
            id.to_string().repeat(40)
        )
    };
    format!(
        "*2\r\n{}{}",
        range(0, end, first, '0'),
        range(end.saturating_add(1), 16383, second, '1')
    )
}

/// A group that is never answered holds no other back: with more slot groups than may be in flight at once, every
/// other group and the plain one are still sent and answered inside the one `lookupTimeout`.
#[tokio::test]
async fn a_silent_group_does_not_keep_the_later_groups_from_being_sent() {
    let mut keys: Vec<String> = (0..20).map(|n| format!("checked-{n}")).collect();
    keys.sort_by_key(|key| slot_of(key));
    // the groups are sent in the order of their slots: the first one is alone on the node that never answers
    let end = slot_of(&keys[0]);
    assert!(slot_of(&keys[1]) > end, "the first slot holds one key");
    let plain = (0..1000)
        .map(|n| format!("plain-{n}"))
        .find(|key| slot_of(key) > end)
        .unwrap();
    let (silent, answering) = (Fake::start_as(true).await, Fake::start_as(true).await);
    let slots = Some(split_slots(silent.port, answering.port, end));
    silent.set(Script {
        slots: slots.clone(),
        mute: true,
        ..Script::default()
    });
    answering.set(Script {
        slots,
        ..Script::default()
    });
    let members = |key: &String| Command::Members {
        key: key.clone(),
        ids: vec!["alice".to_owned()],
    };
    let mut commands: Vec<Command> = keys
        .iter()
        .flat_map(|key| [Command::Exists { key: key.clone() }, members(key)])
        .collect();
    commands.push(members(&plain));
    // the silent group lasts the whole lookupTimeout
    let store = connected(store_in_cluster_with(answering.port, SILENT_TIMEOUTS, "").await).await;
    let got = store.round_trip(&commands).await.unwrap();
    let answered: Vec<bool> = got.iter().map(Result::is_ok).collect();
    let want: Vec<bool> = (0..commands.len()).map(|index| index >= 2).collect();
    assert_eq!(answered, want, "{got:?}");
    assert!(matches!(got.last(), Some(Ok(Reply::Flags(_)))), "{got:?}");
}

/// The `error.type` of each client span of the calls traced under it.
#[derive(Clone, Default)]
struct Classes(Arc<Mutex<Vec<String>>>);

impl Parent for Classes {
    fn child(&self, _: &str, _: SpanKind) -> Box<dyn Span> {
        Box::new(self.clone())
    }
}

impl Span for Classes {
    fn finish(&mut self, _: SpanEnd) {}

    fn trace(&self) -> Trace {
        Trace::on(Arc::new(self.clone()))
    }

    fn set(&mut self, key: &'static str, value: Attr) {
        if let (true, Attr::Str(class)) = (key == "error.type", value) {
            self.0
                .lock()
                .unwrap_or_else(PoisonError::into_inner)
                .push(class);
        }
    }

    fn fail(&mut self, _: &str) {}

    fn ok(&mut self) {}
}

/// The plain lookups of a node that never answers end with the lookup timeout; those of the other node are answered
/// (semaphore `DoMulti`: a reply or an error for each command), whatever `atomic` says.
#[tokio::test]
async fn a_silent_node_leaves_the_plain_lookups_of_the_other_node_answered() {
    let keys: Vec<String> = (0..40).map(|n| format!("plain-{n}")).collect();
    let end = 8191;
    let on_silent: Vec<bool> = keys.iter().map(|key| slot_of(key) <= end).collect();
    assert!(on_silent.contains(&true) && on_silent.contains(&false));
    let commands: Vec<Command> = keys
        .iter()
        .map(|key| Command::Members {
            key: key.clone(),
            ids: vec!["alice".to_owned()],
        })
        .collect();
    for atomic in [", atomic: true", ", atomic: false"] {
        let (silent, answering) = (Fake::start_as(true).await, Fake::start_as(true).await);
        let slots = Some(split_slots(silent.port, answering.port, end));
        silent.set(Script {
            slots: slots.clone(),
            mute: true,
            ..Script::default()
        });
        answering.set(Script {
            slots,
            ..Script::default()
        });
        let store =
            connected(store_in_cluster_with(answering.port, SILENT_TIMEOUTS, atomic).await).await;
        let classes = Classes::default();
        let trace = Trace::on(Arc::new(classes.clone()));
        let got = store.round_trip_traced(&commands, &trace).await.unwrap();
        let unanswered: Vec<bool> = got.iter().map(Result::is_err).collect();
        assert_eq!(unanswered, on_silent, "{atomic}: {got:?}");
        let classes = classes.0.lock().unwrap_or_else(PoisonError::into_inner);
        assert_eq!(*classes, ["timeout"], "{atomic}: a batch at its deadline");
    }
}

/// A dial refused with `NOPERM` is no refusal of a write: the counts stay owed and the retentions note stays due, and
/// the flush after the connection is made writes it once (semaphore `announceOnce` runs after a dial that succeeded).
#[tokio::test]
async fn a_dial_that_is_refused_leaves_the_note_and_the_counts_due() {
    // two seeds: with one, a `NOPERM` that names CLUSTER says the server is no cluster and the dial goes on
    let (fake, seed) = (Fake::start_as(true).await, Fake::start_as(true).await);
    let notes = Arc::new(AtomicUsize::new(0));
    let answering = |slots: String| Script {
        slots: Some(slots),
        notes: Arc::clone(&notes),
        ..Script::default()
    };
    let refusal = "-NOPERM this user has no permissions to run 'cluster|slots'\r\n";
    fake.set(answering(refusal.to_owned()));
    seed.set(answering(refusal.to_owned()));
    let store = store_at(&[fake.port, seed.port], "").await;
    let store = Arc::try_unwrap(store).ok().unwrap();
    let sink = ValkeyUsageSink::new(
        store,
        Layout::new("").unwrap(),
        Retention::default(),
        Box::new(|| 4_102_444_799),
        "row",
    );
    let records = [UsageRecord {
        flag_set: "s".to_owned(),
        flag: "a".to_owned(),
        count: 1,
        last_used: 4_102_444_799,
    }];
    let got = sink.export(&records, 0).await;
    assert_eq!(got, Err(UsageError::Unavailable), "refused at the dial");
    assert_eq!(notes.load(Ordering::SeqCst), 0, "refused at the dial");

    fake.set(answering(slots_of(fake.port)));
    seed.set(answering(slots_of(fake.port)));
    tokio::time::timeout(
        semaffore_testhelpers::scaled(Duration::from_secs(60)),
        async {
            while notes.load(Ordering::SeqCst) == 0 {
                // the reply to the flush itself is not the matter here: the fake does not answer it as a server does
                let _ = sink.export(&records, 0).await;
                tokio::task::yield_now().await;
            }
        },
    )
    .await
    .unwrap();
    let _ = sink.export(&records, 0).await;
    assert_eq!(notes.load(Ordering::SeqCst), 1, "once");
}

/// The clock of the usage sinks of the rows below.
const USAGE_NOW: i64 = 4_102_444_799;

/// A usage sink on the fake, whose clock the row moves.
async fn usage_sink(port: u16) -> (Arc<ValkeyUsageSink>, Arc<AtomicI64>) {
    let store = connected(store(port, "").await).await;
    let store = Arc::try_unwrap(store).ok().unwrap();
    let now = Arc::new(AtomicI64::new(USAGE_NOW));
    let clock = Arc::clone(&now);
    let sink = ValkeyUsageSink::new(
        store,
        Layout::new("").unwrap(),
        Retention::default(),
        Box::new(move || clock.load(Ordering::SeqCst)),
        "row",
    );
    (Arc::new(sink), now)
}

fn one_use() -> [UsageRecord; 1] {
    [UsageRecord {
        flag_set: "s".to_owned(),
        flag: "a".to_owned(),
        count: 1,
        last_used: USAGE_NOW,
    }]
}

/// A store that answers no transaction is not asked for the note either, which stays due: semaphore probes the store
/// first and stops there, so the try is not spent on an outage.
#[tokio::test]
async fn a_retentions_note_is_not_tried_while_the_store_does_not_answer() {
    let fake = Fake::start().await;
    let script = Script {
        drop_at_exec: true,
        ..Script::default()
    };
    fake.set(script.clone());
    let (sink, _) = usage_sink(fake.port).await;
    let got = sink.export(&one_use(), 0).await;
    assert!(got.is_err(), "the transaction has no answer: {got:?}");
    assert_eq!(script.notes.load(Ordering::SeqCst), 0, "during the outage");
    fake.set(Script {
        drop_at_exec: false,
        ..script.clone()
    });
    let noted = wait_until(
        Duration::from_millis(10),
        Duration::from_secs(60),
        async || {
            let _ = sink.export(&one_use(), 0).await;
            script.notes.load(Ordering::SeqCst) > 0
        },
    )
    .await;
    assert!(noted, "once the store answers");
    assert_eq!(script.notes.load(Ordering::SeqCst), 1);
}

/// The node of the retentions note never answers it, the node of the flag set is healthy. semaphore `announceOnce`: the
/// note is tried once for a connection, its failure told in one line and never retried; here no flush waits for it.
#[tokio::test]
async fn an_unanswered_retentions_note_is_tried_once_and_takes_no_time_from_a_flush() {
    struct Row {
        name: &'static str,
        timeouts: &'static str,
        /// The note runs out its time while the row runs.
        fails: bool,
    }
    let rows = [
        Row {
            name: "the note is still unanswered",
            timeouts: SILENT_TIMEOUTS,
            fails: false,
        },
        Row {
            name: "the note has failed",
            timeouts: "lookupTimeout: 1s, timeouts: {connect: 1m, io: 1s}",
            fails: true,
        },
    ];
    let note = slot_of("semaphore:usage:v1:retention");
    let end = 8191;
    let set = (0..1000)
        .map(|n| format!("set-{n}"))
        .find(|set| (slot_of(set) <= end) != (note <= end))
        .unwrap();
    for row in rows {
        let name = row.name;
        let (first, second) = (Fake::start_as(true).await, Fake::start_as(true).await);
        let slots = Some(split_slots(first.port, second.port, end));
        let (holds_note, healthy) = if note <= end {
            (first, second)
        } else {
            (second, first)
        };
        let script = Script {
            slots: slots.clone(),
            mute_note: true,
            ..Script::default()
        };
        holds_note.set(script.clone());
        healthy.set(Script {
            slots,
            ..Script::default()
        });
        let store = connected(store_in_cluster_with(healthy.port, row.timeouts, "").await).await;
        let log = capture_logs();
        let sink = ValkeyUsageSink::new(
            Arc::try_unwrap(store).ok().unwrap(),
            Layout::new("").unwrap(),
            Retention::default(),
            Box::new(|| USAGE_NOW),
            "row",
        );
        let records = [UsageRecord {
            flag_set: set.clone(),
            ..one_use()[0].clone()
        }];
        let flush = async || {
            for index in 0..3 {
                let guard = semaffore_testhelpers::scaled(Duration::from_secs(20));
                let got = tokio::time::timeout(guard, sink.export(&records, index)).await;
                assert_eq!(got, Ok(Ok(())), "{name}: chunk {index}");
            }
        };
        flush().await;
        let arrived = wait_until(
            Duration::from_millis(10),
            Duration::from_secs(60),
            async || script.notes.load(Ordering::SeqCst) > 0,
        )
        .await;
        assert!(arrived, "{name}");
        if row.fails {
            let told = wait_until(
                Duration::from_millis(10),
                Duration::from_secs(60),
                async || log.lines_with("cannot write its retentions note") > 0,
            )
            .await;
            assert!(told, "{name}: {}", log.text());
        }
        flush().await;
        assert_eq!(script.notes.load(Ordering::SeqCst), 1, "{name}");
        let lines = log.lines_with("cannot write its retentions note");
        assert_eq!(lines, usize::from(row.fails), "{name}");
    }
}

/// A relay whose only flush is the one at shutdown still sends its retentions note: that flush waits for it, within
/// `drainTimeout`. Here the node never answers it, so the wait ends when the write of it fails.
#[tokio::test]
async fn the_flush_at_shutdown_waits_for_the_retentions_note() {
    let fake = Fake::start().await;
    let script = Script {
        mute_note: true,
        ..Script::default()
    };
    fake.set(script.clone());
    let timeouts = "lookupTimeout: 1s, timeouts: {connect: 1m, io: 1s}";
    let store = store_at_with(&[fake.port], timeouts, "", &GlideOptions::default()).await;
    let store = connected(store).await;
    let log = capture_logs();
    let sink = ValkeyUsageSink::new(
        Arc::try_unwrap(store).ok().unwrap(),
        Layout::new("").unwrap(),
        Retention::default(),
        Box::new(|| USAGE_NOW),
        "row",
    );
    let ledger = Arc::new(UsageLedger::new());
    ledger
        .retain("s", std::iter::once("a"))
        .count("a", USAGE_NOW);
    let flusher = Flusher::new(
        "usage",
        Arc::clone(&ledger),
        Arc::new(sink),
        FlushSettings::default(),
    );
    let (_stop, stopped) = tokio::sync::watch::channel(true);
    flusher.run(&ManualWaiter::new(), stopped).await;
    assert_eq!(script.notes.load(Ordering::SeqCst), 1);
    assert_eq!(
        log.lines_with("cannot write its retentions note"),
        1,
        "{}",
        log.text()
    );
}

/// semaphore `resolve`: what the read of the delivery marker says about a transaction whose answer was lost. A refusal
/// by the access rules gives the attempt up as not applied; any other error keeps it open.
#[tokio::test]
async fn a_lost_transaction_is_settled_by_the_reply_to_the_marker_read() {
    struct Row {
        name: &'static str,
        reply: &'static str,
        later: i64,
        want: Settlement,
        open: usize,
    }
    let rows = [
        Row {
            name: "the access rules refuse the read",
            reply: "-NOPERM this user has no permissions to run the 'get' command\r\n",
            later: 0,
            want: Settlement::NotApplied,
            open: 0,
        },
        Row {
            name: "the marker key holds another type",
            reply: WRONG_TYPE,
            later: 0,
            want: Settlement::Unknown,
            open: 1,
        },
        Row {
            name: "the server is loading",
            reply: "-LOADING Valkey is loading the dataset in memory\r\n",
            later: 0,
            want: Settlement::Unknown,
            open: 1,
        },
        Row {
            name: "no marker",
            reply: "$-1\r\n",
            later: 0,
            want: Settlement::NotApplied,
            open: 0,
        },
        Row {
            name: "the marker of another attempt",
            reply: "$5\r\nrow-0\r\n",
            later: 0,
            want: Settlement::NotApplied,
            open: 0,
        },
        Row {
            name: "no marker after its safe age",
            reply: "$-1\r\n",
            later: 86_400,
            want: Settlement::Expired,
            open: 0,
        },
    ];
    for row in rows {
        let fake = Fake::start().await;
        let gets = Arc::new(AtomicUsize::new(0));
        fake.set(Script {
            drop_at_exec: true,
            get: Some(row.reply.to_owned()),
            gets: Arc::clone(&gets),
            ..Script::default()
        });
        let (sink, now) = usage_sink(fake.port).await;
        let got = sink.export(&one_use(), 0).await;
        let Err(UsageError::Lost(attempt)) = got else {
            panic!("{}: the answer was not lost: {got:?}", row.name);
        };
        now.fetch_add(row.later, Ordering::SeqCst);
        // until the connection is back the read does not reach the server
        let guard = semaffore_testhelpers::scaled(Duration::from_secs(60));
        let settled = tokio::time::timeout(guard, async {
            loop {
                let settled = sink.settle(attempt).await;
                if gets.load(Ordering::SeqCst) > 0 {
                    return settled;
                }
                tokio::task::yield_now().await;
            }
        })
        .await;
        assert_eq!(settled.ok(), Some(row.want), "{}", row.name);
        assert_eq!(sink.open_attempts(), row.open, "{}", row.name);
    }
}

/// A batch whose answer was lost and cannot be settled: `onExhausted: drop` gives it up and the sink forgets its
/// attempt, `keep` holds both for the next flush.
#[tokio::test]
async fn a_lost_batch_given_up_leaves_no_attempt_in_the_sink() {
    struct Row {
        name: &'static str,
        on_exhausted: OnExhausted,
        dropped: i64,
        owed: i64,
        open: usize,
    }
    let rows = [
        Row {
            name: "drop",
            on_exhausted: OnExhausted::Drop,
            dropped: 1,
            owed: 0,
            open: 0,
        },
        Row {
            name: "keep",
            on_exhausted: OnExhausted::Keep,
            dropped: 0,
            owed: 1,
            open: 1,
        },
    ];
    for row in rows {
        let fake = Fake::start().await;
        fake.set(Script {
            drop_at_exec: true,
            get: Some(WRONG_TYPE.to_owned()),
            ..Script::default()
        });
        let (sink, _) = usage_sink(fake.port).await;
        let ledger = Arc::new(UsageLedger::new());
        ledger
            .retain("s", std::iter::once("a"))
            .count("a", USAGE_NOW);
        let mut settings = FlushSettings::default();
        settings.retry.max_attempts = 3;
        settings.retry.on_exhausted = row.on_exhausted;
        let flusher = Flusher::new(
            "usage",
            ledger,
            Arc::<ValkeyUsageSink>::clone(&sink),
            settings,
        );
        let waiter = ManualWaiter::new();
        waiter.tick();
        waiter.tick();
        flusher.flush(&waiter).await;
        assert_eq!(flusher.stats().dropped(), row.dropped, "{}", row.name);
        assert_eq!(flusher.owed_count(), row.owed, "{}", row.name);
        assert_eq!(sink.open_attempts(), row.open, "{}", row.name);
    }
}

/// The try of a refused transaction is a task of the store: the close ends it and waits for it, so the try has ended
/// (and is counted) when the close returns.
#[tokio::test]
async fn the_close_waits_for_the_try_of_a_refused_transaction() {
    let fake = Fake::start().await;
    fake.set(Script {
        exec: Some("-NOPERM this user has no permissions to run the 'exec' command\r\n".to_owned()),
        held_exec: Some(Arc::default()),
        ..Script::default()
    });
    let yaml = format!(
        "version: 2\nconnections:\n  v: {{type: valkey, addresses: [\"127.0.0.1:{}\"], {TIMEOUTS}}}\n  fs: {{type: file, path: flags}}\nflags: {{sources: [{{connection: fs, key: a.json}}]}}\n",
        fake.port
    );
    let bootstrap = semaffore_testhelpers::bootstrap(&yaml).unwrap();
    let Some(Connection::Valkey(conn)) = bootstrap.connections.get("v") else {
        panic!("no valkey connection");
    };
    // due at once
    let options = GlideOptions {
        transaction_recheck: Some(Duration::ZERO),
        ..GlideOptions::default()
    };
    install_logs();
    let store = ValkeyStore::connect_with("v", conn, &options, &|_| None)
        .await
        .unwrap();
    let store = connected(Arc::new(store)).await;
    let segments = segments(Arc::clone(&store));
    // the try reads a key that the loader tells of
    segments.declare_uses();
    ask(&segments, &[("beta", "alice")]).await;
    assert!(!store.transaction_enabled(), "the transaction was refused");
    // the next call starts the try and does not wait for it
    ask(&segments, &[("beta", "bob")]).await;
    assert_eq!(store.transaction_tries(), 0, "the try has no answer");

    <ValkeyStore as Awaited>::close(&store).await;

    assert_eq!(store.transaction_tries(), 1);
}

/// One whole page of `SSCAN` with these items, each written as RESP.
fn one_page(items: &[&[u8]]) -> Vec<u8> {
    let mut page = format!("*2\r\n$1\r\n0\r\n*{}\r\n", items.len()).into_bytes();
    for item in items {
        page.extend_from_slice(item);
    }
    page
}

/// Go `scanPage` and the member set: a member is its bytes, so one that is not UTF-8 matches no id (never the id
/// U+FFFD), and an item that is not a string fails the read.
#[tokio::test]
async fn a_scanned_member_is_never_rewritten_and_must_be_a_string() {
    use SegmentState::{Member, NotMember, Unknown};
    struct Row {
        name: &'static str,
        items: &'static [&'static [u8]],
        failed: usize,
        want: [SegmentState; 2],
    }
    let row = |name, items, failed, want| Row {
        name,
        items,
        failed,
        want,
    };
    let rows = [
        row(
            "an invalid member beside a valid one",
            &[b"$1\r\n\xff\r\n", b"$3\r\nada\r\n"],
            0,
            [NotMember, Member],
        ),
        row(
            "only an invalid member: the set is there",
            &[b"$1\r\n\xff\r\n"],
            0,
            [NotMember, NotMember],
        ),
        row("a simple string", &[b"+ada\r\n"], 0, [NotMember, Member]),
        row(
            "an integer",
            &[b"$3\r\nada\r\n", b":7\r\n"],
            1,
            [Unknown, Unknown],
        ),
        row("a nil", &[b"$-1\r\n"], 1, [Unknown, Unknown]),
        row("a list", &[b"*0\r\n"], 1, [Unknown, Unknown]),
    ];
    let definitions = "segments:\n  - {name: held, connection: v, mode: snapshot, missingKey: unknown, onError: unknown, version: {value: \"1\"}}\n";
    let definitions = semaffore_testhelpers::segments_document(
        &semaffore_testhelpers::segments_file(definitions),
    )
    .unwrap()
    .segments;
    for row in rows {
        let fake = Fake::start().await;
        fake.set(Script {
            scan: Some(one_page(row.items)),
            ..Script::default()
        });
        let client: Arc<dyn Store> = connected(store(fake.port, "").await).await;
        let segments = SegmentSetup {
            states: semaffore_core::ConnStates::default(),
            call: semaffore_core::CallBound::default(),
            stores: BTreeMap::from([("v".to_owned(), client)]),
            prefixes: BTreeMap::new(),
            clock: Arc::new(SystemTicker::start()),
            lru: None,
            max_id: 0,
            normalize: semaffore_core::Normalize::None,
        }
        .build(&definitions);
        segments.follow_meta().await;
        assert_eq!(segments.refresh().await, row.failed, "{}", row.name);
        let (seen, _) = ask(&segments, &[("held", "\u{fffd}"), ("held", "ada")]).await;
        let got: Vec<SegmentState> = seen.into_iter().map(|(_, (state, _))| state).collect();
        assert_eq!(got, row.want, "{}", row.name);
    }
}

/// A snapshot segment with no version, read in full at every refresh.
fn unversioned(client: Arc<dyn Store>) -> Segments {
    let yaml = "segments:\n  - {name: held, connection: v, mode: snapshot, missingKey: unknown, onError: unknown}\n";
    let definitions =
        semaffore_testhelpers::segments_document(&semaffore_testhelpers::segments_file(yaml))
            .unwrap()
            .segments;
    SegmentSetup {
        states: semaffore_core::ConnStates::default(),
        call: semaffore_core::CallBound::default(),
        stores: BTreeMap::from([("v".to_owned(), client)]),
        prefixes: BTreeMap::new(),
        clock: Arc::new(SystemTicker::start()),
        lru: None,
        max_id: 0,
        normalize: semaffore_core::Normalize::None,
    }
    .build(&definitions)
}

/// Go `scanPage`: a page that is not a cursor of digits and a list of strings, or a cursor that comes back, is refused
/// whole and the last good members stay; no refused cursor is ever sent back.
#[tokio::test]
async fn a_refused_scan_page_keeps_the_last_good_members() {
    struct Row {
        name: &'static str,
        reply: &'static str,
        failed: usize,
        scans: usize,
    }
    let row = |name, reply, failed, scans| Row {
        name,
        reply,
        failed,
        scans,
    };
    let rows = [
        row("the reply is not an array", ":1\r\n", 1, 1),
        row(
            "three parts",
            "*3\r\n$1\r\n0\r\n*1\r\n$3\r\nbob\r\n$1\r\nx\r\n",
            1,
            1,
        ),
        row("the cursor is not a string", "*2\r\n:0\r\n*0\r\n", 1, 1),
        row(
            "the cursor is not a number",
            "*2\r\n$3\r\nabc\r\n*0\r\n",
            1,
            1,
        ),
        row("the cursor has a sign", "*2\r\n$2\r\n+5\r\n*0\r\n", 1, 1),
        row("the items are not a list", "*2\r\n$1\r\n0\r\n:1\r\n", 1, 1),
        row(
            "an item is not a string",
            "*2\r\n$1\r\n0\r\n*2\r\n$3\r\nbob\r\n:1\r\n",
            1,
            1,
        ),
        row("the cursor comes back", "*2\r\n$1\r\n7\r\n*0\r\n", 1, 2),
    ];
    for row in rows {
        let fake = Fake::start().await;
        fake.set(Script {
            scan: Some(one_page(&[b"$3\r\nada\r\n"])),
            ..Script::default()
        });
        let segments = unversioned(connected(store(fake.port, "").await).await);
        // as the relay: the metadata is read first
        segments.follow_meta().await;
        assert_eq!(segments.refresh().await, 0, "{}", row.name);
        let scans = Arc::new(AtomicUsize::new(0));
        fake.set(Script {
            scan: Some(row.reply.as_bytes().to_vec()),
            scans: Arc::clone(&scans),
            ..Script::default()
        });
        let unread = watch_pass(&segments, "v", Due::ALL, None).await;
        let (seen, _) = ask(&segments, &[("held", "ada"), ("held", "bob")]).await;
        let got: Vec<SegmentState> = seen.into_iter().map(|(_, (state, _))| state).collect();
        assert_eq!(
            (unread, scans.load(Ordering::SeqCst), got),
            (
                row.failed,
                row.scans,
                vec![SegmentState::Member, SegmentState::NotMember]
            ),
            "{}",
            row.name
        );
    }
}

/// Go `scanPage` reads the cursor with `ParseUint`: a simple string and leading zeros are the number they spell.
#[tokio::test]
async fn a_cursor_is_the_number_it_spells() {
    struct Row {
        name: &'static str,
        reply: &'static str,
    }
    let rows = [
        Row {
            name: "a simple string",
            reply: "*2\r\n+0\r\n*1\r\n$3\r\nada\r\n",
        },
        Row {
            name: "leading zeros",
            reply: "*2\r\n$2\r\n00\r\n*1\r\n$3\r\nada\r\n",
        },
    ];
    for row in rows {
        let fake = Fake::start().await;
        fake.set(Script {
            scan: Some(row.reply.as_bytes().to_vec()),
            ..Script::default()
        });
        let client = connected(store(fake.port, "").await).await;
        let got = client.members("k").await;
        assert_eq!(
            got,
            Ok(Some(HashSet::from(["ada".to_owned()]))),
            "{}",
            row.name
        );
    }
}

/// semaphore compares the bytes of a version key: two values that differ in bytes that are no UTF-8 are two versions.
#[tokio::test]
async fn versions_are_compared_without_loss() {
    let values: [&[u8]; 5] = [
        b"$1\r\n\xff\r\n",
        b"$1\r\n\xfe\r\n",
        b"$3\r\n\xef\xbf\xbd\r\n",
        b"$4\r\n\\xff\r\n",
        b"$1\r\n1\r\n",
    ];
    let fake = Fake::start().await;
    let client = connected(store(fake.port, "").await).await;
    let mut tokens = HashSet::new();
    for value in values {
        fake.set(Script {
            raw: Some(("GET", value.to_vec())),
            ..Script::default()
        });
        let token = client.version("ver").await.unwrap().unwrap();
        tokens.insert(token);
    }
    assert_eq!(tokens.len(), values.len(), "{tokens:?}");
}

/// Go `time.Parse(time.RFC3339Nano)` on the time of the metadata: no second 60, and no time without colons.
#[tokio::test]
async fn a_metadata_time_is_read_as_go_reads_it() {
    struct Row {
        name: &'static str,
        time: &'static str,
        /// The time as it is read; `None` for a hash that is bad.
        read: Option<&'static str>,
    }
    let row = |name, time, read| Row { name, time, read };
    let rows = [
        row(
            "second 59",
            "2026-12-31T23:59:59Z",
            Some("2026-12-31T23:59:59Z"),
        ),
        row(
            "a comma fraction",
            "2026-12-31T23:59:59,5Z",
            Some("2026-12-31T23:59:59.5Z"),
        ),
        row("second 60", "2026-12-31T23:59:60Z", None),
        row(
            "second 60 with an offset",
            "2026-12-31T23:59:60.5+01:00",
            None,
        ),
        row("no colons", "2026-12-31T235959+00:00", None),
    ];
    let fake = Fake::start().await;
    let client = connected(store(fake.port, "").await).await;
    let keys = ["m".to_owned()];
    for row in rows {
        let hash = format!(
            "*1\r\n*10\r\n$1\r\n3\r\n${}\r\n{}\r\n$-1\r\n$3\r\nset\r\n$8\r\nsnapshot\r\n$-1\r\n$-1\r\n$-1\r\n$-1\r\n$-1\r\n",
            row.time.len(),
            row.time
        );
        // one command in the pipeline: the reply is the hash alone
        let reply = hash.strip_prefix("*1\r\n").unwrap().as_bytes().to_vec();
        fake.set(Script {
            raw: Some(("HMGET", reply)),
            ..Script::default()
        });
        let got = client.metadata(&keys).await.unwrap();
        let want = row.read.map_or(MetaRead::Bad, |time| {
            MetaRead::Found(semaffore_core::SdkMeta {
                version: Some(3),
                updated_at: Some(time.to_owned()),
                members: None,
                pending: false,
                writer: semaffore_core::WriterHints {
                    layout: Some("set".to_owned()),
                    mode: Some("snapshot".to_owned()),
                    ..Default::default()
                },
            })
        });
        assert_eq!(got, vec![want], "{}", row.name);
    }
}

/// Go `scanSet`: at most `MaxScanPages` pages, then the scan fails (more than the wire rows can send).
#[test]
fn a_scan_stops_at_the_page_limit() {
    let page = |cursor: usize| {
        ValkeyValue::Array(vec![
            ValkeyValue::SimpleString(cursor.to_string()),
            ValkeyValue::Array(Vec::new()),
        ])
    };
    let mut scan = Scan::default();
    let mut taken = 0_usize;
    let end = loop {
        taken += 1;
        match scan.page(page(taken)) {
            Ok(Step::More(next)) => scan = next,
            end => break end,
        }
    };
    assert_eq!(
        (taken, end),
        (MAX_SCAN_PAGES, Err(StoreError::Protocol)),
        "cursors that never repeat"
    );
}

/// A scan that comes back to a cursor it has returned before never ends, so it fails there and not at the page limit
/// (semaphore stops the shortest such loop, `ErrCursorLoop`).
#[test]
fn a_longer_cursor_loop_fails_at_the_first_cursor_that_returns() {
    let page = |cursor: u64| {
        ValkeyValue::Array(vec![
            ValkeyValue::SimpleString(cursor.to_string()),
            ValkeyValue::Array(Vec::new()),
        ])
    };
    let mut scan = Scan::default();
    let mut ends = Vec::new();
    for (at, cursor) in [7, 8, 9, 7].into_iter().enumerate() {
        match std::mem::take(&mut scan).page(page(cursor)) {
            Ok(Step::More(next)) => scan = next,
            end => {
                // the page tells the second 7 from the first
                ends.push((at, end));
                break;
            }
        }
    }
    assert_eq!(ends, vec![(3, Err(StoreError::CursorLoop))]);
}

/// The calls told to the relay's timer.
#[derive(Debug, Default)]
struct Told(Mutex<Vec<bool>>);

impl semaffore_core::CallTimer for Told {
    fn now(&self) -> Duration {
        Duration::ZERO
    }

    fn ran(&self, call: &semaffore_core::TimedCall<'_>, _: Duration) {
        if let semaffore_core::TimedCall::Command { failed } = call {
            self.0
                .lock()
                .unwrap_or_else(PoisonError::into_inner)
                .push(*failed);
        }
    }
}

/// Plain lookups of both layouts, each with an answer that no other one has in its place: the set lookups ask for a
/// member or not by the bits of their number, and some keys of the keys layout are absent.
fn distinct_lookups(moved: &str) -> (Vec<Command>, Vec<Reply>) {
    let ids = |n: usize| -> (Vec<String>, Reply) {
        let member = |bit: usize| (n.saturating_add(1) >> bit) & 1 == 1;
        let ids = (0..6).map(|bit| if member(bit) { "alice" } else { "bob" });
        (
            ids.map(str::to_owned).collect(),
            Reply::Flags((0..6).map(member).collect()),
        )
    };
    let mut commands = Vec::new();
    let mut want = Vec::new();
    for (n, key) in (0..40)
        .map(|n| format!("plain-{n}"))
        .chain([moved.to_owned()])
        .enumerate()
    {
        let (ids, reply) = ids(n);
        commands.push(Command::Members { key, ids });
        want.push(reply);
    }
    for n in 0..24 {
        let absent = [0, 1, 3, 7, 12, 13, 20].contains(&n);
        let key = format!("{}-{n}", if absent { "absent" } else { "there" });
        commands.push(Command::Exists { key });
        want.push(Reply::Exists(!absent));
    }
    (commands, want)
}

/// The plain lookups of the slots of one node are one request, and a `MOVED` or `ASK` answer sends its own command
/// again, no other (semaphore: one `DoMulti`, which its library splits by node). A redirect is no failed call.
#[tokio::test]
async fn plain_lookups_are_one_request_for_each_node_and_a_redirect_retries_its_command_alone() {
    struct Case {
        name: &'static str,
        redirect: Option<&'static str>,
        sends: u64,
    }
    let end = 8191;
    // the one key of the first node that the script redirects: no other key holds this text
    let only: &'static str = "plain-moved";
    let moved = (0..1000)
        .map(|n| format!("{only}-{n}"))
        .find(|key| slot_of(key) <= end)
        .unwrap();
    let cases = [
        Case {
            name: "no redirect",
            redirect: None,
            sends: 2,
        },
        Case {
            name: "one command is moved",
            redirect: Some("MOVED"),
            sends: 3,
        },
        Case {
            name: "one command is asked for",
            redirect: Some("ASK"),
            sends: 3,
        },
    ];
    for case in cases {
        let (first, second) = (Fake::start_as(true).await, Fake::start_as(true).await);
        let slots = Some(split_slots(first.port, second.port, end));
        let (on_first, on_second) = (Arc::default(), Arc::default());
        first.set(Script {
            slots: slots.clone(),
            looked_up: Arc::clone(&on_first),
            only_key: Some(only),
            element: case
                .redirect
                .map(|word| format!("-{word} {} 127.0.0.1:{}\r\n", slot_of(&moved), second.port)),
            ..Script::default()
        });
        second.set(Script {
            slots,
            looked_up: Arc::clone(&on_second),
            ..Script::default()
        });
        let told = Arc::new(Told::default());
        let options = GlideOptions {
            cluster: true,
            ..GlideOptions::default()
        };
        options.pass_trace.calls().set(Arc::<Told>::clone(&told));
        let store =
            connected(store_in_cluster_of(first.port, TIMEOUTS, ", atomic: false", &options).await)
                .await;
        let (commands, want) = distinct_lookups(&moved);
        told.0.lock().unwrap().clear();
        let got = store.round_trip(&commands).await.unwrap();
        let got: Vec<Reply> = got.into_iter().filter_map(Result::ok).collect();
        assert_eq!(got, want, "{}", case.name);
        assert_eq!(store.lookup_sends(), case.sends, "{}", case.name);
        let failed = told.0.lock().unwrap().clone();
        assert!(
            !failed.is_empty() && !failed.contains(&true),
            "{}: {failed:?}",
            case.name
        );
        let arrived = |seen: &Arc<Mutex<Vec<String>>>| {
            let mut seen = seen.lock().unwrap_or_else(PoisonError::into_inner).clone();
            seen.sort_unstable();
            seen
        };
        let owned = |low: bool| {
            let mut owned: Vec<String> = commands
                .iter()
                .map(|command| match command {
                    Command::Members { key, .. } | Command::Exists { key } => key.clone(),
                })
                .filter(|key| (slot_of(key) <= end) == low)
                .collect();
            // told by the first node: the client of the cluster asks it once more, and then the second
            if case.redirect.is_some() {
                owned.push(moved.clone());
            }
            owned.sort_unstable();
            owned
        };
        assert_eq!(arrived(&on_first), owned(true), "{}: first", case.name);
        assert_eq!(arrived(&on_second), owned(false), "{}: second", case.name);
    }
}

fn page(cursor: &str, member: &str) -> String {
    format!(
        "*2\r\n${}\r\n{cursor}\r\n*1\r\n${}\r\n{member}\r\n",
        cursor.len(),
        member.len()
    )
}

const MOVED: &str = "-MOVED 1 127.0.0.1:1\r\n";
const ASK: &str = "-ASK 1 127.0.0.1:1\r\n";
const SAME_ID: &[&str] = &[":7\r\n"; 8];

/// One row of [`a_scan_never_takes_a_cursor_to_another_server`].
struct ScanRow {
    name: &'static str,
    cluster: bool,
    /// The one slot range names no host, so the node has no client of its own.
    unnamed: bool,
    /// The slot has another primary after the second page.
    handed_over: bool,
    ids: &'static [&'static str],
    runs: &'static [char],
    pages: Vec<String>,
    want: (
        Result<Option<HashSet<String>>, StoreError>,
        &'static [&'static str],
    ),
}

/// A scan that ends with these members.
fn found(members: &[&str]) -> HashSet<String> {
    members.iter().map(|m| (*m).to_owned()).collect()
}

/// A server that changes, or says who it is in another way.
fn scans_of_one_server() -> Vec<ScanRow> {
    let moved_once = || {
        vec![
            page("5", "ada"),
            MOVED.to_owned(),
            page("5", "bob"),
            page("0", "cyd"),
        ]
    };
    vec![
        ScanRow {
            name: "moved at the second page",
            cluster: false,
            unnamed: false,
            handed_over: false,
            runs: &[],
            ids: SAME_ID,
            pages: moved_once(),
            want: (Ok(Some(found(&["bob", "cyd"]))), &["0", "5", "0", "5"]),
        },
        ScanRow {
            name: "moved at the second page, in a cluster",
            cluster: true,
            unnamed: false,
            handed_over: false,
            runs: &[],
            ids: SAME_ID,
            pages: moved_once(),
            want: (Ok(Some(found(&["bob", "cyd"]))), &["0", "5", "0", "5"]),
        },
        ScanRow {
            name: "another connection at the second page",
            cluster: false,
            unnamed: false,
            handed_over: false,
            runs: &[],
            ids: &[":7\r\n", ":8\r\n", ":8\r\n", ":8\r\n"],
            pages: vec![
                page("5", "ada"),
                page("0", "lost"),
                page("5", "bob"),
                page("0", "cyd"),
            ],
            want: (Ok(Some(found(&["bob", "cyd"]))), &["0", "5", "0", "5"]),
        },
        ScanRow {
            name: "moved every time",
            cluster: false,
            unnamed: false,
            handed_over: false,
            runs: &[],
            ids: SAME_ID,
            pages: vec![MOVED.to_owned(); 4],
            want: (Err(StoreError::Protocol), &["0", "0", "0"]),
        },
        ScanRow {
            name: "a refusal at the second page",
            cluster: false,
            unnamed: false,
            handed_over: false,
            runs: &[],
            ids: SAME_ID,
            pages: vec![page("5", "ada"), "-WRONGTYPE no\r\n".to_owned()],
            want: (Err(StoreError::WrongType), &["0", "5"]),
        },
        ScanRow {
            name: "a user that may not ask the connection id",
            cluster: false,
            unnamed: false,
            handed_over: false,
            runs: &[],
            ids: &["-NOPERM no\r\n"],
            pages: vec![page("5", "ada"), page("0", "bob")],
            want: (Ok(Some(found(&["ada", "bob"]))), &["0", "5"]),
        },
    ]
}

/// Who answered, and a slot whose owner has no client.
fn scans_that_tell_more() -> Vec<ScanRow> {
    vec![
        ScanRow {
            name: "a passing error to the connection id keeps the check",
            cluster: false,
            unnamed: false,
            handed_over: false,
            ids: &["-BUSY running a script\r\n", ":7\r\n", ":8\r\n", ":8\r\n"],
            runs: &[],
            pages: vec![
                page("5", "ada"),
                page("0", "lost"),
                page("5", "bob"),
                page("0", "cyd"),
            ],
            want: (Ok(Some(found(&["bob", "cyd"]))), &["0", "5", "0", "5"]),
        },
        ScanRow {
            name: "the same connection id on another server",
            cluster: false,
            unnamed: false,
            handed_over: false,
            ids: SAME_ID,
            runs: &['a', 'b', 'b', 'b'],
            pages: vec![
                page("5", "ada"),
                page("0", "lost"),
                page("5", "bob"),
                page("0", "cyd"),
            ],
            want: (Ok(Some(found(&["bob", "cyd"]))), &["0", "5", "0", "5"]),
        },
        ScanRow {
            name: "asked at the first page, for a node with no client",
            cluster: true,
            unnamed: false,
            handed_over: false,
            ids: SAME_ID,
            runs: &[],
            pages: vec![ASK.to_owned(), page("5", "ada"), page("0", "bob")],
            want: (Ok(Some(found(&["ada", "bob"]))), &["0", "0", "5"]),
        },
        ScanRow {
            name: "asked at the second page",
            cluster: true,
            unnamed: false,
            handed_over: false,
            ids: SAME_ID,
            runs: &[],
            pages: vec![
                page("5", "lost"),
                ASK.to_owned(),
                page("5", "bob"),
                page("0", "cyd"),
            ],
            want: (Ok(Some(found(&["bob", "cyd"]))), &["0", "5", "0", "5"]),
        },
        ScanRow {
            name: "a slot range with no host is scanned by the cluster client",
            cluster: true,
            unnamed: true,
            handed_over: false,
            ids: &[],
            runs: &[],
            pages: vec![page("5", "ada"), page("0", "bob")],
            want: (Ok(Some(found(&["ada", "bob"]))), &["0", "5"]),
        },
        ScanRow {
            name: "the slot has another primary after the last page",
            cluster: true,
            unnamed: true,
            handed_over: true,
            ids: &[],
            runs: &[],
            pages: vec![
                page("5", "ada"),
                page("0", "lost"),
                page("5", "bob"),
                page("0", "cyd"),
            ],
            want: (Ok(Some(found(&["bob", "cyd"]))), &["0", "5", "0", "5"]),
        },
        ScanRow {
            name: "another server answers the cluster client",
            cluster: true,
            unnamed: true,
            handed_over: false,
            ids: &[],
            runs: &['a', 'b', 'b', 'b'],
            pages: vec![
                page("5", "ada"),
                page("0", "lost"),
                page("5", "bob"),
                page("0", "cyd"),
            ],
            want: (Ok(Some(found(&["bob", "cyd"]))), &["0", "5", "0", "5"]),
        },
    ]
}

/// A cursor means something only to the server that gave it: a scan that meets another one starts again from the first
/// page, three times in all, and a refusal of the command ends it at once.
#[tokio::test]
async fn a_scan_never_takes_a_cursor_to_another_server() {
    for row in scans_of_one_server()
        .into_iter()
        .chain(scans_that_tell_more())
    {
        let fake = Fake::start_as(row.cluster).await;
        let cursors = Arc::new(Mutex::new(Vec::new()));
        let queue = |items: Vec<String>| Arc::new(Mutex::new(VecDeque::from(items)));
        let run = |id: char| {
            let body = format!("# Server\r\nrun_id:{id}\r\n");
            format!("${}\r\n{body}\r\n", body.len())
        };
        let unnamed = |node: &str| {
            format!(
                "*1\r\n*3\r\n:0\r\n:16383\r\n*3\r\n$0\r\n\r\n:{}\r\n$40\r\n{}\r\n",
                fake.port,
                node.repeat(40)
            )
        };
        fake.set(Script {
            slots: row.unnamed.then(|| unnamed("0")),
            slots_after: row.handed_over.then(|| unnamed("1")),
            runs: queue(row.runs.iter().map(|id| run(*id)).collect()),
            ids: queue(row.ids.iter().map(|id| (*id).to_owned()).collect()),
            pages: queue(row.pages),
            cursors: Arc::clone(&cursors),
            ..Script::default()
        });
        let client = if row.cluster {
            connected(store_in_cluster(fake.port, "").await).await
        } else {
            connected(store(fake.port, "").await).await
        };
        let got = client.members("k").await;
        let sent = cursors
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
            .clone();
        assert_eq!(
            (got, sent.iter().map(String::as_str).collect::<Vec<_>>()),
            (row.want.0, row.want.1.to_vec()),
            "{}",
            row.name
        );
    }
}

/// One row of [`a_refused_probe_command_is_no_failed_call`].
struct Refusal {
    name: &'static str,
    /// The one slot range names no host, so the cluster client scans, in a transaction.
    unnamed: bool,
    id: Option<&'static str>,
    run: Option<&'static str>,
    multi: bool,
    queued: Option<&'static str>,
    pages: Vec<String>,
    /// The cursors of two scans, what the timer was told of their calls, and the refusals logged.
    want: (&'static [&'static str], &'static [bool], usize),
}

/// A user that may not run a command that only names the server still reads the page: with one server's client the
/// call is not a failed one, and the refusal is logged once. In a transaction the refusal aborts the page, which is a
/// failed call, once: the page is asked again without, and no later scan of the store asks (issue #368).
#[tokio::test]
async fn a_refused_probe_command_is_no_failed_call() {
    const NO: &str = "-NOPERM no\r\n";
    const NO_MULTI: &str = "-NOPERM no permissions to run the 'multi' command\r\n";
    let two = || vec![page("0", "ada"), page("0", "ada")];
    let row = |name, pages, want| Refusal {
        name,
        unnamed: false,
        id: None,
        run: None,
        multi: false,
        queued: None,
        pages,
        want,
    };
    let rows = [
        Refusal {
            id: Some(NO),
            ..row("CLIENT ID", two(), (&["0", "0"], &[false, false], 1))
        },
        Refusal {
            run: Some(NO),
            ..row("INFO", two(), (&["0", "0"], &[false, false], 1))
        },
        Refusal {
            unnamed: true,
            queued: Some("INFO"),
            ..row(
                "INFO in a transaction",
                two(),
                (&["0", "0"], &[true, false, false], 1),
            )
        },
        Refusal {
            unnamed: true,
            multi: true,
            // the refused `MULTI` leaves the `SSCAN` to run on its own
            ..row(
                "MULTI",
                vec![page("9", "lost"), page("0", "ada"), page("0", "ada")],
                (&["0", "0", "0"], &[true, false, false], 1),
            )
        },
    ];
    for case in rows {
        let log = capture_logs();
        let fake = Fake::start_as(case.unnamed).await;
        let cursors = Arc::new(Mutex::new(Vec::new()));
        let queue = |items: Vec<String>| Arc::new(Mutex::new(VecDeque::from(items)));
        let slots = format!(
            "*1\r\n*3\r\n:0\r\n:16383\r\n*3\r\n$0\r\n\r\n:{}\r\n$40\r\n{}\r\n",
            fake.port,
            "0".repeat(40)
        );
        fake.set(Script {
            slots: case.unnamed.then_some(slots),
            ids: queue(case.id.into_iter().map(str::to_owned).collect()),
            runs: queue(case.run.into_iter().map(str::to_owned).collect()),
            raw: case.multi.then(|| ("MULTI", NO_MULTI.as_bytes().to_vec())),
            refused_queued: case.queued,
            pages: queue(case.pages),
            cursors: Arc::clone(&cursors),
            ..Script::default()
        });
        let told = Arc::new(Told::default());
        let options = GlideOptions {
            cluster: case.unnamed,
            ..GlideOptions::default()
        };
        options.pass_trace.calls().set(Arc::<Told>::clone(&told));
        let client = if case.unnamed {
            connected(store_in_cluster_of(fake.port, TIMEOUTS, "", &options).await).await
        } else {
            connected(store_at_with(&[fake.port], TIMEOUTS, "", &options).await).await
        };
        told.0.lock().unwrap().clear();
        for _ in 0..2 {
            assert_eq!(
                client.members("k").await,
                Ok(Some(found(&["ada"]))),
                "{}",
                case.name
            );
        }
        let sent = cursors
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
            .clone();
        let failed = told.0.lock().unwrap().clone();
        assert_eq!(
            (
                sent.iter().map(String::as_str).collect::<Vec<_>>(),
                failed.as_slice(),
                log.lines_with("is not allowed to this user")
            ),
            (case.want.0.to_vec(), case.want.1, case.want.2),
            "{}: {}",
            case.name,
            log.text()
        );
    }
}

/// A tracer that panics when the dial of a new client begins, once armed.
#[derive(Debug, Default)]
struct PanicsOnDial(std::sync::atomic::AtomicBool);

impl Tracer for PanicsOnDial {
    fn trusted_caller(&self) -> bool {
        false
    }

    fn skips(&self, _: &str) -> bool {
        false
    }

    fn server(&self, _: &ServerStart<'_>) -> Box<dyn Span> {
        Box::new(NoSpan)
    }

    fn background(&self, _: Component, _: &str) -> Box<dyn Span> {
        Box::new(NoSpan)
    }

    fn dial(&self, _: &'static str) -> Option<Box<dyn Span>> {
        assert!(!self.0.load(Ordering::SeqCst), "the dial tracer panics");
        None
    }
}

/// The tasks that make a silent client again log a panic of theirs.
#[tokio::test]
async fn a_panic_while_a_client_is_made_again_is_logged() {
    // the lookup timeout is what ends the wait for a node that never answers
    const SHORT: &str = "lookupTimeout: 1s, timeouts: {connect: 1m, io: 1m}";
    for (name, cluster) in [("standalone", false), ("one node of a cluster", true)] {
        let log = capture_logs();
        let fake = Fake::start_as(cluster).await;
        fake.set(Script {
            mute: true,
            ..Script::default()
        });
        let tracer = Arc::new(PanicsOnDial::default());
        let options = GlideOptions {
            cluster,
            dial_tracer: Some(semaffore_valkey::DialTracer(Arc::<PanicsOnDial>::clone(
                &tracer,
            ))),
            ..GlideOptions::default()
        };
        let client = if cluster {
            connected(store_in_cluster_of(fake.port, SHORT, "", &options).await).await
        } else {
            connected(store_at_with(&[fake.port], SHORT, "", &options).await).await
        };
        tracer.0.store(true, Ordering::SeqCst);
        let commands = [Command::Exists {
            key: "k".to_owned(),
        }];
        let mut logged = 0;
        // each call waits out its bound, which paces the loop
        for _ in 0..40 {
            drop(client.round_trip(&commands).await);
            logged = log.lines_with("making the valkey client again panicked");
            if logged > 0 {
                break;
            }
        }
        assert!(logged > 0, "{name}: {}", log.text());
    }
}
