//! What a lookup call does with the replies of a server (semaphore `TestProvider_ErrorRepliesAreNeverAnAnswer` and
//! the shape rows of `TestContainsFailures`), against a scripted server that speaks just enough RESP: an error
//! reply fails its own lookups only, never as an answer; a reply of a shape its command does not return fails the
//! whole call.
#![cfg(test)]

use futures_util::FutureExt as _;
use parking_lot::Mutex;
use rstest::rstest;
use semaffore_testhelpers::NoSpan;
use std::collections::VecDeque;
use std::collections::{BTreeMap, HashSet};
use std::panic::AssertUnwindSafe;
use std::sync::Arc;
use std::sync::atomic::{AtomicI64, AtomicUsize, Ordering};
use std::time::Duration;
use tokio_util::sync::CancellationToken;

use semaffore_config::Connection;
use semaffore_core::{
    Attr, Awaited, Check, CheckTally, Checked, Class, Command, Component, Due, Members, MetaFault,
    MetaRead, Parent, Reply, SegmentSetup, Segments, ServerStart, Settlement, Span, SpanEnd,
    SpanKind, Store, StoreError, SystemTicker, Trace, Tracer, UsageError, UsageRecord, UsageSink,
    run_check,
};
use semaffore_rules::SegmentStatus;
use semaffore_rules::{SegmentLookup, SegmentState};
use semaffore_testhelpers::{
    Bomb, capture_logs, install_logs, panic_at_logs, wait_until, wait_until_within,
};
use semaffore_testhelpers::{ManualWaiter, watch_pass};
use semaffore_usage::{FlushSettings, Flusher, OnExhausted, UsageLedger};
use semaffore_valkey::{GlideOptions, ValkeyStore, ValkeyValue, slot_of};
use semaffore_valkey::{Layout, Retention, ValkeyUsageSink};
use semaffore_valkey::{MAX_SCAN_PAGES, Scan, Step};
use tokio::io::{AsyncReadExt, AsyncWriteExt};
use tokio::net::{TcpListener, TcpStream};

const WORD_FIELD: &str = "password";

const WRONG_TYPE: &str = "-WRONGTYPE Operation against a key holding the wrong kind of value\r\n";

/// What the scripted server answers instead of the usual reply.
#[derive(Clone, Default)]
struct Script {
    /// The reply to a lookup command that runs alone, or the item of `EXEC` for it.
    element: Option<String>,
    /// The reply when a lookup command is queued in `MULTI` (the server then aborts the transaction at `EXEC`).
    queued: Option<String>,
    /// The reply to `DISCARD` itself.
    discard: Option<String>,
    /// The reply to `EXEC` itself.
    exec: Option<String>,
    /// The reply to `MULTI` itself (when set, no transaction opens).
    multi: Option<String>,
    /// When set, a queued command whose key contains `.0` fails with `.1`.
    queued_key_error: Option<(&'static str, String)>,
    /// Counts write commands (`HINCRBY`, `ZADD`, `SET`) received.
    writes: Arc<AtomicUsize>,
    /// When set, `element` is the reply only of the lookups whose key holds this text.
    only_key: Option<&'static str>,
    /// When set, overrides the reply for any command whose key (arg 1) equals `.0`.
    key_raw: Option<(String, Vec<u8>)>,
    /// The reply to `CLUSTER SLOTS` of a fake that is one node of several.
    slots: Option<String>,
    /// Set to a count of `EXEC`s: the first is answered by `exec`, no later one gets an answer.
    held_exec: Option<Arc<AtomicUsize>>,
    /// The keys of the lookups that arrived outside `MULTI`, in the order of arrival.
    looked_up: Arc<Mutex<Vec<String>>>,
    /// The node never answers a lookup, nor anything that comes after it on that connection.
    mute: bool,
    /// The node answers nothing at all, on old connections and new ones.
    dead: bool,
    /// The node never answers the write of the usage retentions note, nor anything after it on that connection.
    mute_note: bool,
    /// How many times the usage retentions note was written.
    notes: Arc<AtomicUsize>,
    /// The connection is closed at this command; at `EXEC` the answer of the transaction is lost.
    hang_up_on: Option<&'static str>,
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
    /// A command that the server does not know, refused as it is queued.
    unknown_queued: Option<&'static str>,
    /// The cursors the `SSCAN`s asked.
    cursors: Arc<Mutex<Vec<String>>>,
    /// The reply to the command of this name, as bytes.
    raw: Option<(&'static str, Vec<u8>)>,
    /// Connection IDs that sent a `CLUSTER` command, noted before `dead` takes effect.
    slots_conns: Arc<Mutex<Vec<usize>>>,
    /// Connection IDs that served `EXISTS` commands, in order.
    exists_conns: Arc<Mutex<Vec<usize>>>,
    /// Delays lookup commands before answering (simulates a slow server without closing the socket).
    delay_lookup: Option<Duration>,
    /// The reply to `EXEC` when at least one command was queued inside `MULTI`.
    nonempty_exec: Option<String>,
    /// The password of the server. A login with another one is refused, and a connection that logged in with another
    /// one is closed at its next command, as after a rotation.
    word: Option<String>,
    /// While it holds `false` no command is answered: the handshake of a dial does not end.
    gate: Option<tokio::sync::watch::Receiver<bool>>,
}

type Shared = Arc<Mutex<Script>>;

type Queue = Arc<Mutex<VecDeque<String>>>;

fn next_of(queue: &Queue) -> Option<String> {
    queue.lock().pop_front()
}

struct Fake {
    port: u16,
    script: Shared,
    /// The connections made to the fake.
    accepted: Arc<AtomicUsize>,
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
        let accepted = Arc::new(AtomicUsize::new(0));
        let count = Arc::clone(&accepted);
        let task = tokio::spawn(async move {
            while let Ok((socket, _)) = listener.accept().await {
                let conn_id = count.fetch_add(1, Ordering::SeqCst);
                tokio::spawn(serve(
                    socket,
                    conn_id,
                    Arc::clone(&shared),
                    cluster.then_some(port),
                ));
            }
        });
        Self {
            port,
            script,
            accepted,
            task,
        }
    }

    fn set(&self, script: Script) {
        *self.script.lock() = script;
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
        semaffore_testhelpers::wait_up(semaffore_testhelpers::test_timeout(), async || store
            .ping()
            .await)
        .await,
        "the fake server never answered"
    );
    store
}

/// `CLUSTER SLOTS` of a cluster of one node that owns all the slots.
fn slots_of(port: u16) -> String {
    include_str!("fixtures/replies_01.txt")
        .replace('\n', "\r\n")
        .replace("@port@", &port.to_string())
        .replacen("@_@", &("0".repeat(40)), 1)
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
            script.cursors.lock().extend(words.get(2).cloned());
            next_of(&script.pages)
        }
        "CLIENT" if words.get(1).is_some_and(|word| word == "ID") => next_of(&script.ids),
        "INFO" if words.get(1).is_some_and(|word| word == "server") => next_of(&script.runs),
        _ => None,
    };
    reply.map(|raw| LostAnswer::Reply(raw.into_bytes()))
}

fn lost_answer_reply(script: &Script, name: &str) -> Option<LostAnswer> {
    if script.hang_up_on == Some(name) {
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
        script.looked_up.lock().extend(words.get(1).cloned());
    }
}

/// What `CLUSTER SLOTS` answers: the slots of the row, else one node at `port`.
fn cluster_slots(script: &Script, port: Option<u16>) -> String {
    let handed_over = script.cursors.lock().len() >= 2;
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
    include_str!("fixtures/replies_02.txt")
        .replace('\n', "\r\n")
        .replace("@mode@", mode)
}

/// The refusal of a command that is queued in `MULTI`, if the row has one for it.
fn refused_when_queued(script: &Script, name: &str, lookup: bool) -> Option<String> {
    if script.unknown_queued == Some(name) {
        return Some(format!(
            "-ERR unknown command '{name}', with args beginning with: 'server'\r\n"
        ));
    }
    if script.refused_queued == Some(name) {
        return Some(format!(
            "-NOPERM no permissions to run the '{name}' command\r\n"
        ));
    }
    script.queued.clone().filter(|_| lookup)
}

fn refused_key_when_queued(script: &Script, words: &[String]) -> Option<String> {
    let (needle, err) = script.queued_key_error.as_ref()?;
    words
        .get(1)
        .is_some_and(|key| key.contains(needle))
        .then(|| err.clone())
}

/// What a connection to the scripted server holds between two commands.
#[derive(Default)]
struct Session {
    /// The words of the last login.
    login: Vec<String>,
    /// Connection ID assigned by `Fake::start_as`.
    conn_id: usize,
    /// The commands of the open transaction.
    queued: Option<Vec<Vec<String>>>,
    aborted: bool,
    /// Nothing more is answered.
    silent: bool,
}

impl Session {
    /// The reply that the row puts in place of the usual one. Inside a transaction the line is taken when it runs.
    fn scripted_line(&self, script: &Script, name: &str, words: &[String]) -> Option<LostAnswer> {
        if script.hang_up_on == Some("WRITE_EXEC")
            && name == "EXEC"
            && self.queued.as_ref().is_some_and(|items| !items.is_empty())
        {
            return Some(LostAnswer::Close);
        }
        if let Some((key, raw)) = &script.key_raw
            && words.get(1).is_some_and(|k| k == key)
        {
            if name == "SSCAN" {
                script.scans.fetch_add(1, Ordering::SeqCst);
            }
            return Some(LostAnswer::Reply(raw.clone()));
        }
        self.queued
            .is_none()
            .then(|| queued_reply(script, name, words))
            .flatten()
            .or_else(|| lost_answer_reply(script, name))
    }

    /// The reply to one command, or none when the server stays silent.
    fn reply(
        &mut self,
        script: Script,
        words: Vec<String>,
        cluster: Option<u16>,
    ) -> Option<String> {
        let name = words
            .first()
            .map_or_else(String::new, |w| w.to_ascii_uppercase());
        note_lookup(&script, self.queued.as_ref(), &words);
        self.silent |= script.mute && (name == "MULTI" || is_lookup(&words));
        if self.silent {
            return None;
        }
        Some(match name.as_str() {
            "CLUSTER" if cluster.is_some() => cluster_slots(&script, cluster),
            "HELLO" => hello(cluster.is_some()),
            "INFO" if self.queued.is_none() => {
                "$28\r\n# Replication\r\nrole:master\r\n\r\n".to_owned()
            }
            "PING" => "+PONG\r\n".to_owned(),
            "MULTI" => {
                if let Some(err) = script.multi {
                    return Some(err);
                }
                self.queued = Some(Vec::new());
                self.aborted = false;
                "+OK\r\n".to_owned()
            }
            "DISCARD" => {
                if let Some(err) = script.discard {
                    return Some(err);
                }
                self.queued = None;
                self.aborted = false;
                "+OK\r\n".to_owned()
            }
            "EXEC" => {
                if self.queued.is_none() && script.multi.is_some() {
                    return Some("-ERR EXEC without MULTI\r\n".to_owned());
                }
                return self.exec(script);
            }
            _ => self.command(script, &name, words),
        })
    }

    /// The reply to `EXEC`.
    fn exec(&mut self, script: Script) -> Option<String> {
        if script
            .held_exec
            .as_ref()
            .is_some_and(|execs| execs.fetch_add(1, Ordering::SeqCst) > 0)
        {
            self.silent = true;
            return None;
        }
        let items = self.queued.take().unwrap_or_default();
        Some(
            if !items.is_empty()
                && let Some(raw) = script.nonempty_exec
            {
                raw
            } else if let Some(raw) = script.exec {
                raw
            } else if self.aborted {
                "-EXECABORT Transaction discarded because of previous errors.\r\n".to_owned()
            } else {
                let body: String = items.iter().map(|w| in_transaction(&script, w)).collect();
                format!("*{}\r\n{body}", items.len())
            },
        )
    }

    /// The reply to any other command: queued in a transaction, else answered at once.
    fn command(&mut self, script: Script, name: &str, words: Vec<String>) -> String {
        match (&mut self.queued, is_lookup(&words)) {
            (Some(items), lookup) => {
                let refusal = refused_key_when_queued(&script, &words)
                    .or_else(|| refused_when_queued(&script, name, lookup));
                queue(items, words, refusal.as_ref(), &mut self.aborted)
            }
            (None, true) if scripted(&script, &words) => {
                script.element.unwrap_or_else(|| usual(&words))
            }
            (None, true) | (_, false) => usual(&words),
        }
    }
}

/// The row's script as it stands when a command arrives, after its gate is open and its note is counted.
async fn script_for(shared: &Shared, words: &[String], session: &mut Session) -> Script {
    let script = shared.lock().clone();
    if words
        .first()
        .is_some_and(|w| w.eq_ignore_ascii_case("CLUSTER"))
    {
        script.slots_conns.lock().push(session.conn_id);
    }
    if let Some(mut gate) = script.gate.clone() {
        drop(gate.wait_for(|open| *open).await);
    }
    let name = words.first().map(|w| w.to_ascii_uppercase());
    if matches!(name.as_deref(), Some("HINCRBY" | "ZADD" | "SET")) {
        script.writes.fetch_add(1, Ordering::SeqCst);
    }
    if name.as_deref() == Some("SET") && words.get(1).is_some_and(|key| key.ends_with(":retention"))
    {
        script.notes.fetch_add(1, Ordering::SeqCst);
        session.silent |= script.mute_note;
    }
    if let Some(delay) = script.delay_lookup
        && is_lookup(words)
    {
        tokio::time::sleep(delay).await;
    }
    session.silent |= script.dead;
    script
}

/// Answers one command; false when the connection is to be closed.
#[cfg(test)]
async fn answer(
    socket: &mut TcpStream,
    shared: &Shared,
    session: &mut Session,
    words: Vec<String>,
    cluster: Option<u16>,
) -> bool {
    let script = script_for(shared, &words, session).await;
    let name = words
        .first()
        .map_or_else(String::new, |w| w.to_ascii_uppercase());
    if name == "EXISTS" {
        script.exists_conns.lock().push(session.conn_id);
    }
    if let Some(word) = &script.word {
        if matches!(name.as_str(), "HELLO" | "AUTH") {
            session.login.clone_from(&words);
        }
        if !session.login.contains(word) {
            let refusal = b"-WRONGPASS invalid username-password pair\r\n";
            let login = matches!(name.as_str(), "HELLO" | "AUTH");
            return login && socket.write_all(refusal).await.is_ok();
        }
    } else if name == "HELLO" {
        session.login.clone_from(&words);
    }
    match session.scripted_line(&script, &name, &words) {
        Some(LostAnswer::Close) => return false,
        Some(LostAnswer::Reply(raw)) => return socket.write_all(&raw).await.is_ok(),
        None => {}
    }
    match session.reply(script, words, cluster) {
        Some(reply) => socket.write_all(reply.as_bytes()).await.is_ok(),
        None => true,
    }
}

async fn serve(mut socket: TcpStream, conn_id: usize, shared: Shared, cluster: Option<u16>) {
    let mut pending = Vec::new();
    let mut session = Session {
        conn_id,
        ..Session::default()
    };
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
            if !answer(&mut socket, &shared, &mut session, words, cluster).await {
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

/// A refused login is told when the connect timeout ends.
const QUICK_DIAL: &str = "lookupTimeout: 1s, timeouts: {connect: 2s, io: 1m}";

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

/// A command split by a TCP read is whole only with the terminator of its last payload.
#[rstest]
#[case::no_terminator(b"*1\r\n$4\r\nPING", None)]
#[case::no_line_feed(b"*1\r\n$4\r\nPING\r", None)]
#[case::half_a_payload(b"*1\r\n$4\r\nPI", None)]
#[case::whole(b"*1\r\n$4\r\nPING\r\n", Some(14))]
#[case::whole_and_the_start_of_the_next(b"*1\r\n$4\r\nPING\r\n*1\r\n", Some(14))]
fn a_command_is_whole_only_with_its_last_terminator(
    #[case] bytes: &[u8],
    #[case] used: Option<usize>,
) {
    assert_eq!(parse(bytes).map(|(_, used)| used), used);
}

/// Go `isDenied`: a server that does not know a command or a subcommand refuses it as much as an ACL does, so the
/// check of the store fails for good; another error reply is no refusal.
#[rstest]
#[case::unknown_subcommand(
    "-ERR unknown subcommand 'SMISMEMBER'. Try HELP.\r\n",
    Class::Permission,
    "SMISMEMBER"
)]
#[case::unknown_command(
    "-ERR unknown command 'SMISMEMBER'\r\n",
    Class::Permission,
    "SMISMEMBER"
)]
#[case::another_error("-ERR something broke\r\n", Class::Other, "")]
#[tokio::test]
async fn probe_unknown_command(
    #[case] reply: &str,
    #[case] class: Class,
    #[case] command: &'static str,
) {
    let fake = Fake::start().await;
    let store = connected(store(fake.port, ", atomic: false").await).await;
    store.declare(&semaffore_core::ProbePlan::of(&[
        semaffore_core::ProbeSegment {
            name: "beta".to_owned(),
            snapshot: false,
            hold: false,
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
    assert_eq!(store.probe().await, Check::Failed(class, command));
}

/// Where the scripted server puts its error reply.
#[derive(Clone, Copy)]
enum Place {
    Alone,
    Queued,
    Exec,
}

const CLUSTERDOWN: &str = "-CLUSTERDOWN The cluster is down\r\n";
const UNAUTHENTICATED: &str = "-NOAUTH Authentication required.\r\n";
const LOADING: &str = "-LOADING Valkey is loading the dataset in memory\r\n";
const ERR: &str = "-ERR something broke\r\n";
const READONLY: &str = "-READONLY You can't write against a read only replica.\r\n";
const MOVED_REPLY: &str = "-MOVED 3999 127.0.0.1:6381\r\n";

/// Go `TestProvider_ErrorRepliesAreNeverAnAnswer`: an error reply, as the reply of a command alone, of a command queued
/// in a transaction, or of `EXEC`, answers no lookup, and the next call reads the store again.
#[rstest]
#[case::err_alone(ERR, Place::Alone)]
#[case::err_queued(ERR, Place::Queued)]
#[case::err_at_exec(ERR, Place::Exec)]
#[case::loading_alone(LOADING, Place::Alone)]
#[case::loading_queued(LOADING, Place::Queued)]
#[case::loading_at_exec(LOADING, Place::Exec)]
#[case::readonly_alone(READONLY, Place::Alone)]
#[case::readonly_queued(READONLY, Place::Queued)]
#[case::readonly_at_exec(READONLY, Place::Exec)]
#[case::moved_alone(MOVED_REPLY, Place::Alone)]
#[case::moved_queued(MOVED_REPLY, Place::Queued)]
#[case::moved_at_exec(MOVED_REPLY, Place::Exec)]
#[case::clusterdown_alone(CLUSTERDOWN, Place::Alone)]
#[case::clusterdown_queued(CLUSTERDOWN, Place::Queued)]
#[case::clusterdown_at_exec(CLUSTERDOWN, Place::Exec)]
#[case::noauth_alone(UNAUTHENTICATED, Place::Alone)]
#[case::noauth_queued(UNAUTHENTICATED, Place::Queued)]
#[case::noauth_at_exec(UNAUTHENTICATED, Place::Exec)]
#[case::wrongtype_alone(WRONG_TYPE, Place::Alone)]
#[case::wrongtype_queued(WRONG_TYPE, Place::Queued)]
#[case::wrongtype_at_exec(WRONG_TYPE, Place::Exec)]
#[tokio::test]
async fn an_error_reply_is_never_an_answer(#[case] raw: &str, #[case] place: Place) {
    let extra = match place {
        Place::Alone => ", atomic: false",
        Place::Queued | Place::Exec => ", atomic: true",
    };
    let fake = Fake::start().await;
    let segments = segments(connected(store(fake.port, extra).await).await);
    let raw = Some(raw.to_owned());
    fake.set(match place {
        Place::Alone => Script {
            element: raw,
            ..Script::default()
        },
        Place::Queued => Script {
            queued: raw,
            ..Script::default()
        },
        Place::Exec => Script {
            exec: raw,
            ..Script::default()
        },
    });
    let wanted = [("beta", "alice"), ("beta", "nobody")];
    assert_eq!(
        ask(&segments, &wanted).await,
        (all(&wanted, (SegmentState::Unknown, true)), true)
    );
    fake.set(Script::default());
    let healed = vec![
        (("beta", "alice"), (SegmentState::Member, false)),
        (("beta", "nobody"), (SegmentState::NotMember, false)),
    ];
    assert_eq!(
        ask(&segments, &wanted).await,
        (healed, false),
        "the next call reads the store again"
    );
}

const SET_AND_KEYS: &[(&str, &str)] = &[("beta", "alice"), ("flags", "alice")];

/// Go `TestContainsFailures`, the shape rows: a reply that is no reply of its command means the stream cannot be
/// trusted, so every lookup of the call fails, also the ones whose own reply was well formed. Go's row "a list with a
/// value that is not 0 or 1" has no row here: GLIDE turns every integer of an `SMISMEMBER` reply into a boolean before
/// the relay sees it, so the value 7 cannot be told from 1 (the count of an `EXISTS` reaches the relay as it is).
#[rstest]
#[case::a_reply_of_the_wrong_type("+OK\r\n", SET_AND_KEYS, false)]
#[case::a_reply_of_the_wrong_type_in_a_transaction("+OK\r\n", SET_AND_KEYS, true)]
#[case::a_count_that_is_not_0_or_1(":7\r\n", &[("flags", "alice")], false)]
#[case::a_count_that_is_not_0_or_1_in_a_transaction(":7\r\n", &[("flags", "alice")], true)]
#[case::a_list_of_the_wrong_length_alone("*1\r\n:1\r\n", &[("beta", "alice"), ("beta", "carol")], false)]
#[case::a_list_of_the_wrong_length("*1\r\n:1\r\n", &[("beta", "alice"), ("beta", "carol")], true)]
#[case::a_stream_that_does_not_parse("?garbage\r\n", SET_AND_KEYS, false)]
#[case::a_stream_that_does_not_parse_in_a_transaction("?garbage\r\n", SET_AND_KEYS, true)]
#[tokio::test]
async fn a_reply_of_the_wrong_shape_fails_the_whole_call(
    #[case] element: &str,
    #[case] wanted: &[(&'static str, &'static str)],
    #[case] atomic: bool,
) {
    let fake = Fake::start().await;
    let extra = format!(", atomic: {atomic}");
    let segments = segments(connected(store(fake.port, &extra).await).await);
    fake.set(Script {
        element: Some(element.to_owned()),
        ..Script::default()
    });
    assert_eq!(
        ask(&segments, wanted).await,
        (all(wanted, (SegmentState::Unknown, true)), true)
    );
}

/// Go `TestContainsFailures`, row "server down": nothing listens, so every lookup is unknown and failed.
#[rstest]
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
#[rstest]
#[case::plain(", atomic: false")]
#[case::in_a_transaction(", atomic: true")]
#[tokio::test]
async fn a_malformed_reply_on_one_cluster_group_fails_the_whole_call(#[case] extra: &str) {
    let wanted = [("beta", "alice"), ("gamma", "alice")];
    let fake = Fake::start_as(true).await;
    let segments = segments(connected(store_in_cluster(fake.port, extra).await).await);
    fake.set(Script {
        element: Some("+OK\r\n".to_owned()),
        only_key: Some("beta"),
        ..Script::default()
    });
    assert_eq!(
        ask(&segments, &wanted).await,
        (all(&wanted, (SegmentState::Unknown, true)), true)
    );
    fake.set(Script::default());
    assert_eq!(
        ask(&segments, &wanted).await,
        (all(&wanted, (SegmentState::Member, false)), false),
        "the next call reads the store again"
    );
}

/// `CLUSTER SLOTS` of two nodes: the first owns the slots up to `end`, the second the rest.
fn split_slots(first: u16, second: u16, end: u16) -> String {
    let range = |from: u16, to: u16, port: u16, id: char| {
        include_str!("fixtures/replies_03.txt")
            .replace('\n', "\r\n")
            .replace("@from@", &from.to_string())
            .replace("@to@", &to.to_string())
            .replace("@port@", &port.to_string())
            .replacen("@_@", &(id.to_string().repeat(40)), 1)
    };
    format!(
        "*2\r\n{}{}",
        range(0, end, first, '0'),
        range(end.saturating_add(1), 16383, second, '1')
    )
}

/// A group that is never answered holds no other back: with more slot groups than may be in flight at once, every
/// other group and the plain one are still sent and answered inside the one `lookupTimeout`.
#[rstest]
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
            self.0.lock().push(class);
        }
    }

    fn fail(&mut self, _: &str) {}

    fn ok(&mut self) {}
}

/// The plain lookups of a node that never answers end with the lookup timeout; those of the other node are answered
/// (semaphore `DoMulti`: a reply or an error for each command), whatever `atomic` says.
#[rstest]
#[case::atomic(", atomic: true")]
#[case::not_atomic(", atomic: false")]
#[tokio::test]
async fn a_silent_node_leaves_the_plain_lookups_of_the_other_node_answered(#[case] atomic: &str) {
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
    assert_eq!(unanswered, on_silent, "{got:?}");
    let classes = classes.0.lock();
    assert_eq!(*classes, ["timeout"], "a batch at its deadline");
}

/// A dial refused with `NOPERM` is no refusal of a write: the counts stay owed and the retentions note stays due, and
/// the flush after the connection is made writes it once (semaphore `announceOnce` runs after a dial that succeeded).
#[rstest]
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
    tokio::time::timeout(semaffore_testhelpers::test_timeout(), async {
        while notes.load(Ordering::SeqCst) == 0 {
            // the reply to the flush itself is not the matter here: the fake does not answer it as a server does
            let _ = sink.export(&records, 0).await;
            tokio::task::yield_now().await;
        }
    })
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
#[rstest]
#[tokio::test]
async fn a_retentions_note_is_not_tried_while_the_store_does_not_answer() {
    let fake = Fake::start().await;
    let script = Script {
        hang_up_on: Some("EXEC"),
        ..Script::default()
    };
    fake.set(script.clone());
    let (sink, _) = usage_sink(fake.port).await;
    let got = sink.export(&one_use(), 0).await;
    assert!(got.is_err(), "the transaction has no answer: {got:?}");
    assert_eq!(script.notes.load(Ordering::SeqCst), 0, "during the outage");
    fake.set(Script {
        hang_up_on: None,
        ..script.clone()
    });
    let noted = wait_until(Duration::from_millis(10), async || {
        let _ = sink.export(&one_use(), 0).await;
        script.notes.load(Ordering::SeqCst) > 0
    })
    .await;
    assert!(noted, "once the store answers");
    assert_eq!(script.notes.load(Ordering::SeqCst), 1);
}

/// The node of the retentions note never answers it, the node of the flag set is healthy. semaphore `announceOnce`: the
/// note is tried once for a connection, its failure told in one line and never retried; here no flush waits for it.
#[rstest]
#[case::the_note_is_still_unanswered(SILENT_TIMEOUTS, false)]
#[case::the_note_has_failed("lookupTimeout: 1s, timeouts: {connect: 1m, io: 1s}", true)]
#[tokio::test]
async fn an_unanswered_retentions_note_is_tried_once_and_takes_no_time_from_a_flush(
    #[case] timeouts: &str,
    // the note runs out its time while the row runs
    #[case] fails: bool,
) {
    let note = slot_of("semaphore:usage:v1:retention");
    let end = 8191;
    let set = (0..1000)
        .map(|n| format!("set-{n}"))
        .find(|set| (slot_of(set) <= end) != (note <= end))
        .unwrap();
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
    let store = connected(store_in_cluster_with(healthy.port, timeouts, "").await).await;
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
            let export = sink.export(&records, index);
            let got = semaffore_testhelpers::within_test_timeout("flush", export)
                .await
                .unwrap();
            assert_eq!(got, Ok(()), "chunk {index}");
        }
    };
    flush().await;
    let arrived = wait_until(Duration::from_millis(10), async || {
        script.notes.load(Ordering::SeqCst) > 0
    })
    .await;
    assert!(arrived);
    if fails {
        let told = wait_until(Duration::from_millis(10), async || {
            log.lines_with("cannot write its retentions note") > 0
        })
        .await;
        assert!(told, "{}", log.text());
    }
    flush().await;
    assert_eq!(script.notes.load(Ordering::SeqCst), 1);
    let lines = log.lines_with("cannot write its retentions note");
    assert_eq!(lines, usize::from(fails));
}

/// A relay whose only flush is the one at shutdown still sends its retentions note: that flush waits for it, within
/// `drainTimeout`. Here the node never answers it, so the wait ends when the write of it fails.
#[rstest]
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
    let stopped = CancellationToken::new();
    stopped.cancel();
    flusher.run(&ManualWaiter::new(), stopped).await;
    assert_eq!(script.notes.load(Ordering::SeqCst), 1);
    assert_eq!(
        log.lines_with("cannot write its retentions note"),
        1,
        "{}",
        log.text()
    );
}

/// The panic of the task of the note is told at the finish, and its payload, which panics as it is dropped, does not
/// reach the caller.
#[rstest]
#[tokio::test]
async fn a_note_task_that_throws_a_bomb_is_told_at_the_finish() {
    let fake = Fake::start().await;
    fake.set(Script {
        mute_note: true,
        ..Script::default()
    });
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
    panic_at_logs("cannot write its retentions note", vec![Box::new(Bomb)]);
    let records = one_use();
    let export = sink.export(&records, 0);
    let got = semaffore_testhelpers::within_test_timeout("flush", export)
        .await
        .unwrap();
    assert_eq!(got, Ok(()));
    let finish = AssertUnwindSafe(sink.finish()).catch_unwind();
    let finished = semaffore_testhelpers::within_test_timeout("finish", finish)
        .await
        .unwrap();
    assert!(finished.is_ok(), "the payload was dropped in the open");
    assert_eq!(log.lines_with("a task of the valkey store panicked"), 1);
}

/// semaphore `resolve`: what the read of the delivery marker says about a transaction whose answer was lost. A refusal
/// by the access rules gives the attempt up as not applied; any other error keeps it open.
#[rstest]
#[case::the_access_rules_refuse_the_read(
    "-NOPERM this user has no permissions to run the 'get' command\r\n",
    0,
    (Settlement::NotApplied, 0)
)]
#[case::the_marker_key_holds_another_type(WRONG_TYPE, 0, (Settlement::Unknown, 1))]
#[case::the_server_is_loading("-LOADING Valkey is loading the dataset in memory\r\n", 0, (Settlement::Unknown, 1))]
#[case::no_marker("$-1\r\n", 0, (Settlement::NotApplied, 0))]
#[case::the_marker_of_another_attempt("$5\r\nrow-0\r\n", 0, (Settlement::NotApplied, 0))]
#[case::no_marker_after_its_safe_age("$-1\r\n", 86_400, (Settlement::Expired, 0))]
#[tokio::test]
async fn a_lost_transaction_is_settled_by_the_reply_to_the_marker_read(
    #[case] reply: &str,
    #[case] later: i64,
    #[case] want: (Settlement, usize),
) {
    let fake = Fake::start().await;
    let gets = Arc::new(AtomicUsize::new(0));
    fake.set(Script {
        hang_up_on: Some("WRITE_EXEC"),
        get: Some(reply.to_owned()),
        gets: Arc::clone(&gets),
        ..Script::default()
    });
    let (sink, now) = usage_sink(fake.port).await;
    let got = sink.export(&one_use(), 0).await;
    let Err(UsageError::Lost(attempt)) = got else {
        panic!("the answer was not lost: {got:?}");
    };
    now.fetch_add(later, Ordering::SeqCst);
    // until the connection is back the read does not reach the server
    let guard = semaffore_testhelpers::test_timeout();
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
    assert_eq!((settled.unwrap(), sink.open_attempts()), want);
}

/// A batch whose answer was lost and cannot be settled: `onExhausted: drop` gives it up and the sink forgets its
/// attempt, `keep` holds both for the next flush.
#[rstest]
#[case::drop(OnExhausted::Drop, (1, 0, 0))]
#[case::keep(OnExhausted::Keep, (0, 1, 1))]
#[tokio::test]
async fn open_attempts(
    #[case] on_exhausted: OnExhausted,
    // dropped, owed, open attempts
    #[case] want: (i64, i64, usize),
) {
    let fake = Fake::start().await;
    fake.set(Script {
        hang_up_on: Some("WRITE_EXEC"),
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
    settings.retry.on_exhausted = on_exhausted;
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
    assert_eq!(
        (
            flusher.state().usage_dropped,
            flusher.owed_count(),
            sink.open_attempts()
        ),
        want
    );
}

/// The try of a refused transaction is a task of the store: the close ends it and waits for it, so the try has ended
/// (and is counted) when the close returns.
#[rstest]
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
    assert_eq!(
        store.transaction_enabled(),
        Some(false),
        "the transaction was refused"
    );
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
#[rstest]
#[case::an_invalid_member_beside_a_valid_one(&[b"$1\r\n\xff\r\n".as_slice(), b"$3\r\nada\r\n".as_slice()], 0, [SegmentState::NotMember, SegmentState::Member])]
#[case::only_an_invalid_member_the_set_is_there(&[b"$1\r\n\xff\r\n".as_slice()], 0, [SegmentState::NotMember, SegmentState::NotMember])]
#[case::a_simple_string(&[b"+ada\r\n".as_slice()], 0, [SegmentState::NotMember, SegmentState::Member])]
#[case::an_integer(&[b"$3\r\nada\r\n".as_slice(), b":7\r\n".as_slice()], 1, [SegmentState::Unknown, SegmentState::Unknown])]
#[case::a_nil(&[b"$-1\r\n".as_slice()], 1, [SegmentState::Unknown, SegmentState::Unknown])]
#[case::a_list(&[b"*0\r\n".as_slice()], 1, [SegmentState::Unknown, SegmentState::Unknown])]
#[tokio::test]
async fn a_scanned_member_is_never_rewritten_and_must_be_a_string(
    #[case] items: &[&[u8]],
    #[case] failed: usize,
    #[case] want: [SegmentState; 2],
) {
    let fake = Fake::start().await;
    fake.set(Script {
        scan: Some(one_page(items)),
        ..Script::default()
    });
    let yaml = "segments:\n  - {name: held, connection: v, mode: snapshot, missingKey: unknown, onError: unknown, version: {value: \"1\"}}\n";
    let segments = held(connected(store(fake.port, "").await).await, yaml);
    segments.follow_meta().await;
    assert_eq!(segments.refresh().await, failed);
    let (seen, _) = ask(&segments, &[("held", "\u{fffd}"), ("held", "ada")]).await;
    let got: Vec<SegmentState> = seen.into_iter().map(|(_, (state, _))| state).collect();
    assert_eq!(got, want);
}

/// The segments of a definitions document on one client, with no prefix and no cache.
fn held(client: Arc<dyn Store>, yaml: &str) -> Segments {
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

/// A snapshot segment with no version, read in full at every refresh.
fn unversioned(client: Arc<dyn Store>) -> Segments {
    held(
        client,
        "segments:\n  - {name: held, connection: v, mode: snapshot, missingKey: unknown, onError: unknown}\n",
    )
}

/// Go `scanPage`: a page that is not a cursor of digits and a list of strings, or a cursor that comes back, is refused
/// whole and the last good members stay; no refused cursor is ever sent back.
#[rstest]
#[case::the_reply_is_not_an_array(":1\r\n", 1)]
#[case::three_parts(include_str!("fixtures/replies_04.txt"), 1)]
#[case::the_cursor_is_not_a_string("*2\r\n:0\r\n*0\r\n", 1)]
#[case::the_cursor_is_not_a_number("*2\r\n$3\r\nabc\r\n*0\r\n", 1)]
#[case::the_cursor_has_a_sign("*2\r\n$2\r\n+5\r\n*0\r\n", 1)]
#[case::the_items_are_not_a_list("*2\r\n$1\r\n0\r\n:1\r\n", 1)]
#[case::an_item_is_not_a_string("*2\r\n$1\r\n0\r\n*2\r\n$3\r\nbob\r\n:1\r\n", 1)]
#[case::the_cursor_comes_back("*2\r\n$1\r\n7\r\n*0\r\n", 2)]
#[tokio::test]
async fn a_refused_scan_page_keeps_the_last_good_members(
    #[case] reply: &str,
    #[case] sends: usize,
) {
    let fake = Fake::start().await;
    fake.set(Script {
        scan: Some(one_page(&[b"$3\r\nada\r\n"])),
        ..Script::default()
    });
    let segments = unversioned(connected(store(fake.port, "").await).await);
    // as the relay: the metadata is read first
    segments.follow_meta().await;
    assert_eq!(segments.refresh().await, 0);
    let scans = Arc::new(AtomicUsize::new(0));
    let wire = reply.replace("\r\n", "\n").replace('\n', "\r\n");
    fake.set(Script {
        scan: Some(wire.into_bytes()),
        scans: Arc::clone(&scans),
        ..Script::default()
    });
    let unread = watch_pass(&segments, "v", Due::ALL, None).await;
    let (seen, _) = ask(&segments, &[("held", "ada"), ("held", "bob")]).await;
    let got: Vec<SegmentState> = seen.into_iter().map(|(_, (state, _))| state).collect();
    assert_eq!(
        (unread, scans.load(Ordering::SeqCst), got),
        (
            1,
            sends,
            vec![SegmentState::Member, SegmentState::NotMember]
        )
    );
}

/// Go `scanPage` reads the cursor with `ParseUint`: a simple string and leading zeros are the number they spell.
#[rstest]
#[case::a_simple_string("*2\r\n+0\r\n*1\r\n$3\r\nada\r\n")]
#[case::leading_zeros("*2\r\n$2\r\n00\r\n*1\r\n$3\r\nada\r\n")]
#[tokio::test]
async fn members_of_a_spelled_cursor(#[case] reply: &str) {
    let fake = Fake::start().await;
    fake.set(Script {
        scan: Some(reply.as_bytes().to_vec()),
        ..Script::default()
    });
    let client = connected(store(fake.port, "").await).await;
    assert_eq!(client.members("k").await, Ok(Some(found(&["ada"]))));
}

/// semaphore compares the bytes of a version key: two values that differ in bytes that are no UTF-8 are two versions.
#[rstest]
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
    let mut versions = HashSet::new();
    for value in values {
        fake.set(Script {
            raw: Some(("GET", value.to_vec())),
            ..Script::default()
        });
        let version = client.version("ver").await.unwrap().unwrap();
        versions.insert(version);
    }
    assert_eq!(versions.len(), values.len(), "{versions:?}");
}

/// Go `time.Parse(time.RFC3339Nano)` on the time of the metadata: no second 60, and no time without colons.
#[rstest]
#[case::second_59("2026-12-31T23:59:59Z", Some("2026-12-31T23:59:59Z"))]
#[case::a_comma_fraction("2026-12-31T23:59:59,5Z", Some("2026-12-31T23:59:59.5Z"))]
#[case::second_60("2026-12-31T23:59:60Z", None)]
#[case::second_60_with_an_offset("2026-12-31T23:59:60.5+01:00", None)]
#[case::no_colons("2026-12-31T235959+00:00", None)]
#[tokio::test]
async fn metadata_time(
    #[case] time: &str,
    // the time as it is read; `None` for a hash that is bad
    #[case] read: Option<&str>,
) {
    let fake = Fake::start().await;
    let client = connected(store(fake.port, "").await).await;
    let hash = include_str!("fixtures/replies_05.txt")
        .replace('\n', "\r\n")
        .replacen("@_@", &(time.len()).to_string(), 1)
        .replacen("@_@", time, 1);
    // one command in the pipeline: the reply is the hash alone
    let reply = hash.strip_prefix("*1\r\n").unwrap().as_bytes().to_vec();
    fake.set(Script {
        raw: Some(("HMGET", reply)),
        ..Script::default()
    });
    let got = client.metadata(&["m".to_owned()]).await.unwrap();
    let want = read.map_or(MetaRead::Bad(MetaFault::Unreadable("updatedAt")), |time| {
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
    assert_eq!(got, vec![want]);
}

/// A scan fails at `MaxScanPages` pages (more than the wire rows can send; Go `scanSet`), and at once at a cursor it
/// has returned before, which would never end (semaphore stops the shortest such loop, `ErrCursorLoop`).
/// The page count in the want tells the second 7 of the loop from the first.
#[rstest]
#[case::a_scan_stops_at_the_page_limit(1.., (MAX_SCAN_PAGES, StoreError::Protocol))]
#[case::a_longer_cursor_loop_fails_at_the_first_cursor_that_returns([7, 8, 9, 7], (4, StoreError::CursorLoop))]
fn page_cursors_it_must_not_follow(
    #[case] cursors: impl IntoIterator<Item = u64>,
    #[case] want: (usize, StoreError),
) {
    let mut scan = Scan::default();
    let mut end = None;
    for (at, cursor) in cursors.into_iter().enumerate() {
        let page = ValkeyValue::Array(vec![
            ValkeyValue::SimpleString(cursor.to_string()),
            ValkeyValue::Array(Vec::new()),
        ]);
        match std::mem::take(&mut scan).page(page) {
            Ok(Step::More(next)) => scan = next,
            last => {
                end = Some((at.saturating_add(1), last));
                break;
            }
        }
    }
    let (pages, error) = want;
    assert_eq!(end, Some((pages, Err(error))));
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
            self.0.lock().push(*failed);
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
#[rstest]
#[case::no_redirect(None, 2)]
#[case::one_command_is_moved(Some("MOVED"), 3)]
#[case::one_command_is_asked_for(Some("ASK"), 3)]
#[tokio::test]
async fn plain_lookups_are_one_request_for_each_node_and_a_redirect_retries_its_command_alone(
    #[case] redirect: Option<&str>,
    #[case] sends: u64,
) {
    let end = 8191;
    // the one key of the first node that the script redirects: no other key holds this text
    let only: &'static str = "plain-moved";
    let moved = (0..1000)
        .map(|n| format!("{only}-{n}"))
        .find(|key| slot_of(key) <= end)
        .unwrap();
    let (first, second) = (Fake::start_as(true).await, Fake::start_as(true).await);
    let slots = Some(split_slots(first.port, second.port, end));
    let (on_first, on_second) = (Arc::default(), Arc::default());
    first.set(Script {
        slots: slots.clone(),
        looked_up: Arc::clone(&on_first),
        only_key: Some(only),
        element: redirect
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
    told.0.lock().clear();
    let got = store.round_trip(&commands).await.unwrap();
    let got: Vec<Reply> = got.into_iter().filter_map(Result::ok).collect();
    assert_eq!(got, want);
    assert_eq!(store.lookup_sends(), sends);
    let failed = told.0.lock().clone();
    assert!(!failed.is_empty() && !failed.contains(&true), "{failed:?}");
    let arrived = |seen: &Arc<Mutex<Vec<String>>>| {
        let mut seen = seen.lock().clone();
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
        if redirect.is_some() {
            owned.push(moved.clone());
        }
        owned.sort_unstable();
        owned
    };
    assert_eq!(arrived(&on_first), owned(true), "first");
    assert_eq!(arrived(&on_second), owned(false), "second");
}

fn scan_reply(cursor: &str, member: &str) -> String {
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
    cluster: bool,
    /// The one slot range names no host, so the node has no client of its own.
    unnamed: bool,
    /// The slot has another primary after the second page.
    handed_over: bool,
    ids: &'static [&'static str],
    runs: &'static [char],
    pages: Vec<String>,
    want: (Result<Option<Members>, StoreError>, &'static [&'static str]),
}

/// A standalone server that keeps its run id.
fn scan_of(
    ids: &'static [&'static str],
    pages: Vec<String>,
    want: (Result<Option<Members>, StoreError>, &'static [&'static str]),
) -> ScanRow {
    ScanRow {
        cluster: false,
        unnamed: false,
        handed_over: false,
        ids,
        runs: &[],
        pages,
        want,
    }
}

/// A scan that ends with these members.
fn found(members: &[&str]) -> Members {
    members.iter().collect()
}

/// The scan that started again and read the second copy of the set.
fn started_again() -> (Result<Option<Members>, StoreError>, &'static [&'static str]) {
    (Ok(Some(found(&["bob", "cyd"]))), &["0", "5", "0", "5"])
}

/// Both pages of one scan.
fn both(
    cursors: &'static [&'static str],
) -> (Result<Option<Members>, StoreError>, &'static [&'static str]) {
    (Ok(Some(found(&["ada", "bob"]))), cursors)
}

fn moved_once() -> Vec<String> {
    vec![
        scan_reply("5", "ada"),
        MOVED.to_owned(),
        scan_reply("5", "bob"),
        scan_reply("0", "cyd"),
    ]
}

/// The second page of a scan that another server or connection answers.
fn lost_then_again() -> Vec<String> {
    vec![
        scan_reply("5", "ada"),
        scan_reply("0", "lost"),
        scan_reply("5", "bob"),
        scan_reply("0", "cyd"),
    ]
}

fn two_pages() -> Vec<String> {
    vec![scan_reply("5", "ada"), scan_reply("0", "bob")]
}

/// A cursor means something only to the server that gave it: a scan that meets another one starts again from the first
/// page, three times in all, and a refusal of the command ends it at once.
#[rstest]
// A server that changes, or says who it is in another way.
#[case::moved_at_the_second_page(scan_of(SAME_ID, moved_once(), started_again()))]
#[case::moved_at_the_second_page_in_a_cluster(ScanRow {
    cluster: true,
    ..scan_of(SAME_ID, moved_once(), started_again())
})]
#[case::another_connection_at_the_second_page(scan_of(
    &[":7\r\n", ":8\r\n", ":8\r\n", ":8\r\n"],
    lost_then_again(),
    started_again()
))]
#[case::moved_every_time(scan_of(
    SAME_ID,
    vec![MOVED.to_owned(); 4],
    (Err(StoreError::Protocol), &["0", "0", "0"])
))]
#[case::a_refusal_at_the_second_page(scan_of(
    SAME_ID,
    vec![scan_reply("5", "ada"), "-WRONGTYPE no\r\n".to_owned()],
    (Err(StoreError::WrongType), &["0", "5"])
))]
#[case::a_user_that_may_not_ask_the_connection_id(ScanRow {
    runs: &['a', 'a'],
    ..scan_of(&["-NOPERM no\r\n"], two_pages(), both(&["0", "5"]))
})]
// Who answered, and a slot whose owner has no client.
#[case::a_passing_error_to_the_connection_id_keeps_the_check(ScanRow {
    runs: &['a'],
    ..scan_of(
        &["-BUSY running a script\r\n", ":7\r\n", ":8\r\n", ":8\r\n"],
        lost_then_again(),
        started_again()
    )
})]
#[case::the_same_connection_id_on_another_server(ScanRow {
    runs: &['a', 'b', 'b', 'b'],
    ..scan_of(SAME_ID, lost_then_again(), started_again())
})]
#[case::asked_at_the_first_page_for_a_node_with_no_client(ScanRow {
    cluster: true,
    runs: &['a', 'a', 'a'],
    ..scan_of(
        SAME_ID,
        vec![ASK.to_owned(), scan_reply("5", "ada"), scan_reply("0", "bob")],
        both(&["0", "0", "5"])
    )
})]
#[case::asked_at_the_second_page(ScanRow {
    cluster: true,
    ..scan_of(
        SAME_ID,
        vec![
            scan_reply("5", "lost"),
            ASK.to_owned(),
            scan_reply("5", "bob"),
            scan_reply("0", "cyd"),
        ],
        started_again()
    )
})]
#[case::a_slot_range_with_no_host_is_scanned_by_the_cluster_client(ScanRow {
    cluster: true,
    unnamed: true,
    runs: &['a', 'a'],
    ..scan_of(&[], two_pages(), both(&["0", "5"]))
})]
#[case::the_cluster_client_with_no_run_id_reads_every_page(ScanRow {
    cluster: true,
    unnamed: true,
    ..scan_of(&[], two_pages(), both(&["0", "5"]))
})]
#[case::the_slot_has_another_primary_after_the_last_page(ScanRow {
    cluster: true,
    unnamed: true,
    handed_over: true,
    runs: &['a', 'a', 'a', 'a'],
    ..scan_of(&[], lost_then_again(), started_again())
})]
#[case::another_server_answers_the_cluster_client(ScanRow {
    cluster: true,
    unnamed: true,
    runs: &['a', 'b', 'b', 'b'],
    ..scan_of(&[], lost_then_again(), started_again())
})]
#[tokio::test]
async fn a_scan_never_takes_a_cursor_to_another_server(#[case] row: ScanRow) {
    let fake = Fake::start_as(row.cluster).await;
    let cursors = Arc::new(Mutex::new(Vec::new()));
    let queue = |items: Vec<String>| Arc::new(Mutex::new(VecDeque::from(items)));
    let run = |id: char| {
        let body = format!("# Server\r\nrun_id:{id}\r\n");
        format!("${}\r\n{body}\r\n", body.len())
    };
    let unnamed = |node: &str| {
        include_str!("fixtures/replies_06.txt")
            .replace('\n', "\r\n")
            .replacen("@_@", &(fake.port).to_string(), 1)
            .replacen("@_@", &(node.repeat(40)), 1)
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
    let sent = cursors.lock().clone();
    assert_eq!(
        (got, sent.iter().map(String::as_str).collect::<Vec<_>>()),
        (row.want.0, row.want.1.to_vec())
    );
}

/// A user that may run neither command that names the server reads a set that one page holds: it cannot come from two
/// servers.
#[rstest]
#[case::one_server(false)]
#[case::the_client_of_a_cluster_node(true)]
#[tokio::test]
async fn a_set_of_one_page_needs_no_command_that_names_the_server(#[case] cluster: bool) {
    let fake = Fake::start_as(cluster).await;
    fake.set(Script {
        scan: Some(one_page(&[b"$3\r\nada\r\n"])),
        ids: Arc::new(Mutex::new(VecDeque::from(vec![NO.to_owned(); 8]))),
        runs: Arc::new(Mutex::new(VecDeque::from(vec![NO.to_owned(); 8]))),
        ..Script::default()
    });
    let client = if cluster {
        connected(store_in_cluster(fake.port, "").await).await
    } else {
        connected(store(fake.port, "").await).await
    };
    assert_eq!(client.members("k").await, Ok(Some(found(&["ada"]))));
}

/// Who a user refused both commands that name the server reads with.
#[derive(Clone, Copy)]
enum Unnamed {
    Server,
    Node,
    /// The cluster client, for a node `CLUSTER SLOTS` names no host for.
    ClusterClient,
}

/// A user that may run neither command that names the server reads sets of one page and of several, as before and as
/// semaphore does, and is told once for the connection that the pages cannot be proven to come from one server.
#[rstest]
#[case::one_server_one_page(Unnamed::Server, false, "INFO")]
#[case::one_server_two_pages(Unnamed::Server, true, "INFO")]
#[case::node_client_one_page(Unnamed::Node, false, "INFO")]
#[case::node_client_two_pages(Unnamed::Node, true, "INFO")]
#[case::cluster_client_one_page(Unnamed::ClusterClient, false, "INFO, MULTI and EXEC")]
#[case::cluster_client_two_pages(Unnamed::ClusterClient, true, "INFO, MULTI and EXEC")]
#[tokio::test]
async fn a_user_that_nothing_names_the_server_to_reads_and_is_told_once(
    #[case] by: Unnamed,
    #[case] several: bool,
    #[case] grant: &str,
) {
    let log = capture_logs();
    let cluster = !matches!(by, Unnamed::Server);
    let fake = Fake::start_as(cluster).await;
    let slots = include_str!("fixtures/replies_06.txt")
        .replace('\n', "\r\n")
        .replacen("@_@", &(fake.port).to_string(), 1)
        .replacen("@_@", &("0".repeat(40)), 1);
    let refused = || Arc::new(Mutex::new(VecDeque::from(vec![NO.to_owned(); 8])));
    let pages = if several {
        two_pages()
    } else {
        vec![scan_reply("0", "ada")]
    };
    let script = |pages: &[String]| Script {
        slots: matches!(by, Unnamed::ClusterClient).then(|| slots.clone()),
        ids: refused(),
        runs: refused(),
        pages: Arc::new(Mutex::new(VecDeque::from(pages.to_vec()))),
        ..Script::default()
    };
    fake.set(script(&pages));
    let client = if cluster {
        connected(store_in_cluster(fake.port, "").await).await
    } else {
        connected(store(fake.port, "").await).await
    };
    let want: &[&str] = if several { &["ada", "bob"] } else { &["ada"] };
    for _ in 0..3 {
        fake.set(script(&pages));
        assert_eq!(client.members("k").await, Ok(Some(found(want))));
    }
    assert_eq!(
        (
            log.lines_with("cannot tell whether every page"),
            log.lines_with(&format!("grant=\"{grant}\""))
        ),
        (1, 1),
        "{}",
        log.text()
    );
}

/// A connection that is opened again is asked the naming commands once more, so a grant made meanwhile is used.
#[rstest]
#[tokio::test]
async fn a_connection_opened_again_is_asked_who_answers_again() {
    let fake = Fake::start().await;
    let refused = || Arc::new(Mutex::new(VecDeque::from(vec![NO.to_owned(); 8])));
    let one = || Some(one_page(&[b"$3\r\nada\r\n"]));
    fake.set(Script {
        ids: refused(),
        runs: refused(),
        scan: one(),
        ..Script::default()
    });
    let client = connected(store(fake.port, ", atomic: true").await).await;
    assert_eq!(client.members("k").await, Ok(Some(found(&["ada"]))));
    fake.set(Script {
        hang_up_on: Some("EXEC"),
        ..Script::default()
    });
    let commands = [Command::Exists {
        key: "k".to_owned(),
    }];
    for _ in 0..2 {
        drop(client.round_trip(&commands).await);
    }
    let ids = refused();
    fake.set(Script {
        ids: Arc::clone(&ids),
        scan: one(),
        ..Script::default()
    });
    let again = wait_until(Duration::from_millis(10), async || client.reconnects() > 0);
    assert!(again.await, "the connection was never opened again");
    assert_eq!(client.members("k").await, Ok(Some(found(&["ada"]))));
    assert_eq!(ids.lock().len(), 7, "`CLIENT ID` was not asked again");
}

/// What one row of [`a_refused_probe_command_is_no_failed_call`] refuses.
#[derive(Default)]
struct Refusal {
    /// The one slot range names no host, so the cluster client scans, in a transaction.
    unnamed: bool,
    id: Option<&'static str>,
    run: Option<&'static str>,
    multi: bool,
    queued: Option<&'static str>,
    /// `queued` is refused as unknown to the server.
    unknown: bool,
}

const NO: &str = "-NOPERM no\r\n";

/// A user that may not run a command that only names the server still reads the page: with one server's client the
/// call is not a failed one, and the refusal is logged once. In a transaction the refusal aborts the page, which is a
/// failed call, once: the page is asked again without, and no later scan of the store asks (issue #368).
#[rstest]
#[case::client_id(Refusal { id: Some(NO), ..Refusal::default() }, 2, (["0", "0"].as_slice(), [false, false].as_slice(), 1))]
#[case::info(Refusal { run: Some(NO), ..Refusal::default() }, 2, (["0", "0"].as_slice(), [false, false].as_slice(), 1))]
#[case::info_in_a_transaction(
    Refusal { unnamed: true, queued: Some("INFO"), ..Refusal::default() },
    2,
    (["0", "0"].as_slice(), [true, false, false].as_slice(), 1)
)]
#[case::info_unknown_in_a_transaction(
    Refusal { unnamed: true, unknown: true, ..Refusal::default() },
    2,
    (["0", "0"].as_slice(), [true, false, false].as_slice(), 1)
)]
// the refused `MULTI` leaves the `SSCAN` to run on its own
#[case::multi(
    Refusal { unnamed: true, multi: true, ..Refusal::default() },
    3,
    (["0", "0", "0"].as_slice(), [true, false, false].as_slice(), 1)
)]
#[tokio::test]
async fn a_refused_probe_command_is_no_failed_call(
    #[case] case: Refusal,
    #[case] pages: usize,
    // the cursors of two scans, what the timer was told of their calls, and the refusals logged
    #[case] want: (&'static [&'static str], &'static [bool], usize),
) {
    const NO_MULTI: &str = "-NOPERM no permissions to run the 'multi' command\r\n";
    let log = capture_logs();
    let fake = Fake::start_as(case.unnamed).await;
    let cursors = Arc::new(Mutex::new(Vec::new()));
    let queue = |items: Vec<String>| Arc::new(Mutex::new(VecDeque::from(items)));
    let slots = include_str!("fixtures/replies_06.txt")
        .replace('\n', "\r\n")
        .replacen("@_@", &(fake.port).to_string(), 1)
        .replacen("@_@", &("0".repeat(40)), 1);
    fake.set(Script {
        slots: case.unnamed.then_some(slots),
        ids: queue(case.id.into_iter().map(str::to_owned).collect()),
        // without the connection id the run id must be known, or the set is not read
        runs: queue(match case.id {
            Some(_) => vec!["$10\r\nrun_id:abc\r\n".to_owned(); 8],
            None => case.run.into_iter().map(str::to_owned).collect(),
        }),
        raw: case.multi.then(|| ("MULTI", NO_MULTI.as_bytes().to_vec())),
        refused_queued: case.queued,
        unknown_queued: case.unknown.then_some("INFO"),
        // a refused `MULTI` uses up one page
        pages: queue(
            (0..pages)
                .map(|n| {
                    if n.saturating_add(2) < pages {
                        // a cursor of its own: it must not be followed
                        scan_reply("9", "lost")
                    } else {
                        scan_reply("0", "ada")
                    }
                })
                .collect(),
        ),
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
    told.0.lock().clear();
    for _ in 0..2 {
        assert_eq!(client.members("k").await, Ok(Some(found(&["ada"]))));
    }
    let sent = cursors.lock().clone();
    let failed = told.0.lock().clone();
    assert_eq!(
        (
            sent.iter().map(String::as_str).collect::<Vec<_>>(),
            failed.as_slice(),
            log.lines_with("is not allowed to this user")
        ),
        (want.0.to_vec(), want.1, want.2),
        "{}",
        log.text()
    );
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
#[rstest]
#[case::standalone(false)]
#[case::one_node_of_a_cluster(true)]
#[tokio::test]
async fn a_panic_while_a_client_is_made_again_is_logged(#[case] cluster: bool) {
    // the lookup timeout is what ends the wait for a node that never answers
    const SHORT: &str = "lookupTimeout: 1s, timeouts: {connect: 1m, io: 1m}";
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
    assert!(logged > 0, "{}", log.text());
}

/// Only `startup: wait` dials at once (semaphore pull request 875): any other connection is dialled when something
/// first uses it, so one that nothing uses is never dialled.
#[rstest]
#[case::no_startup("", false)]
#[case::startup_skip(", startup: skip", false)]
#[case::startup_wait(", startup: wait", true)]
#[tokio::test]
async fn a_connection_is_dialled_when_something_uses_it(
    #[case] startup: &str,
    #[case] at_once: bool,
) {
    let fake = Fake::start().await;
    let options = GlideOptions {
        dial_when_used: true,
        ..GlideOptions::default()
    };
    let client = store_at_with(&[fake.port], TIMEOUTS, startup, &options).await;
    // another connection of this process is made meanwhile: a dial of `client` would have been made by then
    let other = Fake::start().await;
    connected(store(other.port, "").await).await;
    let dialled = || fake.accepted.load(Ordering::SeqCst) > 0;
    // the dial made at once is waited for; with none the other connection shows that there was time for one
    if at_once {
        assert!(wait_until(Duration::from_millis(5), async || dialled()).await);
    }
    assert_eq!(dialled(), at_once);
    let used = Awaited::used(client.as_ref()).now_or_never().is_some();
    client.declare(&semaffore_core::ProbePlan::of(&[]));
    assert!(wait_until(Duration::from_millis(5), async || dialled()).await);
    let now = Awaited::used(client.as_ref()).now_or_never().is_some();
    assert_eq!((used, now), (at_once, true));
}

/// Lookups that run together on a connection that is up are all served.
#[rstest]
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn many_lookups_at_once_on_a_connection_that_is_up_are_served() {
    let fake = Fake::start().await;
    let client = connected(store(fake.port, "").await).await;
    let commands = [Command::Exists {
        key: "k".to_owned(),
    }];
    let lookups = (0..64).map(|_| {
        let (client, commands) = (Arc::clone(&client), commands.clone());
        tokio::spawn(async move {
            client
                .round_trip(&commands)
                .await
                .map(|replies| replies.len())
        })
    });
    for lookup in futures_util::future::join_all(lookups).await {
        assert_eq!(lookup.unwrap(), Ok(1));
    }
}

/// The first reads of a connection that nothing used before are what dial it. They wait for that dial within their
/// own bound, not within the one short wait of the requests, and they share it.
#[rstest]
#[tokio::test]
async fn the_first_reads_wait_for_the_dial_that_they_start() {
    let options = GlideOptions {
        dial_when_used: true,
        ..GlideOptions::default()
    };
    let timeouts = "lookupTimeout: 1ms, timeouts: {connect: 1m, io: 1m}";
    let script = || Script {
        get: Some("$1\r\n7\r\n".to_owned()),
        raw: Some(("SCARD", b":3\r\n".to_vec())),
        ..Script::default()
    };
    let (open, gate) = tokio::sync::watch::channel(false);
    let fake = Fake::start().await;
    fake.set(Script {
        gate: Some(gate),
        ..script()
    });
    let client = store_at_with(&[fake.port], timeouts, "", &options).await;
    let commands = [Command::Exists {
        key: "k".to_owned(),
    }];
    // polled in this order: both reads begin, then a request gives up after its whole wait, then the dial may end
    let (version, size, ()) = tokio::join!(
        Store::version(client.as_ref(), "v"),
        Store::size(client.as_ref(), "s"),
        async {
            assert!(client.round_trip(&commands).await.is_err());
            open.send_replace(true);
        }
    );
    assert_eq!(
        (version.map(|v| v.is_some()), size),
        (Ok(true), Ok(Some(3)))
    );
    // as many connections as one reader makes: the two shared the dial
    let single = Fake::start().await;
    single.set(script());
    let other = store_at_with(&[single.port], timeouts, "", &options).await;
    assert_eq!(Store::size(other.as_ref(), "s").await, Ok(Some(3)));
    assert_eq!(
        fake.accepted.load(Ordering::SeqCst),
        single.accepted.load(Ordering::SeqCst)
    );
}

/// A connection that only an exporter uses is dialled when the bound of its check ends, and told in one line: the login
/// is checked, no command of a segment is sent, and the password is in no line. The check goes on waiting for segments.
#[rstest]
#[case::good_password(None, "connection check passed")]
#[case::wrong_password(Some("-WRONGPASS invalid username-password pair\r\n"), "error=auth")]
#[tokio::test]
async fn an_exporter_only_connection_is_dialled_and_told(
    #[case] refusal: Option<&'static str>,
    #[case] want: &str,
) {
    let log = capture_logs();
    let fake = Fake::start().await;
    let scans = Arc::new(AtomicUsize::new(0));
    fake.set(Script {
        raw: refusal.map(|raw| ("HELLO", raw.as_bytes().to_vec())),
        scans: Arc::clone(&scans),
        ..Script::default()
    });
    let password = format!("p{}x{}", std::process::id(), fake.port);
    let dir = tempfile::tempdir().unwrap();
    let file = dir.path().join("password");
    std::fs::write(&file, &password).unwrap();
    let extra = format!(", {WORD_FIELD}: {{fromFile: \"{}\"}}", file.display());
    let options = GlideOptions {
        dial_when_used: true,
        ..GlideOptions::default()
    };
    let client = store_at_with(&[fake.port], QUICK_DIAL, &extra, &options).await;
    let tally = CheckTally::new(1);
    let stopper = CancellationToken::new();
    let stop = stopper.clone();
    let checked = Checked {
        name: "v",
        store: client.as_ref(),
        bound: semaffore_testhelpers::test_timeout(),
        used_elsewhere: true,
    };
    let clock = ManualWaiter::new();
    let driven = async {
        clock.tick();
        let told = wait_until(Duration::from_millis(10), async || {
            log.lines_with("connections checked") == 1
        });
        assert!(told.await, "{}", log.text());
        stopper.cancel();
    };
    let ran = async { tokio::join!(run_check(checked, &clock, stop, &tally), driven) };
    tokio::time::timeout(semaffore_testhelpers::test_timeout(), ran)
        .await
        .expect("the check ends");
    assert_eq!(
        (
            log.lines_with("connection check "),
            log.lines_with(want),
            scans.load(Ordering::SeqCst),
            log.lines_with(&password),
        ),
        (1, 1, 0, 0),
        "{}",
        log.text()
    );
}

/// Once both commands that name the server are refused they are not sent again for a set of one page: each send would
/// be one more refusal on the server.
#[rstest]
#[tokio::test]
async fn refused_naming_commands_are_not_sent_again_for_one_page_sets() {
    let fake = Fake::start_as(false).await;
    let refused = || Arc::new(Mutex::new(VecDeque::from(vec![NO.to_owned(); 8])));
    let (ids, runs) = (refused(), refused());
    fake.set(Script {
        ids: Arc::clone(&ids),
        runs: Arc::clone(&runs),
        scan: Some(one_page(&[b"$3\r\nada\r\n"])),
        ..Script::default()
    });
    let client = connected(store(fake.port, "").await).await;
    let left = |queue: &Queue| queue.lock().len();
    assert_eq!(client.members("k").await, Ok(Some(found(&["ada"]))));
    let after_one = (left(&ids), left(&runs));
    assert_eq!(client.members("k").await, Ok(Some(found(&["ada"]))));
    assert_eq!((left(&ids), left(&runs)), after_one);
}

/// A reply of `HMGET` with the metadata fields: the given ones set, every other one nil.
fn meta_reply(fields: &[(&str, &str)]) -> ValkeyValue {
    ValkeyValue::Array(
        semaffore_valkey::META_FIELDS
            .iter()
            .map(|name| {
                fields
                    .iter()
                    .find(|(field, _)| field == name)
                    .map_or(ValkeyValue::Nil, |(_, value)| {
                        ValkeyValue::BulkString(value.as_bytes().to_vec().into())
                    })
            })
            .collect(),
    )
}

/// A hash that cannot be used is told by the fields it lacks or cannot be read by, never by their values.
#[rstest]
#[case::documented_by_hand(
    &[("format", "1"), ("version", "1")],
    "missing updatedAt, layout, mode"
)]
#[case::version_only(&[("version", "2")], "missing updatedAt, layout, mode")]
#[case::no_version(
    &[("updatedAt", "2026-01-01T00:00:00Z"), ("layout", "set"), ("mode", "snapshot")],
    "missing version"
)]
#[case::version_text(
    &[("version", "one"), ("updatedAt", "2026-01-01T00:00:00Z"), ("layout", "set"), ("mode", "snapshot")],
    "version cannot be read"
)]
#[case::time_text(
    &[("version", "1"), ("updatedAt", "today"), ("layout", "set"), ("mode", "snapshot")],
    "updatedAt cannot be read"
)]
#[case::member_text(
    &[("version", "1"), ("updatedAt", "2026-01-01T00:00:00Z"), ("layout", "set"), ("mode", "snapshot"), ("members", "x")],
    "members cannot be read"
)]
fn decode_meta_faults(#[case] fields: &[(&str, &str)], #[case] fault: &str) {
    let MetaRead::Bad(read) = semaffore_valkey::decode_meta(&meta_reply(fields)) else {
        panic!("the hash is used");
    };
    assert_eq!(read.to_string(), fault);
}

fn text(value: &str) -> ValkeyValue {
    ValkeyValue::SimpleString(value.to_owned())
}

/// A page of `SSCAN`: its cursor and one string for each member.
fn page_of(cursor: &str, members: &[&str]) -> ValkeyValue {
    let members = members.iter().map(|member| text(member)).collect();
    ValkeyValue::Array(vec![text(cursor), ValkeyValue::Array(members)])
}

#[rstest]
#[case::a_new_scan(&[], 0)]
#[case::after_a_page(&["7"], 7)]
#[case::after_two(&["7", "9"], 9)]
fn cursor(#[case] pages: &[&str], #[case] want: u64) {
    let scan = pages.iter().fold(Scan::default(), |scan, cursor| {
        let Ok(Step::More(next)) = scan.page(page_of(cursor, &[])) else {
            panic!("no further page");
        };
        next
    });
    assert_eq!(scan.cursor(), want);
}

/// Whether the reply ends the scan, or the error of it.
#[rstest]
#[case::no_such_set(page_of("0", &[]), Ok((true, false)))]
#[case::the_last_page(page_of("0", &["ada"]), Ok((true, true)))]
#[case::a_further_page(page_of("5", &["ada"]), Ok((false, false)))]
#[case::no_array(ValkeyValue::Okay, Err(StoreError::Protocol))]
#[case::a_cursor_alone(ValkeyValue::Array(vec![text("0")]), Err(StoreError::Protocol))]
#[case::a_signed_cursor(page_of("-1", &[]), Err(StoreError::Protocol))]
#[case::no_list_of_members(ValkeyValue::Array(vec![text("0"), ValkeyValue::Nil]), Err(StoreError::Protocol))]
#[case::a_member_that_is_no_string(ValkeyValue::Array(vec![text("0"), ValkeyValue::Array(vec![ValkeyValue::Int(1)])]), Err(StoreError::Protocol))]
fn page(#[case] reply: ValkeyValue, #[case] want: Result<(bool, bool), StoreError>) {
    let got = Scan::default().page(reply).map(|step| match step {
        Step::More(_) => (false, false),
        Step::Done(members) => (true, members.is_some()),
    });
    assert_eq!(got, want);
}

/// One `Exists` and one `Members` of two ids, or the fault of the whole call.
#[rstest]
#[case::flags(
    vec![Ok(ValkeyValue::Int(1)), Ok(ValkeyValue::Array(vec![ValkeyValue::Boolean(true), ValkeyValue::Int(0)]))],
    Ok(vec![Ok(Reply::Exists(true)), Ok(Reply::Flags(vec![true, false]))])
)]
#[case::an_error_stays_with_its_command(
    vec![Err(StoreError::WrongType), Ok(ValkeyValue::Set(vec![ValkeyValue::Int(0), ValkeyValue::Int(0)]))],
    Ok(vec![Err(StoreError::WrongType), Ok(Reply::Flags(vec![false, false]))])
)]
#[case::a_reply_missing(vec![Ok(ValkeyValue::Int(1))], Err(StoreError::Protocol))]
#[case::a_flag_too_few(
    vec![Ok(ValkeyValue::Int(1)), Ok(ValkeyValue::Array(vec![ValkeyValue::Int(1)]))],
    Err(StoreError::Protocol)
)]
#[case::a_number_that_is_no_flag(
    vec![Ok(ValkeyValue::Int(2)), Ok(ValkeyValue::Array(vec![ValkeyValue::Int(1), ValkeyValue::Int(1)]))],
    Err(StoreError::Protocol)
)]
fn decode_replies(
    #[case] values: Vec<Result<ValkeyValue, StoreError>>,
    #[case] want: Result<Vec<Result<Reply, StoreError>>, StoreError>,
) {
    let commands = [
        Command::Exists {
            key: "a".to_owned(),
        },
        Command::Members {
            key: "b".to_owned(),
            ids: vec!["ada".to_owned(), "bob".to_owned()],
        },
    ];
    assert_eq!(semaffore_valkey::decode_replies(&commands, values), want);
}

#[rstest]
#[case::no_key(ValkeyValue::Nil, Ok(None))]
#[case::text(ValkeyValue::BulkString(b"7".to_vec().into()), Ok(Some("v:7")))]
#[case::bytes_that_are_no_text(ValkeyValue::BulkString(vec![0xff].into()), Ok(Some("b:\\xff")))]
#[case::no_string(ValkeyValue::Int(7), Err(StoreError::Protocol))]
fn decode_version(#[case] value: ValkeyValue, #[case] want: Result<Option<&str>, StoreError>) {
    let got = semaffore_valkey::decode_version(&value);
    assert_eq!(got, want.map(|token| token.map(str::to_owned)));
}

/// A hash of no fields but the format.
fn formatted(format: &str) -> ValkeyValue {
    let mut items = vec![ValkeyValue::Nil; semaffore_valkey::META_FIELDS.len()];
    for (item, field) in items.iter_mut().zip(semaffore_valkey::META_FIELDS) {
        if field == "format" {
            *item = ValkeyValue::BulkString(format.as_bytes().to_vec().into());
        }
    }
    ValkeyValue::Array(items)
}

#[rstest]
#[case::no_field(ValkeyValue::Array(vec![ValkeyValue::Nil; 10]), MetaRead::Absent)]
#[case::too_few_fields(ValkeyValue::Array(vec![ValkeyValue::Nil; 9]), MetaRead::Bad(MetaFault::NotAHash))]
#[case::no_array(ValkeyValue::Okay, MetaRead::Bad(MetaFault::NotAHash))]
#[case::a_later_format(formatted("2"), MetaRead::Unsupported(Some(2), false))]
#[case::a_format_that_is_no_number(formatted("two"), MetaRead::Unsupported(None, false))]
fn decode_meta(#[case] value: ValkeyValue, #[case] want: MetaRead) {
    assert_eq!(semaffore_valkey::decode_meta(&value), want);
}

/// One entry of `CLUSTER SLOTS`.
fn slots_entry(host: &str, port: i64) -> ValkeyValue {
    let primary = vec![
        ValkeyValue::BulkString(host.as_bytes().to_vec().into()),
        ValkeyValue::Int(port),
    ];
    ValkeyValue::Array(vec![
        ValkeyValue::Int(0),
        ValkeyValue::Int(5),
        ValkeyValue::Array(primary),
    ])
}

#[rstest]
#[case::a_range(ValkeyValue::Array(vec![slots_entry("node", 7000)]), Some(7000))]
#[case::a_node_with_no_address(ValkeyValue::Array(vec![slots_entry("?", 7000)]), None)]
#[case::an_empty_host(ValkeyValue::Array(vec![slots_entry("", 7000)]), None)]
#[case::a_port_out_of_range(ValkeyValue::Array(vec![slots_entry("node", 70_000)]), None)]
#[case::no_array(ValkeyValue::Okay, None)]
fn slot_ranges(#[case] reply: ValkeyValue, #[case] port: Option<u16>) {
    let want: Vec<_> = port
        .map(|port| (0, 5, ("node".to_owned(), port)))
        .into_iter()
        .collect();
    assert_eq!(semaffore_valkey::slot_ranges(&reply), want);
}

/// The spans of the background work of a store that ended, each with what was set on it.
#[derive(Debug, Default)]
struct ClientSpans(Arc<Mutex<Vec<Ended>>>, Arc<Mutex<Vec<&'static str>>>);

/// The name of a span and its attributes.
type Ended = (&'static str, BTreeMap<&'static str, String>);

impl ClientSpans {
    /// The names of the spans begun so far.
    fn started(&self) -> Vec<&'static str> {
        self.1.lock().clone()
    }

    fn ended(&self) -> Vec<Ended> {
        self.0.lock().clone()
    }
}

struct ClientSpan {
    ended: Ended,
    into: Arc<Mutex<Vec<Ended>>>,
}

impl Drop for ClientSpan {
    fn drop(&mut self) {
        let mut into = self.into.lock();
        into.push(self.ended.clone());
    }
}

impl Span for ClientSpan {
    fn finish(&mut self, _: SpanEnd) {}

    fn trace(&self) -> Trace {
        Trace::off()
    }

    fn set(&mut self, key: &'static str, value: Attr) {
        let told = match value {
            Attr::Str(text) => text,
            Attr::Int(number) => number.to_string(),
            Attr::Bool(_) | Attr::Strs(_) | Attr::Float(_) => return,
        };
        self.ended.1.insert(key, told);
    }

    fn fail(&mut self, _: &str) {}

    fn ok(&mut self) {}
}

impl Tracer for ClientSpans {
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

    fn dial(&self, name: &'static str) -> Option<Box<dyn Span>> {
        self.1.lock().push(name);
        Some(Box::new(ClientSpan {
            ended: (name, BTreeMap::new()),
            into: Arc::clone(&self.0),
        }))
    }
}

/// One failure with no reply says little, whatever `lookupTimeout` is: it counts by the time it waited, so the client
/// is asked with `PING`, in a client span of its own, only once there were enough.
#[rstest]
#[tokio::test]
async fn a_quick_transport_error_does_not_replace_a_cluster_client() {
    let log = capture_logs();
    let fake = Fake::start_as(true).await;
    let slots = include_str!("fixtures/replies_06.txt")
        .replace('\n', "\r\n")
        .replacen("@_@", &(fake.port).to_string(), 1)
        .replacen("@_@", &("0".repeat(40)), 1);
    let unnamed = Script {
        slots: Some(slots),
        ..Script::default()
    };
    fake.set(unnamed.clone());
    let dir = tempfile::tempdir().unwrap();
    let file = dir.path().join("password");
    std::fs::write(&file, semaffore_testhelpers::word_of("pass word")).unwrap();
    let extra = format!(", {WORD_FIELD}: {{fromFile: \"{}\"}}", file.display());
    let spans = Arc::new(ClientSpans::default());
    let options = GlideOptions {
        cluster: true,
        dial_tracer: Some(semaffore_valkey::DialTracer(Arc::<ClientSpans>::clone(
            &spans,
        ))),
        ..GlideOptions::default()
    };
    let client = connected(
        store_at_with(
            &[fake.port],
            "lookupTimeout: 6s, timeouts: {io: 6s}",
            &extra,
            &options,
        )
        .await,
    )
    .await;
    let dialled = spans.ended().len();
    fake.set(Script {
        hang_up_on: Some("SCARD"),
        ..unnamed
    });
    let started = spans.started().len();
    let fail = async || {
        let told = Store::size(client.as_ref(), "s").await;
        assert_eq!(told, Err(StoreError::Protocol));
    };
    fail().await;
    // a call that is answered lets a task that the failure started begin
    assert!(
        client
            .round_trip(&[Command::Exists {
                key: "k".to_owned()
            }])
            .await
            .is_ok()
    );
    assert_eq!(spans.started().split_off(started), [""; 0]);
    // failures spread apart, until there are enough of them
    for _ in 0..2 {
        tokio::time::pause();
        tokio::time::advance(Duration::from_millis(1100)).await;
        tokio::time::resume();
        fail().await;
    }
    let pinged = wait_until(Duration::from_millis(10), async || {
        spans.ended().len() > dialled
    });
    assert!(pinged.await, "{:?} {}", spans.ended(), log.text());
    let (name, mut told) = spans.ended().split_off(dialled).remove(0);
    // whether the connection that just broke answers in time is not the point here
    told.remove("error.type");
    let want = BTreeMap::from([
        ("db.system", "valkey".to_owned()),
        ("server.address", "127.0.0.1".to_owned()),
        ("server.port", fake.port.to_string()),
    ]);
    assert_eq!((name, told), ("valkey.ping", want));
}

/// With one configured address that is silent at the start, the reconnect loop connects once the address answers.
#[rstest]
#[tokio::test]
async fn a_silent_only_address_is_connected_once_it_answers() {
    let fake = Fake::start_as(true).await;
    let (open, gate) = tokio::sync::watch::channel(false);
    fake.set(Script {
        gate: Some(gate),
        ..Script::default()
    });
    let timeouts = "lookupTimeout: 100ms, timeouts: {connect: 100ms, io: 1s}";
    let store = store_in_cluster_with(fake.port, timeouts, "").await;
    let failed = wait_until(Duration::from_millis(10), async || !store.ping().await).await;
    assert!(failed, "the silent address answered");
    open.send_replace(true);
    let up = wait_until(Duration::from_millis(50), async || store.ping().await).await;
    assert!(up, "the connection was not made");
}

/// A node that is silent keeps the cluster client from being made again; the other nodes are then dialled one by one,
/// as at the first connect.
#[rstest]
#[tokio::test]
async fn a_cluster_client_is_made_again_node_by_node_past_a_silent_node() {
    let log = capture_logs();
    let first = Fake::start_as(true).await;
    let second = Fake::start_as(true).await;
    let healthy = Script {
        slots: Some(split_slots(first.port, second.port, 8191)),
        ..Script::default()
    };
    first.set(healthy.clone());
    second.set(healthy.clone());
    let options = GlideOptions {
        cluster: true,
        ..GlideOptions::default()
    };
    let client = connected(
        store_at_with(
            &[first.port, second.port],
            "lookupTimeout: 1s, timeouts: {connect: 1s, io: 6s}",
            "",
            &options,
        )
        .await,
    )
    .await;
    // `PING` passes through the healthy shard and a key goes to the client of its node, so the silent node is reached
    // by a redirect: the cluster client sends the call once more and follows it; waited for past the five seconds
    // that need no `PING`
    let moved = (0..2000)
        .map(|n| format!("moved-{n}"))
        .find(|k| slot_of(k) <= 8191)
        .unwrap();
    let reply = format!("-MOVED {} 127.0.0.1:{}\r\n", slot_of(&moved), second.port);
    first.set(Script {
        key_raw: Some((moved.clone(), reply.into_bytes())),
        ..healthy.clone()
    });
    second.set(Script {
        dead: true,
        ..healthy
    });
    assert_eq!(client.version(&moved).await, Err(StoreError::Unavailable));
    let made = wait_until(Duration::from_millis(10), async || {
        log.lines_with("made again node by node") == 1
    });
    assert!(made.await, "{}", log.text());
    // a lookup of the other node is answered
    let commands = [Command::Exists {
        key: "bar".to_owned(),
    }];
    assert_eq!(
        client.round_trip(&commands).await,
        Ok(vec![Ok(Reply::Exists(true))])
    );
}

/// The password file of a mount that stopped answering: the read is given up at its bound, told with the path, and the
/// connection goes on to fail the dial instead of waiting for ever.
#[rstest]
#[tokio::test]
async fn a_password_file_that_is_never_read_is_given_up_at_the_bound() {
    let log = capture_logs();
    let fake = Fake::start().await;
    let dir = tempfile::tempdir().unwrap();
    let file = dir.path().join("password");
    let word = semaffore_testhelpers::word_of("pass word");
    std::fs::write(&file, &word).unwrap();
    let extra = format!(", {WORD_FIELD}: {{fromFile: \"{}\"}}", file.display());
    let waiter = Arc::new(ManualWaiter::new());
    let options = GlideOptions {
        dial_when_used: true,
        retry_waiter: Some(semaffore_valkey::RetryWaiter(Arc::<ManualWaiter>::clone(
            &waiter,
        ))),
        ..GlideOptions::default()
    };
    let client = store_at_with(&[fake.port], "timeouts: {connect: 1m}", &extra, &options).await;
    // a pipe with no writer: whoever opens it to read waits
    std::fs::remove_file(&file).unwrap();
    let made = std::process::Command::new("mkfifo").arg(&file).status();
    assert!(made.unwrap().success());
    let check = tokio::spawn(async move { client.ping().await });
    let reading = wait_until(Duration::from_millis(10), async || {
        waiter.delays().contains(&Duration::from_mins(1))
    });
    let reading = reading.await;
    waiter.tick();
    let told = wait_until(Duration::from_millis(10), async || {
        log.lines_with("the password file was not read in time") > 0
            && log.lines_with("password: the secret cannot be read or is empty") > 0
    });
    let told = reading && told.await;
    // let the stuck read end, or the runtime waits for its thread
    drop(std::fs::OpenOptions::new().write(true).open(&file));
    assert!(told, "{}", log.text());
    assert!(
        log.lines_with(&file.display().to_string()) > 0,
        "{}",
        log.text()
    );
    assert_eq!(log.lines_with(&word), 0, "{}", log.text());
    check.abort();
}

/// A waiter that says how many of its waits of one minute, the bound of the read of the password file here, are still
/// held by somebody.
struct Held {
    waiter: Arc<ManualWaiter>,
    of_a_minute: Arc<AtomicUsize>,
}

struct Counted(Arc<AtomicUsize>);

impl Drop for Counted {
    fn drop(&mut self) {
        self.0.fetch_sub(1, Ordering::SeqCst);
    }
}

impl semaffore_core::Waiter for Held {
    fn wait(&self, delay: Duration) -> semaffore_core::BoxFuture<'_, ()> {
        let counted = (delay == Duration::from_mins(1)).then(|| {
            self.of_a_minute.fetch_add(1, Ordering::SeqCst);
            Counted(Arc::clone(&self.of_a_minute))
        });
        let wait = self.waiter.wait(delay);
        Box::pin(async move {
            let _counted = counted;
            wait.await;
        })
    }
}

/// `close` ends the task that reads the password file, also one that waits for a file that never answers.
#[rstest]
#[tokio::test]
async fn close_ends_the_read_of_the_password_file() {
    let fake = Fake::start().await;
    let dir = tempfile::tempdir().unwrap();
    let file = dir.path().join("password");
    std::fs::write(&file, semaffore_testhelpers::word_of("pass word")).unwrap();
    let extra = format!(", {WORD_FIELD}: {{fromFile: \"{}\"}}", file.display());
    let held = Arc::new(AtomicUsize::new(0));
    let waiter = Arc::new(ManualWaiter::new());
    let options = GlideOptions {
        dial_when_used: true,
        retry_waiter: Some(semaffore_valkey::RetryWaiter(Arc::new(Held {
            waiter: Arc::clone(&waiter),
            of_a_minute: Arc::clone(&held),
        }))),
        ..GlideOptions::default()
    };
    let client = store_at_with(&[fake.port], "timeouts: {connect: 1m}", &extra, &options).await;
    std::fs::remove_file(&file).unwrap();
    let made = std::process::Command::new("mkfifo").arg(&file).status();
    assert!(made.unwrap().success());
    let asking = Arc::clone(&client);
    let check = tokio::spawn(async move { asking.ping().await });
    let reading = wait_until(Duration::from_millis(10), async || {
        held.load(Ordering::SeqCst) == 1
    });
    // a pipe opened to read and write never blocks, and lets go of whoever waits in an open of it: a failed step
    // leaves no thread that the runtime would wait for
    let release = || {
        std::fs::OpenOptions::new()
            .read(true)
            .write(true)
            .open(&file)
    };
    if !reading.await {
        let _released = release();
        panic!("the password file is not read");
    }
    // opening the pipe to write returns once the read has opened it, and the read then lasts as long as the writer
    let pipe = file.clone();
    let mut opened =
        tokio::task::spawn_blocking(move || std::fs::OpenOptions::new().write(true).open(pipe));
    let limit = semaffore_testhelpers::test_timeout();
    let Ok(writer) = tokio::time::timeout(limit, &mut opened).await else {
        let _released = release();
        panic!("the password file is not opened");
    };
    let writer = writer.unwrap().unwrap();
    let closed = tokio::time::timeout(limit, client.close()).await;
    assert!(closed.is_ok(), "close did not end");
    let left = held.load(Ordering::SeqCst);
    // let the read end, or the runtime waits for its thread
    drop(writer);
    check.abort();
    assert_eq!(left, 0);
}

/// The login of the check is tried at every configured address: the one that refuses it names the cause, though the
/// first does not get that far.
#[rstest]
#[tokio::test]
async fn the_check_login_is_tried_at_every_address() {
    let log = capture_logs();
    let first = Fake::start_as(true).await;
    let second = Fake::start_as(true).await;
    let healthy = Script {
        slots: Some(split_slots(first.port, first.port, 8191)),
        ..Script::default()
    };
    first.set(healthy.clone());
    second.set(healthy.clone());
    let dir = tempfile::tempdir().unwrap();
    let file = dir.path().join("password");
    std::fs::write(&file, semaffore_testhelpers::word_of("pass word")).unwrap();
    let extra = format!(", {WORD_FIELD}: {{fromFile: \"{}\"}}", file.display());
    let options = GlideOptions {
        cluster: true,
        ..GlideOptions::default()
    };
    let client = connected(
        store_at_with(
            &[first.port, second.port],
            "lookupTimeout: 1s, timeouts: {connect: 5s, io: 1s}",
            &extra,
            &options,
        )
        .await,
    )
    .await;
    client.declare(&semaffore_core::ProbePlan::of(&[
        semaffore_core::ProbeSegment {
            name: "lookup".to_owned(),
            layout: semaffore_config::Layout::Set,
            key: "k".to_owned(),
            missing: semaffore_config::MissingKey::NotMember,
            snapshot: false,
            hold: false,
            version_key: None,
            meta_key: None,
        },
    ]));
    first.set(Script {
        mute: true,
        hang_up_on: Some("HELLO"),
        ..healthy.clone()
    });
    second.set(Script {
        raw: Some((
            "HELLO",
            b"-WRONGPASS invalid username-password pair\r\n".to_vec(),
        )),
        ..healthy
    });
    assert_eq!(client.probe().await, Check::Failed(Class::Auth, ""));
    assert_eq!(
        log.lines_with("the login check failed at every configured address"),
        1,
        "{}",
        log.text()
    );
}

/// The connector drops its try at the connect timeout, before the read of the password is given up: the tries after it
/// share that one read. The pool of blocking threads has room for one stuck read and no more.
#[rstest]
fn a_caller_dropped_before_the_bound_starts_no_second_read_of_the_password() {
    let runtime = tokio::runtime::Builder::new_current_thread()
        .enable_all()
        .max_blocking_threads(2)
        .build()
        .unwrap();
    runtime.block_on(async {
        let log = capture_logs();
        let fake = Fake::start().await;
        let dir = tempfile::tempdir().unwrap();
        let file = dir.path().join("password");
        let word = semaffore_testhelpers::word_of("pass word");
        std::fs::write(&file, &word).unwrap();
        let extra = format!(", {WORD_FIELD}: {{fromFile: \"{}\"}}", file.display());
        let waiter = Arc::new(ManualWaiter::new());
        let options = GlideOptions {
            dial_when_used: true,
            retry_waiter: Some(semaffore_valkey::RetryWaiter(Arc::<ManualWaiter>::clone(
                &waiter,
            ))),
            ..GlideOptions::default()
        };
        // one client and no look for a cluster: a try that is dropped goes straight to its pause
        let keys = "forceSingleClient: true, timeouts: {connect: 100ms}";
        let client = store_at_with(&[fake.port], keys, &extra, &options).await;
        std::fs::remove_file(&file).unwrap();
        let made = std::process::Command::new("mkfifo").arg(&file).status();
        assert!(made.unwrap().success());
        let asking = Arc::clone(&client);
        let check = tokio::spawn(async move { asking.ping().await });
        // a second try of the connection: the first was dropped while its read was under way
        let pauses = || {
            let retry = Duration::from_secs(1);
            waiter.delays().iter().filter(|&&d| d == retry).count()
        };
        let again = wait_until(Duration::from_millis(200), async || {
            if pauses() == 1 {
                waiter.tick();
            }
            pauses() >= 2
        })
        .await;
        let free = tokio::time::timeout(
            semaffore_testhelpers::test_timeout(),
            tokio::task::spawn_blocking(|| ()),
        )
        .await
        .is_ok();
        // the stuck read ends with nothing; the file that took its place is read by the next try
        let end = std::fs::OpenOptions::new().write(true).open(&file);
        std::fs::remove_file(&file).unwrap();
        std::fs::write(&file, &word).unwrap();
        drop(end);
        let up = wait_until(Duration::from_millis(200), async || {
            waiter.tick();
            client.ping().await
        })
        .await;
        check.abort();
        assert!(again && free, "a second read was started: {}", log.text());
        assert!(up, "{}", log.text());
        assert_eq!(
            log.lines_with("the password file was not read in time"),
            1,
            "{}",
            log.text()
        );
        assert_eq!(log.lines_with(&word), 0, "{}", log.text());
    });
}

/// After a password rotation the clients of the nodes are made again by their lookups. The cluster client sends no
/// lookup of a node that has a client, so it is the probe of the reconnect that has it made again (`#565`).
#[rstest]
#[tokio::test]
async fn a_cluster_client_logs_in_again_through_the_probe_after_a_password_rotation() {
    let log = capture_logs();
    let fake = Fake::start_as(true).await;
    let dir = tempfile::tempdir().unwrap();
    let file = dir.path().join("password");
    let old = semaffore_testhelpers::word_of("first pass word");
    let new = semaffore_testhelpers::word_of("second pass word");
    let with = |word: &str| Script {
        word: Some(word.to_owned()),
        ..Script::default()
    };
    std::fs::write(&file, &old).unwrap();
    fake.set(with(&old));
    let extra = format!(", {WORD_FIELD}: {{fromFile: \"{}\"}}", file.display());
    let options = GlideOptions {
        cluster: true,
        ..GlideOptions::default()
    };
    let timeouts = "lookupTimeout: 1s, timeouts: {connect: 5s, io: 5s}";
    let store = connected(store_at_with(&[fake.port], timeouts, &extra, &options).await).await;
    assert!(store.round_trip(&[exists("bar")]).await.is_ok());
    std::fs::write(&file, &new).unwrap();
    fake.set(with(&new));
    let remade = wait_until(Duration::from_millis(50), async || {
        let _ = store.round_trip(&[exists("bar")]).await;
        log.lines_with("the valkey client was made again: calls had no answer") > 0
    })
    .await;
    assert!(remade, "{}", log.text());
    let served = wait_until(Duration::from_millis(50), async || {
        store.round_trip(&[exists("bar")]).await == Ok(vec![Ok(Reply::Exists(true))])
            && !store.recovery_noted()
    })
    .await;
    assert!(served, "the reconnect never ended: {}", log.text());
    assert_eq!((log.lines_with(&old), log.lines_with(&new)), (0, 0));
}

/// The same when the node client is the first to log in again: the reconnect has asked once and waits while a lookup
/// makes that client and is served. The reconnect then goes on asking, until the cluster client is made again too.
#[rstest]
#[tokio::test]
async fn a_served_lookup_does_not_keep_the_cluster_client_on_the_old_password() {
    let log = capture_logs();
    let fake = Fake::start_as(true).await;
    let dir = tempfile::tempdir().unwrap();
    let file = dir.path().join("password");
    let old = semaffore_testhelpers::word_of("first pass word");
    let new = semaffore_testhelpers::word_of("second pass word");
    let with = |word: &str| Script {
        word: Some(word.to_owned()),
        ..Script::default()
    };
    std::fs::write(&file, &old).unwrap();
    fake.set(with(&old));
    let extra = format!(", {WORD_FIELD}: {{fromFile: \"{}\"}}", file.display());
    let waiter = Arc::new(ManualWaiter::new());
    let options = GlideOptions {
        cluster: true,
        retry_waiter: Some(semaffore_valkey::RetryWaiter(Arc::<ManualWaiter>::clone(
            &waiter,
        ))),
        ..GlideOptions::default()
    };
    let timeouts = "lookupTimeout: 1s, timeouts: {connect: 5s, io: 5s}";
    let store = connected(store_at_with(&[fake.port], timeouts, &extra, &options).await).await;
    let served =
        async || store.round_trip(&[exists("bar")]).await == Ok(vec![Ok(Reply::Exists(true))]);
    assert!(
        wait_until(Duration::from_millis(50), async || served().await
            && store.node_ids().0 == 1)
        .await
    );
    std::fs::write(&file, &new).unwrap();
    fake.set(with(&new));
    // no tick: the reconnect asks once and waits
    let node_first = wait_until(Duration::from_millis(50), async || {
        served().await
            && log.lines_with("the valkey client of a node was made again: calls had no answer") > 0
    })
    .await;
    assert!(node_first, "{}", log.text());
    let cluster_made = "the valkey client was made again: calls had no answer";
    assert_eq!(log.lines_with(cluster_made), 0, "{}", log.text());
    let both = wait_until(Duration::from_millis(50), async || {
        waiter.tick();
        served().await && log.lines_with(cluster_made) > 0
    })
    .await;
    assert!(
        both,
        "the cluster client kept the old password: {}",
        log.text()
    );
    assert_eq!((log.lines_with(&old), log.lines_with(&new)), (0, 0));
}

/// `#563`: when a cluster client is remade node-by-node past a silent node, the existing healthy shard connection
/// is kept in place (no new connection accepted on the healthy primary).
#[rstest]
#[tokio::test]
async fn node_by_node_remake_preserves_healthy_shard_connections() {
    let log = capture_logs();
    let first = Fake::start_as(true).await;
    let second = Fake::start_as(true).await;
    let first_conns = Arc::new(Mutex::new(Vec::new()));
    let healthy = Script {
        slots: Some(split_slots(first.port, second.port, 8191)),
        ..Script::default()
    };
    first.set(Script {
        exists_conns: Arc::clone(&first_conns),
        ..healthy.clone()
    });
    second.set(healthy.clone());
    let options = GlideOptions {
        cluster: true,
        ..GlideOptions::default()
    };
    let client = connected(
        store_at_with(
            &[first.port, second.port],
            "lookupTimeout: 1s, timeouts: {connect: 1s, io: 6s}",
            "",
            &options,
        )
        .await,
    )
    .await;
    // Record the exact connection ID serving the healthy shard before triggering remake.
    assert_eq!(
        client
            .round_trip(&[Command::Exists {
                key: "bar".to_owned(),
            }])
            .await
            .unwrap()
            .len(),
        1
    );
    let before_conn = *first_conns.lock().last().unwrap();
    // a write goes to the client of its node, so the silent node is reached by a redirect, as in
    // `a_cluster_client_is_made_again_node_by_node_past_a_silent_node`
    let moved = (0..2000)
        .map(|n| format!("moved-{n}"))
        .find(|k| slot_of(k) <= 8191)
        .unwrap();
    let reply = format!("-MOVED {} 127.0.0.1:{}\r\n", slot_of(&moved), second.port);
    first.set(Script {
        key_raw: Some((moved.clone(), reply.into_bytes())),
        exists_conns: Arc::clone(&first_conns),
        ..healthy.clone()
    });
    second.set(Script {
        dead: true,
        ..healthy
    });
    assert_eq!(client.version(&moved).await, Err(StoreError::Unavailable));
    let made = wait_until(Duration::from_millis(10), async || {
        log.lines_with("made again node by node") == 1
    });
    assert!(made.await, "{}", log.text());
    // Serving the healthy shard after remake must reuse the exact same shard connection.
    let commands = [Command::Exists {
        key: "bar".to_owned(),
    }];
    assert_eq!(
        client
            .round_trip(&commands)
            .await
            .unwrap()
            .into_iter()
            .next(),
        Some(Ok(Reply::Exists(true)))
    );
    let after_conn = *first_conns.lock().last().unwrap();
    assert_eq!(
        after_conn, before_conn,
        "healthy shard must reuse the same connection across remake"
    );
}

/// A node-by-node remake that a known primary answered, with the one configured seed gone, leaves a cluster client
/// that reaches the healthy nodes: what goes through it must not wait for the seed.
#[rstest]
#[case::seed_is_silent(false)]
#[case::seed_refuses_connections(true)]
#[tokio::test]
async fn a_remake_past_the_only_configured_seed_keeps_a_working_cluster_client(
    #[case] refuses: bool,
) {
    let log = capture_logs();
    let seed = Fake::start_as(true).await;
    let other = Fake::start_as(true).await;
    let healthy = Script {
        slots: Some(split_slots(seed.port, other.port, 8191)),
        ..Script::default()
    };
    seed.set(healthy.clone());
    other.set(healthy.clone());
    let timeouts = "lookupTimeout: 1s, timeouts: {connect: 1s, io: 6s}";
    let client = connected(store_in_cluster_with(seed.port, timeouts, "").await).await;
    // a write goes to the client of its node, so the silent seed is reached by a redirect from the other node
    let moved = (0..2000)
        .map(|n| format!("moved-{n}"))
        .find(|k| slot_of(k) > 8191)
        .unwrap();
    let reply = format!("-MOVED {} 127.0.0.1:{}\r\n", slot_of(&moved), seed.port);
    other.set(Script {
        key_raw: Some((moved.clone(), reply.into_bytes())),
        ..healthy.clone()
    });
    seed.set(Script {
        dead: true,
        ..healthy.clone()
    });
    // dropping the fake closes its listener; the connections it has stay, and answer nothing
    let _silent = (!refuses).then_some(seed);
    assert_eq!(client.version(&moved).await, Err(StoreError::Unavailable));
    let made = wait_until(Duration::from_millis(10), async || {
        log.lines_with("made again node by node") >= 1
    });
    assert!(made.await, "{}", log.text());
    assert!(slot_of("foo") > 8191);
    let command = ["SET", "foo", "v"].map(str::to_owned).to_vec();
    let wrote = wait_until_within(
        Duration::from_secs(20),
        Duration::from_millis(50),
        async || {
            let told = client
                .transaction_by(std::slice::from_ref(&command), None)
                .await;
            matches!(told.as_deref(), Ok([None]))
        },
    )
    .await;
    assert!(wrote, "{}", log.text());
    // the write went to the node's own client: only the cluster client follows a redirect to a node outside the slot
    // table, and it does so only if it connected
    let target = Fake::start_as(true).await;
    target.set(Script {
        get: Some("$1\r\nx\r\n".to_owned()),
        ..healthy.clone()
    });
    let reply = format!("-MOVED {} 127.0.0.1:{}\r\n", slot_of("foo"), target.port);
    other.set(Script {
        key_raw: Some(("foo".to_owned(), reply.into_bytes())),
        ..healthy
    });
    assert_eq!(client.version("foo").await, Ok(Some("v:x".to_owned())));
}

/// `#567`: `Shards::read` queries known non-down shards concurrently so a silent shard does not delay slot refresh
/// from a healthy shard.
#[rstest]
#[tokio::test]
async fn slot_refresh_finishes_promptly_from_healthy_shard_past_silent_shard() {
    let end = 8191;
    let moved_key = (0..2000)
        .map(|n| format!("slot-read-{n}"))
        .find(|k| slot_of(k) > end)
        .unwrap();
    let (silent, healthy) = (Fake::start_as(true).await, Fake::start_as(true).await);
    let initial = split_slots(silent.port, healthy.port, end);
    let moved = split_slots(healthy.port, healthy.port, end);
    silent.set(Script {
        slots: Some(initial.clone()),
        ..Script::default()
    });
    healthy.set(Script {
        slots: Some(initial.clone()),
        ..Script::default()
    });
    // `io` bounds each slot read and is far above the wait below: a read that asks the silent shard before the
    // healthy one does not end in time.
    let timeouts = "lookupTimeout: 500ms, timeouts: {connect: 5s, io: 1m}";
    let store = connected(store_in_cluster_with(healthy.port, timeouts, "").await).await;
    let key_on_first = (0..2000)
        .map(|n| format!("first-now-healthy-{n}"))
        .find(|k| slot_of(k) <= end)
        .unwrap();
    // `CLUSTER SLOTS` may come from the topology reads of GLIDE too: only the one on the connection that served a
    // lookup is the relay's own, from its node client.
    let lookup_conns = Arc::new(Mutex::new(Vec::new()));
    silent.set(Script {
        slots: Some(initial.clone()),
        exists_conns: Arc::clone(&lookup_conns),
        ..Script::default()
    });
    let first = [Command::Exists {
        key: key_on_first.clone(),
    }];
    assert!(matches!(
        store.round_trip(&first).await.as_deref(),
        Ok([Ok(_)])
    ));
    let node_conn = *lookup_conns.lock().last().unwrap();
    // Silence the first shard and make the second shard report all slots moved to it.
    let silent_slots = Arc::new(Mutex::new(Vec::new()));
    silent.set(Script {
        slots: Some(moved.clone()),
        slots_conns: Arc::clone(&silent_slots),
        dead: true,
        ..Script::default()
    });
    healthy.set(Script {
        slots: Some(moved),
        only_key: Some("slot-read-"),
        element: Some(format!(
            "-MOVED {} 127.0.0.1:{}\r\n",
            slot_of(&moved_key),
            healthy.port
        )),
        ..Script::default()
    });
    let _ = store
        .round_trip(&[Command::Exists { key: moved_key }])
        .await;
    let ceiling = Duration::from_secs(20);
    let moved_over = wait_until_within(ceiling, Duration::from_millis(20), async || {
        matches!(
            store
                .round_trip(&[Command::Exists {
                    key: key_on_first.clone(),
                }])
                .await
                .as_deref(),
            Ok([Ok(Reply::Exists(true))])
        )
    })
    .await;
    assert!(moved_over);
    assert!(
        silent_slots.lock().contains(&node_conn),
        "expected CLUSTER SLOTS to be dispatched to silent shard concurrently"
    );
}

async fn serve_empty_second_slots(
    listener: TcpListener,
    port: u16,
    lookup_conns: Arc<Mutex<HashSet<usize>>>,
) {
    let mut chunk = [0_u8; 4096];
    let calls = Arc::new(AtomicUsize::new(0));
    let mut accepted = 0_usize..;
    while let Ok((mut socket, _)) = listener.accept().await {
        let calls = Arc::clone(&calls);
        let lookup_conns = Arc::clone(&lookup_conns);
        let conn_id = accepted.next();
        tokio::spawn(async move {
            let mut pending = Vec::new();
            while let Ok(n @ 1..) = socket.read(&mut chunk).await {
                pending.extend_from_slice(&chunk[..n]);
                while let Some((words, used)) = parse(&pending) {
                    pending.drain(..used);
                    let cmd = words
                        .first()
                        .map_or_else(String::new, |w| w.to_ascii_uppercase());
                    if cmd == "EXISTS" {
                        lookup_conns.lock().extend(conn_id);
                    }
                    let reply = empty_second_reply(&cmd, port, &calls);
                    if socket.write_all(reply.as_bytes()).await.is_err() {
                        return;
                    }
                }
            }
        });
    }
}

fn empty_second_reply(cmd: &str, port: u16, calls: &AtomicUsize) -> String {
    match cmd {
        "HELLO" => hello(true),
        "PING" => "+PONG\r\n".to_owned(),
        // 1st call: real slots (GLIDE connects); 2nd: empty (table stays None); 3rd+: real.
        "CLUSTER" if calls.fetch_add(1, Ordering::SeqCst) == 1 => "*0\r\n".to_owned(),
        "CLUSTER" => slots_of(port),
        "EXISTS" => ":1\r\n".to_owned(),
        _ => "+OK\r\n".to_owned(),
    }
}

/// `#572`: when the initial `Shards::load` gets an empty `CLUSTER SLOTS` reply (so no table is installed),
/// subsequent lookups still trigger a slot-table reload once slots are answered.
#[rstest]
#[tokio::test]
async fn missing_slot_table_triggers_reload_on_subsequent_lookup() {
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let port = listener.local_addr().unwrap().port();
    let lookup_conns = Arc::new(Mutex::new(HashSet::new()));
    let server = tokio::spawn(serve_empty_second_slots(
        listener,
        port,
        Arc::clone(&lookup_conns),
    ));
    let store = connected(store_in_cluster(port, "").await).await;
    // GLIDE reads the slots itself too, so the count of reads says nothing. A table makes the relay's node client, and
    // lookups then move from the connection of the cluster client to that one.
    let reloaded = wait_until_within(
        Duration::from_secs(20),
        Duration::from_millis(50),
        async || {
            let _ = store
                .round_trip(&[Command::Exists {
                    key: "after-reload".to_owned(),
                }])
                .await;
            lookup_conns.lock().len() >= 2
        },
    )
    .await;
    server.abort();
    assert!(reloaded, "no lookup reached a node client");
}

/// A doubt that arrives while the slots are read is not lost: they are read once more. The doubt is that of a scan of
/// a slot with no owner, which starts no other read.
#[rstest]
#[tokio::test]
async fn a_doubt_during_a_slot_read_reads_the_slots_once_more() {
    let (first, second) = (Fake::start_as(true).await, Fake::start_as(true).await);
    let initial = Script {
        slots: Some(gapped_slots(first.port, second.port)),
        ..Script::default()
    };
    first.set(initial.clone());
    second.set(initial.clone());
    let unowned = unowned_slot_key();
    let timeouts = "lookupTimeout: 2s, timeouts: {connect: 1m, io: 1m}";
    let store = connected(store_in_cluster_with(first.port, timeouts, "").await).await;
    // only `second` says the slots, and holds them until the gate opens
    let (open_tx, open_rx) = tokio::sync::watch::channel(false);
    first.set(Script {
        slots: Some("*0\r\n".to_owned()),
        ..Script::default()
    });
    second.set(Script {
        gate: Some(open_rx),
        ..initial
    });
    tokio::time::pause();
    tokio::time::advance(Duration::from_millis(1100)).await;
    tokio::time::resume();
    // the first scan reads the slots, the second doubts them while that read runs
    let scans = Arc::clone(&store);
    let key = unowned.clone();
    let reading = tokio::spawn(async move { drop(scans.members(&key).await) });
    assert!(
        wait_until(Duration::from_millis(10), async || store
            .slot_read_running())
        .await
    );
    // one poll: the doubt comes before the scan waits for anything
    let second_scan = store.members(&unowned).now_or_never();
    assert!(second_scan.is_none(), "the scan cannot be over");
    assert!(store.slot_read_running(), "the read is over too early");
    open_tx.send_replace(true);
    assert!(
        wait_until(Duration::from_millis(10), async || !store
            .slot_read_running())
        .await
    );
    semaffore_testhelpers::within_test_timeout("the first scan", reading)
        .await
        .unwrap()
        .unwrap();
    // `second` has taken all the slots over, which only another read tells
    let moved = Script {
        slots: Some(split_slots(second.port, second.port, 8191)),
        ..Script::default()
    };
    first.set(moved.clone());
    second.set(moved);
    assert!(slot_of("foo") > 8199);
    let dropped = wait_until(Duration::from_millis(50), async || {
        let _ = store.round_trip(&[exists("foo")]).await;
        store.node_ids().0 == 1
    })
    .await;
    assert!(dropped, "the slots were not read again");
}

/// A primary that a read of the slots gets no client for (its password file cannot be read) is asked for again.
#[rstest]
#[tokio::test]
async fn a_new_primary_with_no_client_is_asked_for_again() {
    let (first, second) = (Fake::start_as(true).await, Fake::start_as(true).await);
    let dir = tempfile::tempdir().unwrap();
    let file = dir.path().join("password");
    let word = semaffore_testhelpers::word_of("pass word");
    std::fs::write(&file, &word).unwrap();
    let extra = format!(", {WORD_FIELD}: {{fromFile: \"{}\"}}", file.display());
    let timeouts = "lookupTimeout: 2s, timeouts: {connect: 1m, io: 1m}";
    let options = GlideOptions {
        cluster: true,
        ..GlideOptions::default()
    };
    first.set(Script {
        slots: Some(gapped_slots(first.port, first.port)),
        ..Script::default()
    });
    let store = connected(store_at_with(&[first.port], timeouts, &extra, &options).await).await;
    // slots 8192 to 8199 have no owner, so a scan of one reads the slots and starts no other read
    let split = Script {
        slots: Some(gapped_slots(first.port, second.port)),
        ..Script::default()
    };
    second.set(split.clone());
    first.set(split);
    std::fs::remove_file(&file).unwrap();
    tokio::time::pause();
    tokio::time::advance(Duration::from_millis(1100)).await;
    tokio::time::resume();
    drop(store.members(&unowned_slot_key()).await);
    assert_eq!(store.node_ids(), (1, 1), "no client for the new primary");
    std::fs::write(&file, &word).unwrap();
    let reached = wait_until(Duration::from_millis(50), async || {
        let _ = store.round_trip(&[exists("bar")]).await;
        store.node_ids() == (2, 2)
    })
    .await;
    assert!(reached, "the new primary never got a client");
}

/// Two primaries with no owner for the slots 8192 to 8199.
fn gapped_slots(first: u16, second: u16) -> String {
    split_slots(first, second, 8191).replace(":8192\r\n", ":8200\r\n")
}

fn unowned_slot_key() -> String {
    (0..1_000_000)
        .map(|n| format!("unowned-{n}"))
        .find(|k| (8192..8200).contains(&slot_of(k)))
        .unwrap()
}

fn exists(key: &str) -> Command {
    Command::Exists {
        key: key.to_owned(),
    }
}

/// `#569`: on a cluster where one primary is silent, `ping()` and `probe()` for a segment owned by a healthy primary
/// route through the healthy shard and pass.
#[rstest]
#[tokio::test]
async fn cluster_ping_and_probe_pass_through_healthy_shard_when_another_is_silent() {
    let end = 8191;
    let key = (0..2000)
        .map(|n| format!("probe-ok-{n}"))
        .find(|k| slot_of(k) <= end)
        .unwrap();
    let (healthy, silent) = (Fake::start_as(true).await, Fake::start_as(true).await);
    let slots = Some(split_slots(healthy.port, silent.port, end));
    healthy.set(Script {
        slots: slots.clone(),
        ..Script::default()
    });
    silent.set(Script {
        slots,
        ..Script::default()
    });
    let timeouts = "lookupTimeout: 1s, timeouts: {connect: 1s, io: 1s}";
    let store = connected(store_in_cluster_with(healthy.port, timeouts, "").await).await;
    // Silence the second shard after initial connect.
    silent.set(Script {
        slots: Some(split_slots(healthy.port, silent.port, end)),
        dead: true,
        ..Script::default()
    });
    let plan = semaffore_core::ProbePlan {
        sets: vec![(key.clone(), true)],
        keys: Vec::new(),
        snapshots: Vec::new(),
        held: None,
        meta_key: Some(key),
    };
    store.declare(&plan);
    assert!(store.ping().await);
    assert_eq!(store.probe().await, Check::Passed);
}

/// `#566`: on a cluster client, a `NOPERM` reply to the stall `PING` does not prove all primaries are alive.
#[rstest]
#[tokio::test]
async fn cluster_stall_ping_noperm_does_not_suppress_remake() {
    let fake = Fake::start_as(true).await;
    let slots = include_str!("fixtures/replies_06.txt")
        .replace('\n', "\r\n")
        .replacen("@_@", &(fake.port).to_string(), 1)
        .replacen("@_@", &("0".repeat(40)), 1);
    fake.set(Script {
        slots: Some(slots.clone()),
        ..Script::default()
    });
    let spans = Arc::new(ClientSpans::default());
    let options = GlideOptions {
        cluster: true,
        dial_tracer: Some(semaffore_valkey::DialTracer(Arc::<ClientSpans>::clone(
            &spans,
        ))),
        ..GlideOptions::default()
    };
    let client = connected(
        store_at_with(
            &[fake.port],
            "lookupTimeout: 100ms, timeouts: {connect: 1s, io: 2s}",
            "",
            &options,
        )
        .await,
    )
    .await;
    // Deny `PING` and delay lookups (without muting) on the cluster client (unnamed slot -> no shard client).
    let dialled = spans.ended().len();
    fake.set(Script {
        slots: Some(slots),
        raw: Some((
            "PING",
            b"-NOPERM User u has no permissions to run the 'ping' command\r\n".to_vec(),
        )),
        delay_lookup: Some(Duration::from_millis(180)),
        ..Script::default()
    });
    let mut next_call = tokio::time::Instant::now();
    let triggered = wait_until(Duration::from_millis(20), async || {
        // Space lookups wider than `delay_lookup` so the fake socket drains before `PING` arrives.
        if tokio::time::Instant::now() >= next_call {
            let _ = client
                .round_trip(&[Command::Exists {
                    key: "stall-k".to_owned(),
                }])
                .await;
            next_call = tokio::time::Instant::now()
                .checked_add(Duration::from_millis(350))
                .unwrap_or_else(tokio::time::Instant::now);
        }
        let ended = spans.ended();
        let after = ended.get(dialled..).unwrap_or_default();
        let denied_ping = after.iter().any(|(name, attrs)| {
            *name == "valkey.ping"
                && attrs.get("error.type").map(String::as_str) == Some("permission")
        });
        let retried_dial = after.iter().any(|(name, _)| *name == "valkey.dial");
        denied_ping && retried_dial
    })
    .await;
    assert!(triggered, "{:?}", spans.ended());
}

/// Primary-read shard `PING` timeouts still count toward `Remaker::node_unanswered`.
#[rstest]
#[tokio::test]
async fn primary_read_shard_ping_timeout_triggers_node_remake() {
    let log = capture_logs();
    let fake = Fake::start_as(true).await;
    let slots = slots_of(fake.port);
    fake.set(Script {
        slots: Some(slots.clone()),
        ..Script::default()
    });
    let store = connected(
        store_in_cluster_with(
            fake.port,
            "lookupTimeout: 100ms, timeouts: {connect: 1s, io: 1s}",
            "",
        )
        .await,
    )
    .await;
    // `connector.rs` runs `shards.load` before `Phase::Up`, so cluster + shard connections are already open.
    assert!(
        fake.accepted.load(Ordering::SeqCst) >= 2,
        "expected cluster and shard connections"
    );
    fake.set(Script {
        slots: Some(slots),
        dead: true,
        ..Script::default()
    });
    let remade = wait_until(Duration::from_millis(20), async || {
        let _ = store.ping().await;
        // made again or not: a server that stops answering may still take a new connection
        log.lines_with("the valkey client of a node") > 0
    })
    .await;
    assert!(remade, "{}", log.text());
}

/// `#574`: when neither `timeouts.io` nor `default_io_timeout` is set, `io_timeout` scales with `lookupTimeout`
/// (`lookup_timeout * 10`, clamped to `[1s, 60s]`) so a reply slower than 1 s succeeds under `lookupTimeout: 2s`.
#[rstest]
#[tokio::test]
async fn io_timeout_scales_with_lookup_timeout_when_unset() {
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let port = listener.local_addr().unwrap().port();
    let server = tokio::spawn(async move {
        let mut chunk = [0_u8; 4096];
        while let Ok((mut socket, _)) = listener.accept().await {
            tokio::spawn(async move {
                let mut pending = Vec::new();
                while let Ok(n @ 1..) = socket.read(&mut chunk).await {
                    pending.extend_from_slice(&chunk[..n]);
                    while let Some((words, used)) = parse(&pending) {
                        pending.drain(..used);
                        let cmd = words
                            .first()
                            .map_or_else(String::new, |w| w.to_ascii_uppercase());
                        let reply = match cmd.as_str() {
                            "HELLO" => hello(false),
                            "INFO" => "$28\r\n# Replication\r\nrole:master\r\n\r\n".to_owned(),
                            "PING" => "+PONG\r\n".to_owned(),
                            "GET" => {
                                // Delayed past the old 1 s default, well inside 2 s lookupTimeout / 20 s io_timeout.
                                tokio::time::sleep(Duration::from_millis(1200)).await;
                                "$2\r\nok\r\n".to_owned()
                            }
                            _ => "+OK\r\n".to_owned(),
                        };
                        if socket.write_all(reply.as_bytes()).await.is_err() {
                            return;
                        }
                    }
                }
            });
        }
    });
    let store = connected(
        store_at_with(
            &[port],
            "lookupTimeout: 2s",
            ", forceSingleClient: true",
            &GlideOptions::default(),
        )
        .await,
    )
    .await;
    let got = store.version("slow-ver").await;
    server.abort();
    assert_eq!(got, Ok(Some("v:ok".to_owned())));
}

/// A server that accepts and never answers, so a TLS handshake with it does not end. It notes the port of each peer.
struct Stalled {
    port: u16,
    peers: Arc<Mutex<Vec<u16>>>,
    task: tokio::task::JoinHandle<()>,
}

impl Drop for Stalled {
    fn drop(&mut self) {
        self.task.abort();
    }
}

impl Stalled {
    async fn start() -> Self {
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let port = listener.local_addr().unwrap().port();
        let peers = Arc::new(Mutex::new(Vec::new()));
        let noted = Arc::clone(&peers);
        let task = tokio::spawn(async move {
            while let Ok((mut socket, peer)) = listener.accept().await {
                noted.lock().push(peer.port());
                // read and never answered, until the client closes
                tokio::spawn(async move {
                    drop(tokio::io::copy(&mut socket, &mut tokio::io::sink()).await);
                });
            }
        });
        Self { port, peers, task }
    }
}

const STALL_TIMEOUTS: &str = "lookupTimeout: 200ms, timeouts: {connect: 300ms, io: 1s}";

/// `#575`: the sole configured address that stalls is dialled once in a try: no client and no fallback follows the
/// relay's own look at it.
#[rstest]
#[tokio::test]
async fn single_stalled_address_is_dialled_once_in_a_try() {
    let server = Stalled::start().await;
    let spans = Arc::new(ClientSpans::default());
    let options = GlideOptions {
        cluster: true,
        dial_tracer: Some(semaffore_valkey::DialTracer(Arc::<ClientSpans>::clone(
            &spans,
        ))),
        retry_waiter: Some(semaffore_valkey::RetryWaiter(Arc::new(
            ManualWaiter::default(),
        ))),
        ..GlideOptions::default()
    };
    let store = store_at_with(
        &[server.port],
        STALL_TIMEOUTS,
        ", tls: {enable: true}",
        &options,
    )
    .await;
    assert!(!store.ping().await);
    let timed_out = wait_until(Duration::from_millis(20), async || {
        spans.ended().iter().any(|(name, attrs)| {
            *name == "valkey.dial" && attrs.get("error.type") == Some(&"timeout".to_owned())
        })
    })
    .await;
    assert!(timed_out, "{:?}", spans.ended());
    // connections are accepted in the order made: once this one is, all earlier ones are
    let last = TcpStream::connect(("127.0.0.1", server.port))
        .await
        .unwrap();
    let mine = last.local_addr().unwrap().port();
    let seen = wait_until(Duration::from_millis(20), async || {
        server.peers.lock().contains(&mine)
    })
    .await;
    assert!(seen);
    assert_eq!(server.peers.lock().len(), 2, "the look and this test");
}

/// A shard `PING` that is dropped because another shard answered is no command and no failure.
#[rstest]
#[tokio::test]
async fn cluster_ping_counts_one_command_when_another_shard_is_silent() {
    let (healthy, silent) = (Fake::start_as(true).await, Fake::start_as(true).await);
    let slots = Some(split_slots(healthy.port, silent.port, 8191));
    healthy.set(Script {
        slots: slots.clone(),
        ..Script::default()
    });
    silent.set(Script {
        slots: slots.clone(),
        ..Script::default()
    });
    let told = Arc::new(Told::default());
    let options = GlideOptions {
        cluster: true,
        ..GlideOptions::default()
    };
    options.pass_trace.calls().set(Arc::<Told>::clone(&told));
    let store =
        connected(store_in_cluster_of(healthy.port, SILENT_TIMEOUTS, "", &options).await).await;
    silent.set(Script {
        slots,
        dead: true,
        ..Script::default()
    });
    told.0.lock().clear();
    assert!(store.ping().await);
    assert_eq!(*told.0.lock(), [false]);
}

/// `#566`: replica reads that are not answered replace the cluster client although every primary answers `PING`.
#[rstest]
#[tokio::test]
async fn stalled_replica_reads_remake_the_client_while_the_primary_answers_ping() {
    let (primary, replica) = (Fake::start_as(true).await, Fake::start_as(true).await);
    let node = |port: u16, id: &str| {
        format!(
            "*4\r\n$9\r\n127.0.0.1\r\n:{port}\r\n$40\r\n{}\r\n*0\r\n",
            id.repeat(40)
        )
    };
    let slots = Some(format!(
        "*1\r\n*4\r\n:0\r\n:16383\r\n{}{}",
        node(primary.port, "0"),
        node(replica.port, "1")
    ));
    primary.set(Script {
        slots: slots.clone(),
        ..Script::default()
    });
    replica.set(Script {
        slots: slots.clone(),
        ..Script::default()
    });
    let spans = Arc::new(ClientSpans::default());
    let options = GlideOptions {
        cluster: true,
        read_from: Some(semaffore_valkey::ReadFrom::PreferReplica),
        dial_tracer: Some(semaffore_valkey::DialTracer(Arc::<ClientSpans>::clone(
            &spans,
        ))),
        ..GlideOptions::default()
    };
    let timeouts = "lookupTimeout: 100ms, timeouts: {connect: 1s, io: 2s}";
    let client = connected(store_at_with(&[primary.port], timeouts, "", &options).await).await;
    let dialled = spans.ended().len();
    let reads = Arc::new(Mutex::new(Vec::new()));
    replica.set(Script {
        slots,
        mute: true,
        looked_up: Arc::clone(&reads),
        ..Script::default()
    });
    let remade = wait_until(Duration::from_millis(20), async || {
        let _ = client
            .round_trip(&[Command::Exists {
                key: "stall-k".to_owned(),
            }])
            .await;
        spans
            .ended()
            .iter()
            .skip(dialled)
            .any(|(name, _)| *name == "valkey.dial")
    })
    .await;
    assert!(remade, "{:?}", spans.ended());
    assert!(!reads.lock().is_empty(), "the replica was read");
}

/// `#569`: cluster probes sent through a shard still surface inline `ServerError` replies (`NOPERM`, `LOADING`).
#[rstest]
#[tokio::test]
async fn cluster_shard_probes_surface_denied_command_and_ping_errors() {
    let fake = Fake::start_as(true).await;
    let store = connected(store_in_cluster(fake.port, "").await).await;
    let plan = semaffore_core::ProbePlan {
        sets: Vec::new(),
        keys: Vec::new(),
        snapshots: vec![semaffore_core::SnapshotProbe::Scan("snap:s".to_owned())],
        held: None,
        meta_key: None,
    };
    store.declare(&plan);
    fake.set(Script {
        slots: Some(slots_of(fake.port)),
        raw: Some((
            "SSCAN",
            b"-NOPERM User u has no permissions to run the 'sscan' command\r\n".to_vec(),
        )),
        ..Script::default()
    });
    assert_eq!(
        store.probe().await,
        Check::Failed(Class::Permission, "SSCAN")
    );
    fake.set(Script {
        slots: Some(slots_of(fake.port)),
        raw: Some(("PING", b"-LOADING Valkey is loading\r\n".to_vec())),
        ..Script::default()
    });
    assert!(!store.ping().await);
    fake.set(Script {
        slots: Some(slots_of(fake.port)),
        raw: Some((
            "PING",
            b"-NOPERM User u has no permissions to run the 'ping' command\r\n".to_vec(),
        )),
        ..Script::default()
    });
    assert!(!store.ping().await);
    let lookup_plan = semaffore_core::ProbePlan {
        sets: vec![("seg:s".to_owned(), false)],
        keys: Vec::new(),
        snapshots: Vec::new(),
        held: None,
        meta_key: None,
    };
    store.declare(&lookup_plan);
    assert_eq!(store.probe().await, Check::Passed);
}

/// `#570`: on a cluster where one shard is silent, `watch` and `metadata` return per-key failures for the silent
/// shard while keeping the healthy shard's replies; `version` and `size` on the healthy shard succeed; when both
/// shards are silent, `watch` and `metadata` return `Err(StoreError::Unavailable)`.
#[rstest]
#[tokio::test]
async fn primary_reads_isolate_a_silent_shard_and_keep_healthy_replies() {
    let end = 8191;
    let key_in = |want: bool, prefix: &str| {
        (0..2000)
            .map(|n| format!("{prefix}-{n}"))
            .find(|k| (slot_of(k) <= end) == want)
            .unwrap()
    };
    let (v_dead, m_dead) = (key_in(true, "vd"), key_in(true, "md"));
    let (v_live, m_live, s_live) = (
        key_in(false, "vl"),
        key_in(false, "ml"),
        key_in(false, "sl"),
    );
    let (silent, healthy) = (Fake::start_as(true).await, Fake::start_as(true).await);
    let slots = Some(split_slots(silent.port, healthy.port, end));
    silent.set(Script {
        slots: slots.clone(),
        ..Script::default()
    });
    healthy.set(Script {
        slots: slots.clone(),
        raw: Some(("GET", b"$2\r\nv1\r\n".to_vec())),
        key_raw: Some((s_live.clone(), b":7\r\n".to_vec())),
        ..Script::default()
    });
    let timeouts = "lookupTimeout: 1s, timeouts: {connect: 1m, io: 1s}";
    let store = connected(store_in_cluster_with(healthy.port, timeouts, "").await).await;
    // Silence the first shard after the initial connect and slot load.
    silent.set(Script {
        slots: slots.clone(),
        dead: true,
        ..Script::default()
    });
    // Healthy single-key reads succeed immediately.
    assert_eq!(store.version(&v_live).await, Ok(Some("v:v1".to_owned())));
    assert_eq!(store.size(&s_live).await, Ok(Some(7)));
    let absent_hash = format!("*10\r\n{}", "$-1\r\n".repeat(10)).into_bytes();
    // Batched `watch` keeps healthy shard answers and fails only the silent shard's keys.
    healthy.set(Script {
        slots: slots.clone(),
        raw: Some(("GET", b"$2\r\nv1\r\n".to_vec())),
        key_raw: Some((m_live.clone(), absent_hash)),
        ..Script::default()
    });
    let watched = store
        .watch(
            &[v_dead.clone(), v_live.clone()],
            &[m_dead.clone(), m_live.clone()],
        )
        .await
        .unwrap();
    assert_eq!(watched.versions[0], Err(StoreError::Unavailable));
    assert_eq!(watched.versions[1], Ok(Some("v:v1".to_owned())));
    assert_eq!(watched.meta[0], MetaRead::Failed);
    assert_eq!(watched.meta[1], MetaRead::Absent);
    // Batched `metadata` isolates the silent shard too.
    let metas = store.metadata(&[m_dead.clone(), m_live]).await.unwrap();
    assert_eq!(metas, [MetaRead::Failed, MetaRead::Absent]);
    // When every queried shard is silent, `watch` and `metadata` return `Unavailable`.
    assert_eq!(
        store.watch(&[v_dead], std::slice::from_ref(&m_dead)).await,
        Err(StoreError::Unavailable)
    );
    assert_eq!(
        store.metadata(&[m_dead]).await,
        Err(StoreError::Unavailable)
    );
}

/// `#570`: a `MOVED` reply for one key inside a shard batch of `watch` is resent via the cluster client while
/// sibling replies from the shard are kept.
#[rstest]
#[tokio::test]
async fn watch_resends_only_a_redirected_key_and_keeps_siblings() {
    let end = 8191;
    let first_key = |prefix: &str| {
        (0..2000)
            .map(|n| format!("{prefix}-{n}"))
            .find(|k| slot_of(k) <= end)
            .unwrap()
    };
    let kept = first_key("kept");
    let moved = first_key("moved");
    let (first, second) = (Fake::start_as(true).await, Fake::start_as(true).await);
    let slots = Some(split_slots(first.port, second.port, end));
    let moved_reply = format!("-MOVED {} 127.0.0.1:{}\r\n", slot_of(&moved), second.port);
    first.set(Script {
        slots: slots.clone(),
        raw: Some(("GET", b"$4\r\nkept\r\n".to_vec())),
        key_raw: Some((moved.clone(), moved_reply.into_bytes())),
        ..Script::default()
    });
    second.set(Script {
        slots,
        raw: Some(("GET", b"$5\r\nmoved\r\n".to_vec())),
        ..Script::default()
    });
    let store = connected(store_in_cluster(first.port, "").await).await;
    let watched = store.watch(&[kept, moved], &[]).await.unwrap();
    assert_eq!(
        watched.versions,
        [
            Ok(Some("v:kept".to_owned())),
            Ok(Some("v:moved".to_owned()))
        ]
    );
}

/// `#568` (retry stop): with `read_retry` enabled on a plain lookup, a shard that refuses connections (marked down)
/// stops retrying immediately instead of spinning backoff attempts until `lookupTimeout`.
#[rstest]
#[tokio::test]
async fn down_shard_stops_read_retries_immediately() {
    let end = 8191;
    let dead_key = (0..2000)
        .map(|n| format!("down-{n}"))
        .find(|k| slot_of(k) <= end)
        .unwrap();
    let (gone, healthy) = (Fake::start_as(true).await, Fake::start_as(true).await);
    let gone_port = gone.port;
    let slots = Some(split_slots(gone_port, healthy.port, end));
    gone.set(Script {
        slots: slots.clone(),
        ..Script::default()
    });
    healthy.set(Script {
        slots,
        ..Script::default()
    });
    let timeouts = "lookupTimeout: 2s, timeouts: {connect: 1m, io: 2s}";
    let extra = ", atomic: false, retry: {attempts: 3}";
    let store = connected(store_in_cluster_with(healthy.port, timeouts, extra).await).await;
    // Silence existing connections on `gone` and drop its listener so the shard's dial refuses and marks it down.
    gone.set(Script {
        slots: Some(split_slots(gone_port, healthy.port, end)),
        dead: true,
        ..Script::default()
    });
    drop(gone);
    let commands = [Command::Exists { key: dead_key }];
    // Wait until at least one lookup fails (marking the shard down), then verify no further retries spin.
    let failed = wait_until(Duration::from_millis(20), async || {
        matches!(
            store.round_trip(&commands).await.as_deref(),
            Ok([Err(StoreError::Unavailable)])
        )
    })
    .await;
    assert!(failed);
    let before = store.lookup_retries();
    let got = store.round_trip(&commands).await;
    assert!(
        matches!(got.as_deref(), Ok([Err(StoreError::Unavailable)])),
        "{got:?}"
    );
    assert_eq!(store.lookup_retries(), before);
}

/// `#571`: a scan retry after a `MOVED` redirect waits for an in-flight slot reload instead of failing immediately
/// when `claim_now()` is busy.
#[rstest]
#[tokio::test]
async fn scan_retry_waits_for_slot_reload_and_succeeds() {
    let end = 8191;
    let key = (0..2000)
        .map(|n| format!("scan-move-{n}"))
        .find(|k| slot_of(k) <= end)
        .unwrap();
    let (first, second) = (Fake::start_as(true).await, Fake::start_as(true).await);
    let initial = split_slots(first.port, second.port, end);
    let moved_all = split_slots(second.port, second.port, end);
    let (open_tx, open_rx) = tokio::sync::watch::channel(false);
    first.set(Script {
        slots: Some(initial.clone()),
        key_raw: Some((
            key.clone(),
            format!("-MOVED {} 127.0.0.1:{}\r\n", slot_of(&key), second.port).into_bytes(),
        )),
        ..Script::default()
    });
    second.set(Script {
        slots: Some(initial),
        raw: Some(("SSCAN", b"*2\r\n$1\r\n0\r\n*1\r\n$1\r\na\r\n".to_vec())),
        ..Script::default()
    });
    // `io` bounds both the held read and the scan's wait for it: far above what a loaded machine needs
    let timeouts = "lookupTimeout: 2s, timeouts: {connect: 1m, io: 1m}";
    let store = connected(store_in_cluster_with(first.port, timeouts, "").await).await;
    // Hold a background reload open at `second`'s gate before starting the scan.
    let scans = Arc::new(AtomicUsize::new(0));
    let trigger_key = (0..1000)
        .map(|n| format!("trigger-k-{n}"))
        .find(|k| slot_of(k) <= end)
        .unwrap();
    first.set(Script {
        slots: Some("*0\r\n".to_owned()),
        scans: Arc::clone(&scans),
        // Hanging up on EXISTS makes `once()` return `Unavailable` so `shards.doubt()` marks the table stale.
        hang_up_on: Some("EXISTS"),
        key_raw: Some((
            key.clone(),
            format!("-MOVED {} 127.0.0.1:{}\r\n", slot_of(&key), second.port).into_bytes(),
        )),
        ..Script::default()
    });
    second.set(Script {
        slots: Some(moved_all),
        gate: Some(open_rx),
        raw: Some(("SSCAN", b"*2\r\n$1\r\n0\r\n*1\r\n$1\r\na\r\n".to_vec())),
        ..Script::default()
    });
    // the relay reads the slots at most once a second: move its clock past that pause
    tokio::time::pause();
    tokio::time::advance(Duration::from_millis(1100)).await;
    tokio::time::resume();
    // the first lookup loses its connection, which puts the slot table in doubt; the second starts the reload
    for _ in 0..2 {
        let _ = store
            .round_trip(&[Command::Exists {
                key: trigger_key.clone(),
            }])
            .await;
    }
    assert!(store.slot_read_running(), "the relay started no slot read");
    let scan_store = Arc::clone(&store);
    let scan = tokio::spawn(async move { scan_store.members(&key).await });
    let settled = wait_until(Duration::from_millis(10), async || {
        store.slot_read_waits() > 0 || scan.is_finished()
    })
    .await;
    assert!(settled);
    assert!(
        !scan.is_finished(),
        "scan must wait for the in-flight reload"
    );
    assert_eq!(scans.load(Ordering::SeqCst), 1);
    open_tx.send_replace(true);
    let members = scan.await.unwrap().unwrap().unwrap();
    assert!(members.contains("a"));
    assert_eq!(scans.load(Ordering::SeqCst), 1);
}

/// `#564` / `#570`: an inline `-CLUSTERDOWN` reply on a single or batched primary read marks the slot table stale so a
/// subsequent read reloads slots and reaches the promoted primary.
#[rstest]
#[case::single_version(false)]
#[case::batched_watch(true)]
#[tokio::test]
async fn primary_reads_doubt_slot_table_on_inline_clusterdown(#[case] batched: bool) {
    let end = 8191;
    let key = (0..1000)
        .map(|n| format!("cd-ver-{n}"))
        .find(|k| slot_of(k) <= end)
        .unwrap();
    let (first, second) = (Fake::start_as(true).await, Fake::start_as(true).await);
    let initial = split_slots(first.port, second.port, end);
    let moved_all = split_slots(second.port, second.port, end);
    first.set(Script {
        slots: Some(initial.clone()),
        ..Script::default()
    });
    second.set(Script {
        slots: Some(initial),
        get: Some("$2\r\nv2\r\n".to_owned()),
        ..Script::default()
    });
    let timeouts = "lookupTimeout: 2s, timeouts: {connect: 1m, io: 2s}";
    let store = connected(store_in_cluster_with(first.port, timeouts, "").await).await;
    // After connect, `first` answers `-CLUSTERDOWN` to `GET` and reports no slots.
    first.set(Script {
        slots: Some("*0\r\n".to_owned()),
        raw: Some(("GET", b"-CLUSTERDOWN The cluster is down\r\n".to_vec())),
        ..Script::default()
    });
    second.set(Script {
        slots: Some(moved_all),
        get: Some("$2\r\nv2\r\n".to_owned()),
        ..Script::default()
    });
    let want = semaffore_valkey::decode_version(&ValkeyValue::BulkString(b"v2".as_slice().into()))
        .unwrap();
    if batched {
        let first_read = store.watch(std::slice::from_ref(&key), &[]).await.unwrap();
        assert!(matches!(
            first_read.versions.as_slice(),
            [Err(StoreError::Unavailable)]
        ));
        let recovered = wait_until(Duration::from_millis(20), async || {
            store
                .watch(std::slice::from_ref(&key), &[])
                .await
                .is_ok_and(|read| matches!(read.versions.as_slice(), [Ok(v)] if *v == want))
        })
        .await;
        assert!(recovered, "watch never reloaded slots after CLUSTERDOWN");
    } else {
        assert_eq!(store.version(&key).await, Err(StoreError::Protocol));
        let recovered = wait_until(
            Duration::from_millis(20),
            async || matches!(store.version(&key).await, Ok(ref v) if *v == want),
        )
        .await;
        assert!(recovered, "version never reloaded slots after CLUSTERDOWN");
    }
}

/// `#580`: missing `+multi` or `+exec` stops at the empty `MULTI`/`EXEC` probe before writing any counts; once
/// allowed again, exports resume and log it.
#[rstest]
#[case::multi_denied(
    Some("-NOPERM User u has no permissions to run the 'multi' command\r\n"),
    None
)]
#[case::exec_noperm(
    None,
    Some("-NOPERM User u has no permissions to run the 'exec' command\r\n")
)]
#[case::exec_abort_noperm(
    None,
    Some(
        "-EXECABORT Transaction discarded because of previous errors: NOPERM User u has no permissions to run the 'exec' command\r\n"
    )
)]
#[tokio::test]
async fn usage_probe_stops_before_writing_when_multi_or_exec_is_denied(
    #[case] multi: Option<&str>,
    #[case] exec: Option<&str>,
) {
    let fake = Fake::start().await;
    let writes = Arc::new(AtomicUsize::new(0));
    fake.set(Script {
        multi: multi.map(str::to_owned),
        exec: exec.map(str::to_owned),
        writes: Arc::clone(&writes),
        ..Script::default()
    });
    let log = capture_logs();
    let (sink, _) = usage_sink(fake.port).await;
    let got = sink.export(&one_use(), 0).await;
    assert_eq!(got, Err(UsageError::Unavailable));
    assert_eq!(writes.load(Ordering::SeqCst), 0, "nothing written");
    fake.set(Script {
        writes: Arc::clone(&writes),
        ..Script::default()
    });
    assert_eq!(sink.export(&one_use(), 0).await, Ok(()));
    assert!(writes.load(Ordering::SeqCst) > 0);
    assert_eq!(log.lines_with("cannot start a transaction"), 1);
    assert_eq!(log.lines_with("can start a transaction again"), 1);
}

/// `#580`: a user configured per the docs (with `+multi +exec` and without `+discard`) passes the probe and exports.
#[rstest]
#[tokio::test]
async fn usage_probe_allows_documented_user_without_discard() {
    let fake = Fake::start().await;
    fake.set(Script {
        discard: Some(
            "-NOPERM User u has no permissions to run the 'discard' command\r\n".to_owned(),
        ),
        ..Script::default()
    });
    let (sink, _) = usage_sink(fake.port).await;
    assert_eq!(sink.export(&one_use(), 0).await, Ok(()));
}

/// `#580`: if `MULTI` is revoked after the probe succeeded, the batch returns `Refused` (neither marker presence nor
/// absence is trustworthy outside a transaction) and subsequent exports pause on re-probe.
#[rstest]
#[case::only_multi_revoked(None)]
#[case::multi_and_hincrby_revoked(Some(
    "-NOPERM User u has no permissions to run the 'hincrby' command\r\n"
))]
#[tokio::test]
async fn usage_mid_run_multi_refusal_settles_and_pauses(#[case] hincrby_refusal: Option<&str>) {
    let fake = Fake::start().await;
    let writes = Arc::new(AtomicUsize::new(0));
    fake.set(Script {
        writes: Arc::clone(&writes),
        ..Script::default()
    });
    let log = capture_logs();
    let (sink, _) = usage_sink(fake.port).await;
    assert_eq!(sink.export(&one_use(), 0).await, Ok(()));
    fake.set(Script {
        multi: Some("-NOPERM User u has no permissions to run the 'multi' command\r\n".to_owned()),
        raw: hincrby_refusal.map(|r| ("HINCRBY", r.as_bytes().to_vec())),
        writes: Arc::clone(&writes),
        ..Script::default()
    });
    assert_eq!(sink.export(&one_use(), 0).await, Err(UsageError::Refused));
    let before = writes.load(Ordering::SeqCst);
    assert_eq!(
        sink.export(&one_use(), 0).await,
        Err(UsageError::Unavailable)
    );
    assert_eq!(writes.load(Ordering::SeqCst), before, "paused on re-probe");
    assert_eq!(log.lines_with("refused MULTI mid-batch"), 1);
}

/// `#581`: key-pattern ACL denying `:m:*` without naming `'set' command` falls back to unmarked writes; denying
/// counter keys still returns `Refused`.
#[rstest]
#[case::marker_key_denied(":m:", Ok(()))]
#[case::counter_key_denied(":h:", Err(UsageError::Refused))]
#[tokio::test]
async fn usage_key_pattern_noperm_retries_unmarked_only_for_markers(
    #[case] needle: &'static str,
    #[case] want: Result<(), UsageError>,
) {
    let fake = Fake::start().await;
    fake.set(Script {
        queued_key_error: Some((
            needle,
            "-NOPERM this user has no permissions to access one of the keys used as arguments\r\n"
                .to_owned(),
        )),
        ..Script::default()
    });
    let log = capture_logs();
    let (sink, _) = usage_sink(fake.port).await;
    assert_eq!(sink.export(&one_use(), 0).await, want);
    let disabled = usize::from(want.is_ok());
    assert_eq!(log.lines_with("runs without delivery markers"), disabled);
}

/// `#582`: on a cluster where one shard is silent, usage writes and marker reads for flag sets on the healthy shard
/// succeed through that shard's per-node client.
#[rstest]
#[tokio::test]
async fn usage_cluster_routes_writes_and_gets_through_healthy_shard() {
    let end = 8191;
    let set = (0..1000)
        .map(|n| format!("set-{n}"))
        .find(|set| slot_of(set) > end)
        .unwrap();
    let (silent, healthy) = (Fake::start_as(true).await, Fake::start_as(true).await);
    let slots = Some(split_slots(silent.port, healthy.port, end));
    silent.set(Script {
        slots: slots.clone(),
        mute: true,
        ..Script::default()
    });
    healthy.set(Script {
        slots,
        ..Script::default()
    });
    let store = connected(store_in_cluster_with(healthy.port, SILENT_TIMEOUTS, "").await).await;
    let sink = ValkeyUsageSink::new(
        Arc::try_unwrap(store).ok().unwrap(),
        Layout::new("").unwrap(),
        Retention::default(),
        Box::new(|| USAGE_NOW),
        "row",
    );
    let records = [UsageRecord {
        flag_set: set,
        ..one_use()[0].clone()
    }];
    let got = semaffore_testhelpers::within_test_timeout("flush", sink.export(&records, 0))
        .await
        .unwrap();
    assert_eq!(got, Ok(()));
    let gets = Arc::new(AtomicUsize::new(0));
    healthy.set(Script {
        slots: Some(split_slots(silent.port, healthy.port, end)),
        hang_up_on: Some("EXEC"),
        get: Some("$-1\r\n".to_owned()),
        gets: Arc::clone(&gets),
        ..Script::default()
    });
    let Err(UsageError::Lost(attempt)) =
        semaffore_testhelpers::within_test_timeout("lost", sink.export(&records, 0))
            .await
            .unwrap()
    else {
        panic!("expected Lost when healthy shard hangs up on EXEC");
    };
    let settled = semaffore_testhelpers::within_test_timeout("settle", async {
        loop {
            let outcome = sink.settle(attempt).await;
            if gets.load(Ordering::SeqCst) > 0 {
                return outcome;
            }
            tokio::task::yield_now().await;
        }
    })
    .await
    .unwrap();
    assert_eq!(settled, Settlement::NotApplied);
}

/// `#583`: a cluster primary replying `-READONLY` with `timeouts.io: 1s` returns `UsageError::ReadOnly` promptly
/// instead of hitting GLIDE's 3x cluster retry timeout and returning `UsageError::Lost`.
#[rstest]
#[tokio::test]
async fn usage_cluster_readonly_returns_readonly_without_cluster_retry_timeout() {
    let fake = Fake::start_as(true).await;
    let writes = Arc::new(AtomicUsize::new(0));
    fake.set(Script {
        slots: Some(slots_of(fake.port)),
        nonempty_exec: Some(
            "-READONLY You can't write against a read only replica.\r\n".to_owned(),
        ),
        writes: Arc::clone(&writes),
        ..Script::default()
    });
    let timeouts = "lookupTimeout: 1s, timeouts: {connect: 1m, io: 1s}";
    let store = connected(store_in_cluster_with(fake.port, timeouts, "").await).await;
    let sink = ValkeyUsageSink::new(
        Arc::try_unwrap(store).ok().unwrap(),
        Layout::new("").unwrap(),
        Retention::default(),
        Box::new(|| USAGE_NOW),
        "row",
    );
    let got = semaffore_testhelpers::within_test_timeout("export", sink.export(&one_use(), 0))
        .await
        .unwrap();
    assert_eq!(got, Err(UsageError::ReadOnly));
    assert!(
        writes.load(Ordering::SeqCst) > 0,
        "probe passed and usage write reached the shard"
    );
}

/// With a password file and one server, a served lookup stands for a probe that got no answer, and the reconnect ends:
/// the lookups go through the one client themselves. The `EXISTS` of the lookup and of its probe lose the connection.
#[rstest]
#[tokio::test]
async fn a_served_lookup_ends_the_reconnect_of_one_server_with_a_password_file() {
    let log = capture_logs();
    let fake = Fake::start().await;
    let dir = tempfile::tempdir().unwrap();
    let file = dir.path().join("password");
    std::fs::write(&file, semaffore_testhelpers::word_of("pass word")).unwrap();
    let extra = format!(
        ", atomic: false, {WORD_FIELD}: {{fromFile: \"{}\"}}",
        file.display()
    );
    let client = connected(store(fake.port, &extra).await).await;
    fake.set(Script {
        hang_up_on: Some("EXISTS"),
        ..Script::default()
    });
    let lost = [Command::Exists {
        key: "lost".to_owned(),
    }];
    let served = [Command::Members {
        key: "served".to_owned(),
        ids: vec!["alice".to_owned()],
    }];
    let started = wait_until(Duration::from_millis(20), async || {
        drop(client.round_trip(&lost).await);
        log.lines_with("opening the lost connection again") > 0
    });
    assert!(started.await, "{}", log.text());
    let open = wait_until(Duration::from_millis(20), async || {
        drop(client.round_trip(&served).await);
        log.lines_with("the connection is open again") > 0
    });
    assert!(open.await, "{}", log.text());
}

/// With replica reads every key of a poll is a request of its own, and the poll is one command, as with primary reads.
#[rstest]
#[case::answered(None, false)]
#[case::one_key_refused(Some("meta-b"), true)]
#[tokio::test]
async fn a_poll_with_replica_reads_records_one_command(
    #[case] refused: Option<&str>,
    #[case] failed: bool,
) {
    let fake = Fake::start_as(true).await;
    let told = Arc::new(Told::default());
    let options = GlideOptions {
        cluster: true,
        read_from: Some(semaffore_valkey::ReadFrom::PreferReplica),
        ..GlideOptions::default()
    };
    options.pass_trace.calls().set(Arc::<Told>::clone(&told));
    let store = connected(store_in_cluster_of(fake.port, TIMEOUTS, "", &options).await).await;
    fake.set(Script {
        key_raw: refused.map(|key| (key.to_owned(), WRONG_TYPE.as_bytes().to_vec())),
        ..Script::default()
    });
    told.0.lock().clear();
    let keys = ["meta-a", "meta-b", "meta-c"].map(str::to_owned);
    assert_eq!(store.metadata(&keys).await.map(|got| got.len()), Ok(3));
    assert_eq!(*told.0.lock(), [failed]);
}

/// `CLUSTER SLOTS` of two nodes that do not know their own addresses: the cluster client takes the host it asked, and
/// no slot has a known owner.
fn unowned_slots(first: u16, second: u16, end: u16) -> String {
    split_slots(first, second, end).replace("$9\r\n127.0.0.1\r\n", "$0\r\n\r\n")
}

/// `#570`: with no known owner each slot is a request of its own, and more slots of a silent node than a cluster call
/// has batches in flight do not use up the time of the poll for the slots after them.
#[rstest]
#[tokio::test]
async fn many_unowned_slots_of_a_silent_node_leave_the_other_slots_answered() {
    let end = 8191;
    let mut keys: Vec<String> = (0..100).map(|n| format!("unowned-{n}")).collect();
    // the requests go in the order of the slots: those of the silent node first
    keys.sort_by_key(|key| slot_of(key));
    let silent_keys = keys.iter().filter(|key| slot_of(key) <= end).count();
    assert!(
        silent_keys > 16 && silent_keys < keys.len(),
        "{silent_keys}"
    );
    let (silent, healthy) = (Fake::start_as(true).await, Fake::start_as(true).await);
    let slots = Some(unowned_slots(silent.port, healthy.port, end));
    silent.set(Script {
        slots: slots.clone(),
        ..Script::default()
    });
    let absent = format!("*10\r\n{}", "$-1\r\n".repeat(10)).into_bytes();
    healthy.set(Script {
        slots: slots.clone(),
        raw: Some(("HMGET", absent)),
        ..Script::default()
    });
    let timeouts = "lookupTimeout: 1s, timeouts: {connect: 1m, io: 5s}";
    let store = connected(store_in_cluster_with(healthy.port, timeouts, "").await).await;
    silent.set(Script {
        slots,
        dead: true,
        ..Script::default()
    });
    let got = tokio::time::timeout(semaffore_testhelpers::test_timeout(), store.metadata(&keys))
        .await
        .unwrap()
        .unwrap();
    let want: Vec<MetaRead> = (0..keys.len())
        .map(|at| {
            if at < silent_keys {
                MetaRead::Failed
            } else {
                MetaRead::Absent
            }
        })
        .collect();
    assert_eq!(got, want);
}
