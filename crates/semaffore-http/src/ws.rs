//! The change stream over WebSocket.
//!
//! Port of semaphore `handler/semaphore/ws_flag_change.go` and `service/stream/websocket.go`. One task per connection reads, pings and writes; a change is encoded once for all
//! the connections of a flag set.

use crate::OverTls;
use crate::STREAM_TAG;
use crate::listen::Place;
use crate::server::MainRoute;
use std::collections::BTreeMap;
use std::pin::{Pin, pin};
use std::sync::Arc;
use std::sync::atomic::{AtomicU64, Ordering};
use std::time::Duration;
use utoipa_axum::router::UtoipaMethodRouter;
use utoipa_axum::routes;

use axum::extract::ws::{CloseFrame, Message, Utf8Bytes, WebSocketUpgrade, close_code};
use axum::extract::{FromRequestParts, Request, State};
use axum::http::{HeaderMap, HeaderName, HeaderValue, Method, StatusCode, header};
use axum::response::{IntoResponse, Response};
use base64::Engine as _;
use base64::engine::general_purpose::STANDARD;
use dashmap::DashMap;
use futures_util::{FutureExt as _, Sink, SinkExt as _, Stream, StreamExt as _};
use semaffore_config::normal_origin;
use semaffore_core::{
    Change, ChangeLane, Difference, EncodeError, InProcess, Registry, ToldFlag, guarded,
};
use semaffore_stream::limiter::Slot;
use serde::{Serialize, Serializer};
use tokio::sync::{broadcast, watch};
use tokio::time::{Instant, MissedTickBehavior};
use tokio_tungstenite::tungstenite;
use tokio_util::task::TaskTracker;

use crate::{server::AppState, streams::OpenStream};

/// The path of the change stream.
pub const WS_PATH: &str = "/stream/v1/ws/flag/change";

/// The changes that may wait for one client (semaphore `WebsocketQueueDepth`). A change is a difference, so it can be
/// neither skipped nor merged once sent on: a client that falls further behind is closed.
pub const WS_QUEUE: usize = 64;

const WRITE_TIMEOUT: Duration = Duration::from_secs(10);
const CLOSE_TIMEOUT: Duration = Duration::from_millis(500);
const PING_INTERVAL: Duration = Duration::from_secs(1);
const PONG_TIMEOUT: Duration = Duration::from_secs(60);
const MAX_READ: usize = 512;
const READ_BUFFER: usize = 1024;

/// One change, as every client of its flag set gets it.
#[derive(Debug, Clone)]
struct Notice {
    snapshot: u64,
    text: Utf8Bytes,
}

/// The clients of the stream by flag set, and why the relay closed some of them.
#[derive(Debug, Default)]
pub struct Broadcaster {
    /// A flag set without a client is not held. Each channel holds the last [`WS_QUEUE`] changes, once for all.
    groups: DashMap<String, broadcast::Sender<Notice>>,
    queue_full: AtomicU64,
    write_timeouts: AtomicU64,
    write_errors: AtomicU64,
    writes: AtomicU64,
    stale: AtomicU64,
    /// The tasks of the connections, which end after the hold that follows a close frame.
    sockets: TaskTracker,
}

/// The connections that the relay closed for their own fault, since the start.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq, Serialize, utoipa::ToSchema)]
#[serde(rename_all = "camelCase")]
pub struct Closed {
    /// The queue of changes waiting for the client was full.
    pub queue_full: u64,
    /// A write did not end in time.
    pub write_timeouts: u64,
    /// A write failed.
    pub write_errors: u64,
}

/// The three lists of one change message, in the order of semaphore `flagChangeNames`.
#[derive(Serialize)]
struct Names<D, A, U> {
    deleted: D,
    added: A,
    updated: U,
}

/// The keys of a map, each with `{}`.
struct Keys<'a, V>(&'a BTreeMap<String, V>);

impl<V> Serialize for Keys<'_, V> {
    fn serialize<S: Serializer>(&self, serializer: S) -> Result<S::Ok, S::Error> {
        serializer.collect_map(self.0.keys().map(|key| (key, Nothing {})))
    }
}

/// `{}`.
#[derive(Serialize)]
struct Nothing {}

/// The text of the message of `difference`: the names, and the final newline of Go's encoder.
///
///
/// # Errors
/// The serialiser failed, which names cannot make it do.
fn message(difference: &Difference) -> Result<String, serde_json::Error> {
    let names = Names {
        deleted: Keys(&difference.deleted),
        added: Keys(&difference.added),
        updated: Keys(&difference.updated),
    };
    let mut text = semaffore_config::gojson::to_vec_sized(&names, 128)?;
    text.push(b'\n');
    // the serialiser writes text only
    Ok(String::from_utf8(text).unwrap_or_default())
}

impl Broadcaster {
    /// Resolves once no task of a connection is left. One gives up its place under the cap when its close frame is
    /// written and then keeps the socket for a moment, so that the client reads the frame; a stop waits for that too.
    ///
    /// ```
    /// # let runtime = tokio::runtime::Builder::new_current_thread().build().unwrap();
    /// # runtime.block_on(async {
    /// // no client is connected
    /// semaffore_http::Broadcaster::default().connections_ended().await;
    /// # });
    /// ```
    pub async fn connections_ended(&self) {
        self.sockets.close();
        self.sockets.wait().await;
    }

    /// Queue `change` for the clients of its flag set. It waits for none of them.
    ///
    /// ```
    /// use semaffore_core::{Change, ConfigIdentity, Difference};
    /// use semaffore_core::{FlagSetState, Snapshot};
    /// use semaffore_http::Broadcaster;
    ///
    /// let set = FlagSetState::shared(
    ///     "a".to_owned(),
    ///     Vec::new(),
    ///     Default::default(),
    ///     "1".to_owned(),
    ///     Default::default(),
    /// );
    /// let snapshot = Snapshot::after(&Snapshot::default(), vec![set]);
    /// let identity: ConfigIdentity = snapshot.identity(&snapshot.public().expect("public"));
    /// let broadcaster = Broadcaster::default();
    /// broadcaster.publish(&Change {
    ///     flag_set: "a".to_owned(),
    ///     difference: Difference::default(),
    ///     identity,
    ///     served: None,
    ///     removed: false,
    /// });
    /// assert_eq!(broadcaster.clients(), 0);
    /// ```
    pub fn publish(&self, change: &Change) {
        if !self.groups.contains_key(&change.flag_set) {
            return;
        }
        if let Ok(text) = message(&change.difference) {
            self.send(change, text);
        }
    }

    async fn tell(&self, change: Change, in_process: Option<Arc<InProcess>>) {
        // a flag set that is gone has no client left to tell: the publication that removed it ends them
        if change.removed {
            return;
        }
        let Some(in_process) = in_process else {
            self.publish(&change);
            return;
        };
        if !self.groups.contains_key(&change.flag_set) {
            return;
        }
        let made = tokio::task::spawn_blocking(move || {
            let text = full_message(&change.difference, &in_process);
            (change, text)
        });
        match made.await {
            Ok((change, Ok(text))) => self.send(&change, text),
            Ok((_, Err(_))) | Err(_) => {
                tracing::error!("a flag change could not be encoded for its streams");
            }
        }
    }

    fn send(&self, change: &Change, text: String) {
        if let Some(group) = self.groups.get(&change.flag_set) {
            // fails only with no client left
            let _ = group.send(Notice {
                snapshot: change.identity.number,
                text: text.into(),
            });
        }
    }

    fn subscribe(&self, flag_set: &str) -> broadcast::Receiver<Notice> {
        self.groups
            .entry(flag_set.to_owned())
            .or_insert_with(|| broadcast::channel(WS_QUEUE).0)
            .subscribe()
    }

    fn leave(&self, flag_set: &str, receiver: broadcast::Receiver<Notice>) {
        drop(receiver);
        self.groups
            .remove_if(flag_set, |_, group| group.receiver_count() == 0);
    }

    /// The clients that are registered now.
    #[must_use]
    pub fn clients(&self) -> usize {
        self.groups.iter().map(|group| group.receiver_count()).sum()
    }

    /// The change messages that clients took (semaphore `Writes`).
    ///
    /// ```
    /// assert_eq!(semaffore_http::Broadcaster::default().writes(), 0);
    /// ```
    #[must_use]
    pub fn writes(&self) -> u64 {
        self.writes.load(Ordering::Relaxed)
    }

    /// The changes that a client did not get because the state it joined at already held them.
    ///
    /// ```
    /// assert_eq!(semaffore_http::Broadcaster::default().stale(), 0);
    /// ```
    #[must_use]
    pub fn stale(&self) -> u64 {
        self.stale.load(Ordering::Relaxed)
    }

    /// The flag sets that have clients.
    ///
    /// ```
    /// assert_eq!(semaffore_http::Broadcaster::default().flag_sets(), 0);
    /// ```
    #[must_use]
    pub fn flag_sets(&self) -> usize {
        self.groups.len()
    }

    /// The connections closed so far, by reason.
    #[must_use]
    pub fn closed(&self) -> Closed {
        Closed {
            queue_full: self.queue_full.load(Ordering::Relaxed),
            write_timeouts: self.write_timeouts.load(Ordering::Relaxed),
            write_errors: self.write_errors.load(Ordering::Relaxed),
        }
    }
}

/// The text of the message of `difference` with the definitions of the flags (semaphore `inProcessForms`).
///
/// ```
/// use semaffore_core::Difference;
/// use semaffore_core::InProcess;
/// use semaffore_http::full_message;
///
/// let text = full_message(&Difference::default(), &InProcess::default())?;
/// assert_eq!(text, "{\"deleted\":{},\"added\":{},\"updated\":{}}\n");
/// # Ok::<(), semaffore_core::EncodeError>(())
/// ```
///
/// # Errors
/// [`EncodeError`] when a flag has no JSON form.
pub fn full_message(
    difference: &Difference,
    in_process: &InProcess,
) -> Result<String, EncodeError> {
    let side = |(key, flag): (&String, &ToldFlag)| member(key, &flag.definition(key, in_process)?);
    let updated = difference.updated.iter().map(|(key, update)| {
        let mut sides = b"{\"old_value\":".to_vec();
        sides.append(&mut update.before.definition(key, in_process)?);
        sides.extend_from_slice(b",\"new_value\":");
        sides.append(&mut update.after.definition(key, in_process)?);
        sides.push(b'}');
        member(key, &sides)
    });
    let mut text = b"{\"deleted\":".to_vec();
    object(&mut text, difference.deleted.iter().map(side))?;
    text.extend_from_slice(b",\"added\":");
    object(&mut text, difference.added.iter().map(side))?;
    text.extend_from_slice(b",\"updated\":");
    object(&mut text, updated)?;
    text.extend_from_slice(b"}\n");
    // the serialiser writes text only
    Ok(String::from_utf8(text).unwrap_or_default())
}

/// `"key":value`.
fn member(key: &str, value: &[u8]) -> Result<Vec<u8>, EncodeError> {
    let mut member = semaffore_config::gojson::to_vec(&key).map_err(|_| EncodeError)?;
    member.push(b':');
    member.extend_from_slice(value);
    Ok(member)
}

fn object(
    text: &mut Vec<u8>,
    members: impl Iterator<Item = Result<Vec<u8>, EncodeError>>,
) -> Result<(), EncodeError> {
    text.push(b'{');
    for (at, member) in members.enumerate() {
        if at > 0 {
            text.push(b',');
        }
        text.append(&mut member?);
    }
    text.push(b'}');
    Ok(())
}

/// Hand each change of `lane` to the clients of `broadcaster`, until the feed is closed.
///
/// With `in_process` the message
/// holds the definitions of the flags, which may write segment members into rules, so it is made on a blocking thread.
pub async fn publish_changes(
    broadcaster: Arc<Broadcaster>,
    lane: ChangeLane,
    in_process: Option<Arc<InProcess>>,
) {
    lane.each("change publisher", move |change| {
        let (broadcaster, in_process) = (Arc::clone(&broadcaster), in_process.clone());
        async move { broadcaster.tell(change, in_process).await }
    })
    .await;
}

/// What the route of the stream needs, next to the limiter.
#[derive(Debug, Clone)]
pub struct WsSettings {
    /// The clients of the stream.
    pub broadcaster: Arc<Broadcaster>,
    /// The origins a browser may come from next to the relay's own (`server.streams.allowedOrigins`), as read from the
    /// configuration.
    pub allowed_origins: Vec<String>,
    /// Whether the relay logs at debug level: the 401 then carries the error, as in semaphore.
    pub debug: bool,
}

/// Whether a request with this `Origin` may open the stream.
///
/// As semaphore `checkOrigin`: none (not a browser), a listed
/// one, any with `*`, or the relay's own as its `Host` names it. On a TLS connection the own origin must be `https`.
///
/// ```
/// use semaffore_http::origin_allowed;
///
/// assert!(origin_allowed(None, Some("relay.test"), false, &[]));
/// assert!(origin_allowed(Some("HTTPS://Relay.test:443"), Some("relay.test"), true, &[]));
/// assert!(!origin_allowed(Some("http://relay.test"), Some("relay.test"), true, &[]));
/// assert!(!origin_allowed(Some("https://other.test"), Some("relay.test"), false, &[]));
/// assert!(origin_allowed(Some("https://other.test"), Some("relay.test"), false, &["*".to_owned()]));
/// ```
#[must_use]
pub fn origin_allowed(
    origin: Option<&str>,
    host: Option<&str>,
    tls: bool,
    allowed: &[String],
) -> bool {
    let Some(origin) = origin.filter(|origin| !origin.is_empty()) else {
        return true;
    };
    let normal = normal_origin(origin);
    let listed = normal.clone().unwrap_or_else(|| origin.to_lowercase());
    if allowed.iter().any(|one| one == "*" || *one == listed) {
        return true;
    }
    let (Some(normal), Some(host)) = (normal, host.filter(|host| !host.is_empty())) else {
        return false;
    };
    let Some((scheme, theirs)) = normal.split_once("://") else {
        return false;
    };
    if tls && scheme != "https" {
        return false;
    }
    // the `Host` as an origin of the scheme of the connection writes it: without the default port of that scheme
    let own = normal_origin(&format!("{}://{host}", if tls { "https" } else { "http" }));
    own.as_deref()
        .and_then(|own| own.split_once("://"))
        .is_some_and(|(_, ours)| ours == theirs)
}

/// Whether `token` is in the comma separated token lists of the headers `name`, without case. As gorilla
/// `tokenListContainsValue`, a line is read up to its first element that is no token.
fn has_token(headers: &HeaderMap, name: &HeaderName, token: &str) -> bool {
    headers.get_all(name).iter().any(|value| {
        String::from_utf8_lossy(value.as_bytes())
            .split(',')
            .map(|part| part.trim_matches([' ', '\t']))
            .take_while(|part| HeaderName::from_bytes(part.as_bytes()).is_ok())
            .any(|part| part.eq_ignore_ascii_case(token))
    })
}

/// The answer of `http.Error` of Go with the text of the status; a 426 names the protocol, as gorilla does.
fn refusal(status: StatusCode) -> Response {
    let text = format!("{}\n", status.canonical_reason().unwrap_or_default());
    let mut response = (status, text).into_response();
    let headers = response.headers_mut();
    headers.insert(
        header::SEC_WEBSOCKET_VERSION,
        HeaderValue::from_static("13"),
    );
    if status == StatusCode::UPGRADE_REQUIRED {
        headers.insert(header::UPGRADE, HeaderValue::from_static("websocket"));
    }
    response
}

/// The checks of the Go upgrader, in its order (gorilla `Upgrade`).
fn checked(request: &Request, allowed: &[String]) -> Result<(), StatusCode> {
    let headers = request.headers();
    if !has_token(headers, &header::CONNECTION, "upgrade") {
        return Err(StatusCode::BAD_REQUEST);
    }
    if !has_token(headers, &header::UPGRADE, "websocket") {
        return Err(StatusCode::UPGRADE_REQUIRED);
    }
    if request.method() != Method::GET {
        return Err(StatusCode::METHOD_NOT_ALLOWED);
    }
    if !has_token(headers, &header::SEC_WEBSOCKET_VERSION, "13") {
        return Err(StatusCode::BAD_REQUEST);
    }
    // a value that is no ASCII is compared all the same, as in Go: left out, the origin would pass
    let text = |name| {
        let value = headers.get(name);
        value.map(|value| String::from_utf8_lossy(value.as_bytes()))
    };
    let tls = request.extensions().get::<OverTls>().is_some();
    let (origin, host) = (text(header::ORIGIN), text(header::HOST));
    if !origin_allowed(origin.as_deref(), host.as_deref(), tls, allowed) {
        return Err(StatusCode::FORBIDDEN);
    }
    let nonce = headers.get(header::SEC_WEBSOCKET_KEY);
    if !nonce.is_some_and(|nonce| STANDARD.decode(nonce).is_ok_and(|bytes| bytes.len() == 16)) {
        return Err(StatusCode::BAD_REQUEST);
    }
    Ok(())
}

/// Why the relay ends a connection.
#[derive(Debug, Clone, Copy)]
enum End {
    /// The client left, or cannot be written to.
    Gone,
    /// The client closed: the reply is still to be written.
    Closed,
    /// The access ended or the relay stops: 1001.
    Away,
    /// The client sent more than it may: 1009.
    TooBig,
}

/// How a socket is held after the close frame of the relay.
#[derive(Debug, Clone, Copy)]
enum Hold {
    /// Until the close of the client.
    Answer,
    /// For the whole time: the frames of the client cannot be read.
    Time,
}

/// What one connection holds.
struct Connection<S> {
    socket: S,
    broadcaster: Arc<Broadcaster>,
    publications: watch::Receiver<u64>,
    registry: Arc<Registry>,
    stream: OpenStream,
    slot: Arc<Slot>,
}

/// What a connection needs of its socket: the upgraded [`WebSocket`](axum::extract::ws::WebSocket), or one that stands
/// in for it.
pub trait Socket:
    Stream<Item = Result<Message, axum::Error>> + Sink<Message, Error = axum::Error> + Unpin + Send
{
}

impl<S> Socket for S where
    S: Stream<Item = Result<Message, axum::Error>>
        + Sink<Message, Error = axum::Error>
        + Unpin
        + Send
{
}

/// Whether a write failed because its time was over.
fn timed_out(error: &(dyn std::error::Error + 'static)) -> bool {
    std::iter::successors(Some(error), |inner| inner.source())
        .filter_map(|inner| inner.downcast_ref::<std::io::Error>())
        .any(|inner| inner.kind() == std::io::ErrorKind::TimedOut)
}

/// The task of one connection: serve the client on `socket` until either side ends it.
///
/// The client is registered in `broadcaster` until the connection ends: it leaves before the hold that may follow a
/// close frame. `socket` is dropped when the call returns. A panic is logged, counted as a failed write and ends this
/// client alone. The route calls this with the upgraded socket.
///
/// ```
/// use std::sync::Arc;
///
/// use axum::extract::ws::WebSocket;
/// use semaffore_core::Registry;
/// use semaffore_http::OpenStream;
/// use semaffore_http::{Broadcaster, serve_socket};
///
/// async fn upgraded(socket: WebSocket, registry: Arc<Registry>, stream: OpenStream) {
///     serve_socket(socket, Arc::new(Broadcaster::default()), registry, stream).await;
/// }
/// ```
pub async fn serve_socket<S: Socket>(
    socket: S,
    broadcaster: Arc<Broadcaster>,
    registry: Arc<Registry>,
    stream: OpenStream,
) {
    let name = stream.flag_set_name().to_owned();
    // in this order: what changes after the subscription reaches it, what changed before is in the state
    let publications = registry.watch_publications();
    let mut notices = broadcaster.subscribe(&name);
    let snapshot = registry.load();
    let floor = snapshot.number();
    // as semaphore `turnAway`: a client whose access ended while it was set up is told all the same
    let allowed = stream.is_allowed(&snapshot);
    drop(snapshot);
    let slot = stream.slot();
    let mut connection = Connection {
        socket,
        broadcaster: Arc::clone(&broadcaster),
        publications,
        registry,
        stream,
        slot,
    };
    // a panic is logged, and the client leaves the broadcaster all the same
    let ran = guarded("websocket connection", async {
        let end = if allowed {
            connection.run(&mut notices, floor).await
        } else {
            End::Away
        };
        connection.close(end).await
    })
    .await;
    // the registration and the place are given up ahead of the hold, as semaphore releases them
    broadcaster.leave(&name, notices);
    match ran {
        // as semaphore, whose writer counts a write that panics as a failed one
        None => {
            broadcaster.write_errors.fetch_add(1, Ordering::Relaxed);
        }
        Some(Some(hold)) => {
            connection.slot.release();
            guarded("websocket close", connection.hold(hold)).await;
        }
        Some(None) => {}
    }
}

fn maybe_reset_silent(silent: Pin<&mut tokio::time::Sleep>, prev: Instant, next: Instant) {
    if next != prev {
        silent.reset(next);
    }
}

impl<S: Socket> Connection<S> {
    fn is_allowed(&self) -> bool {
        self.stream.is_allowed(&self.registry.peek())
    }

    async fn run(&mut self, notices: &mut broadcast::Receiver<Notice>, floor: u64) -> End {
        let start = Instant::now();
        let first = start.checked_add(PING_INTERVAL).unwrap_or(start);
        let mut pings = tokio::time::interval_at(first, PING_INTERVAL);
        // as Go's ticker, which drops the ticks that nothing took: a long write is followed by one ping, not a row of them
        pings.set_missed_tick_behavior(MissedTickBehavior::Skip);
        let mut silent_at = pong_due();
        let mut silent = pin!(tokio::time::sleep_until(silent_at));
        loop {
            let prev = silent_at;
            let next = tokio::select! {
                biased;
                () = self.slot.ended() => return End::Away,
                changed = self.publications.changed() => {
                    if changed.is_err() || !self.is_allowed() {
                        return End::Away;
                    }
                    continue;
                }
                () = &mut silent => return End::Gone,
                // one a second at most, so it holds back nothing below
                _ = pings.tick() => Message::Ping(axum::body::Bytes::new()),
                notice = notices.recv() => {
                    if let Some(end) = self.deliver(notice, floor, &mut silent_at).await {
                        return end;
                    }
                    maybe_reset_silent(silent.as_mut(), prev, silent_at);
                    continue;
                }
                // last, so that a client that never stops sending holds back nothing above
                received = self.socket.next() => {
                    if let Some(end) = heard(received, &mut silent_at) {
                        return end;
                    }
                    maybe_reset_silent(silent.as_mut(), prev, silent_at);
                    continue;
                }
            };
            if let Some(end) = self.send(next).await {
                return end;
            }
        }
    }

    /// Hand one notice of a change to the client, then hear what it has sent. How the connection ends, if it does.
    async fn deliver(
        &mut self,
        notice: Result<Notice, broadcast::error::RecvError>,
        floor: u64,
        silent_at: &mut Instant,
    ) -> Option<End> {
        match notice {
            Ok(notice) if notice.snapshot < floor => {
                self.broadcaster.stale.fetch_add(1, Ordering::Relaxed);
                None
            }
            Ok(notice) => {
                if let Some(end) = self.send(Message::Text(notice.text)).await {
                    return Some(end);
                }
                self.broadcaster.writes.fetch_add(1, Ordering::Relaxed);
                // what the client sent is read between two changes (semaphore reads beside its writers):
                // changes that keep coming hold back neither its pong nor its close
                let received = self.socket.next().now_or_never()?;
                heard(received, silent_at)
            }
            Err(broadcast::error::RecvError::Lagged(_)) => {
                self.broadcaster.queue_full.fetch_add(1, Ordering::Relaxed);
                // semaphore `dropClient` closes it, with a close frame where the socket takes one
                Some(End::Away)
            }
            Err(broadcast::error::RecvError::Closed) => Some(End::Away),
        }
    }

    /// Write `message` if the caller may still have it. A write that waits is cut when the access ends.
    async fn send(&mut self, message: Message) -> Option<End> {
        if !self.is_allowed() {
            return Some(End::Away);
        }
        let allowed = self.stream.access();
        let (publications, registry) = (&mut self.publications, &self.registry);
        let revoked = async {
            while allowed(&registry.peek()) {
                if publications.changed().await.is_err() {
                    break;
                }
            }
        };
        let write = tokio::time::timeout(WRITE_TIMEOUT, self.socket.send(message));
        let mut write = pin!(write);
        let counter = tokio::select! {
            biased;
            // a stop cuts a write only when one more look finds the socket not taking it: the client of one that goes
            // through is told with a close frame by the next look at the slot, not by a socket dropped without one
            () = self.slot.ended() => {
                // the stop wins over `revoked` below, and the look would hand the message over
                if !allowed(&registry.peek()) {
                    return Some(End::Gone);
                }
                match write.as_mut().now_or_never() {
                    Some(Ok(Ok(()))) => return None,
                    Some(_) | None => return Some(End::Gone),
                }
            }
            () = revoked => return Some(End::Gone),
            written = &mut write => match written {
                Ok(Ok(())) => return None,
                // the write timeout of the listener's socket may end the write first
                Ok(Err(error)) if !timed_out(&error) => &self.broadcaster.write_errors,
                Ok(Err(_)) | Err(_) => &self.broadcaster.write_timeouts,
            },
        };
        counter.fetch_add(1, Ordering::Relaxed);
        Some(End::Gone)
    }

    /// Tell the client why, where it can be told; the socket is closed by the drop. What the socket is still to be
    /// held for, after a close frame of the relay.
    async fn close(&mut self, end: End) -> Option<Hold> {
        let (code, hold) = match end {
            End::Gone => return None,
            End::Closed => {
                // the next read writes the close that the library holds back, as gorilla's close handler answers
                let _ = tokio::time::timeout(CLOSE_TIMEOUT, self.socket.next()).await;
                return None;
            }
            End::Away => (close_code::AWAY, Hold::Answer),
            End::TooBig => (close_code::SIZE, Hold::Time),
        };
        let frame = CloseFrame {
            code,
            reason: Utf8Bytes::default(),
        };
        let told = self.socket.send(Message::Close(Some(frame)));
        let told = tokio::time::timeout(CLOSE_TIMEOUT, told).await;
        matches!(told, Ok(Ok(()))).then_some(hold)
    }

    /// Keep the socket, for a bounded time, so that the client reads the close frame: a socket dropped with a frame of
    /// the client still to come is reset, and the client's write then fails ahead of its read.
    async fn hold(&mut self, hold: Hold) {
        match hold {
            Hold::Answer => {
                let answer = async {
                    while let Some(Ok(message)) = self.socket.next().await {
                        if matches!(message, Message::Close(_)) {
                            break;
                        }
                    }
                };
                let _ = tokio::time::timeout(CLOSE_TIMEOUT, answer).await;
            }
            // after an over-long message the frames cannot be read: the whole time, where semaphore reads the bytes
            // and drops them until the client ends the connection
            Hold::Time => tokio::time::sleep(CLOSE_TIMEOUT).await,
        }
    }
}

/// What a frame of the client, or the end of its frames, means for the connection; a pong moves `silent_at`.
fn heard(received: Option<Result<Message, axum::Error>>, silent_at: &mut Instant) -> Option<End> {
    match received {
        Some(Ok(Message::Pong(_))) => {
            *silent_at = pong_due();
            None
        }
        Some(Ok(Message::Close(_))) => Some(End::Closed),
        Some(Ok(_)) => None,
        None => Some(End::Gone),
        Some(Err(error)) => Some(failed_read(error)),
    }
}

fn pong_due() -> Instant {
    let now = Instant::now();
    now.checked_add(PONG_TIMEOUT).unwrap_or(now)
}

fn failed_read(error: axum::Error) -> End {
    match error.into_inner().downcast_ref::<tungstenite::Error>() {
        Some(tungstenite::Error::Capacity(_)) => End::TooBig,
        _ => End::Gone,
    }
}

/// The stream of the changes of the flags, over a websocket.
// the key and the slot were checked ahead of the router
#[utoipa::path(
    get,
    path = WS_PATH,
    tag = STREAM_TAG,
    responses(
        (status = 101, description = "The connection is a websocket"),
        (status = 400, description = "Not a websocket handshake"),
        (status = 401, description = "No key, or a wrong one"),
        (status = 403, description = "The origin is not allowed"),
        (status = 405, description = "A handshake that is not a `GET`"),
        (status = 426, description = "The connection asks for an upgrade to another protocol"),
        (status = 503, description = "Too many open streams, or the relay is stopping"),
    ),
    security(("XApiKeyAuth" = []), ("BearerAuth" = []), ("ApiKeyQueryAuth" = []), ()),
)]
async fn ws_events(State(state): State<AppState>, request: Request) -> Response {
    let (Some(stream), Some(ws)) = (
        request.extensions().get::<OpenStream>().cloned(),
        state.settings.ws.clone(),
    ) else {
        return StatusCode::NOT_FOUND.into_response();
    };
    if let Err(status) = checked(&request, &ws.allowed_origins) {
        return refusal(status);
    }
    let place = request.extensions().get::<Place>().cloned();
    let (mut parts, _) = request.into_parts();
    // gorilla takes a token of a list, the extractor the whole value only
    for (name, token) in [
        (header::CONNECTION, "upgrade"),
        (header::UPGRADE, "websocket"),
        (header::SEC_WEBSOCKET_VERSION, "13"),
    ] {
        parts.headers.insert(name, HeaderValue::from_static(token));
    }
    let Ok(upgrade) = WebSocketUpgrade::from_request_parts(&mut parts, &()).await else {
        return refusal(StatusCode::BAD_REQUEST);
    };
    let registry = Arc::clone(&state.registry);
    let sockets = ws.broadcaster.sockets.clone();
    upgrade
        .read_buffer_size(READ_BUFFER)
        .write_buffer_size(0)
        .max_message_size(MAX_READ)
        .max_frame_size(MAX_READ)
        .on_upgrade(move |socket| {
            sockets.track_future(async move {
                // the socket counts among the connections of its listener until it ends
                let _place = place;
                serve_socket(socket, ws.broadcaster, registry, stream).await;
            })
        })
}

impl MainRoute {
    /// The route of the websocket stream.
    pub(crate) fn websocket_route() -> UtoipaMethodRouter<AppState> {
        routes!(ws_events)
    }
}
