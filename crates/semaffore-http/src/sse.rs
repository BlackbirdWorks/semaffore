//! The change stream over server-sent events and what bulk answers say of it: port of semaphore
//! `handler/semaphore/sse_flag_change.go`, `service/stream/sse.go` and `buildEventStreams`.

use crate::STREAM_TAG;
use crate::StreamRefusal;
use crate::server::MainRoute;
use std::convert::Infallible;
use std::fmt;
use std::future::ready;
use std::sync::Arc;
use utoipa_axum::router::UtoipaMethodRouter;
use utoipa_axum::routes;

use axum::extract::{Request, State};
use axum::http::{HeaderValue, Method, StatusCode, Version, header};
use axum::response::sse::{Event, Sse};
use axum::response::{IntoResponse, Response};
use futures_util::FutureExt as _;
use futures_util::stream::{self, StreamExt};
use percent_encoding::{AsciiSet, NON_ALPHANUMERIC, utf8_percent_encode};
use semaffore_core::Registry;
use semaffore_stream::hub::{Hub, Message, Subscription, config_of};
use semaffore_stream::limiter::Slot;
use serde::Serialize;
use tokio::sync::watch;

use crate::{server::AppState, streams::OpenStream};

/// The path of the change stream.
pub const SSE_PATH: &str = "/stream/v1/sse/flag/change";

/// The bytes that Go's `url.QueryEscape` escapes; a space is `+` there.
const QUERY: &AsciiSet = &NON_ALPHANUMERIC
    .remove(b'-')
    .remove(b'_')
    .remove(b'.')
    .remove(b'~');

/// What the route of the stream needs, next to the limiter.
#[derive(Debug, Clone)]
pub struct SseSettings {
    /// The clients of the stream.
    pub hub: Arc<Hub>,
    /// Whether the relay logs at debug level: the 401 then carries the error, as in semaphore.
    pub debug: bool,
}

/// The stream that bulk answers advertise (`server.streams.sse.publicUrl`).
pub struct Advertised {
    url: String,
    inactivity_delay_sec: Option<u64>,
}

impl fmt::Debug for Advertised {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("Advertised").finish_non_exhaustive()
    }
}

impl Advertised {
    /// The stream under the public URL of the relay.
    ///
    /// ```
    /// use semaffore_http::Advertised;
    ///
    /// let stream = Advertised::new("https://flags.example.com/", Some(9));
    /// let written = serde_json::to_string(&stream.of(Some(b"a key*")))?;
    /// let expected = format!(
    ///     r#"{{"type":"sse","url":"https://flags.example.com/stream/v1/sse/flag/change?apiKey={}","inactivityDelaySec":9}}"#,
    ///     "a+key%2A",
    /// );
    /// assert_eq!(written, expected);
    /// # Ok::<(), serde_json::Error>(())
    /// ```
    #[must_use]
    pub fn new(base_url: &str, inactivity_delay_sec: Option<u64>) -> Self {
        Self {
            url: format!("{}{SSE_PATH}", base_url.trim_end_matches('/')),
            inactivity_delay_sec,
        }
    }

    /// The entry for a caller: its URL holds the key of the caller, so it must never be logged.
    #[must_use]
    pub fn of(&self, key: Option<&[u8]>) -> EventStream<'_> {
        let text = key.and_then(|key| std::str::from_utf8(key).ok());
        let url = text.map_or_else(
            || self.url.clone(),
            |key| {
                // a `%20` of the output can only stand for a space: a `%` of the key is written `%25`
                let key = utf8_percent_encode(key, QUERY)
                    .to_string()
                    .replace("%20", "+");
                format!("{}?apiKey={key}", self.url)
            },
        );
        EventStream {
            kind: "sse",
            url: url.into(),
            inactivity_delay_sec: self.inactivity_delay_sec,
        }
    }
}

/// One entry of `eventStreams`.
#[derive(Serialize, utoipa::ToSchema)]
#[schema(as = eventStream)]
pub struct EventStream<'a> {
    #[serde(rename = "type")]
    kind: &'static str,
    #[schema(value_type = String)]
    url: std::borrow::Cow<'a, str>,
    #[serde(rename = "inactivityDelaySec", skip_serializing_if = "Option::is_none")]
    inactivity_delay_sec: Option<u64>,
}

impl fmt::Debug for EventStream<'_> {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("EventStream").finish_non_exhaustive()
    }
}

/// What one open stream holds until its client leaves or it is ended.
struct Live {
    client: Subscription,
    stream: OpenStream,
    slot: Arc<Slot>,
    publications: watch::Receiver<u64>,
    registry: Arc<Registry>,
    /// The preamble and the event that catches the client up.
    first: std::vec::IntoIter<Event>,
    /// The connection has not yet asked for what follows `first`, so not all of it was written.
    starting: bool,
    hub: Arc<Hub>,
}

impl Drop for Live {
    fn drop(&mut self) {
        if self.starting {
            self.hub.count_start_failure();
        }
    }
}

impl Live {
    fn is_allowed(&self) -> bool {
        self.stream.is_allowed(&self.registry.peek())
    }

    /// The next frame; none ends the stream. The rights are looked at before each frame, so that a client whose
    /// access ended gets nothing of what was published since.
    async fn next(&mut self) -> Option<Event> {
        if let Some(frame) = self.first.next() {
            // the body is read after the handler returned: the access or the relay may have ended since
            let ended = self.slot.ended().now_or_never().is_some();
            let sent = (!ended && self.is_allowed()).then_some(frame);
            return sent;
        }
        // the connection took the first frames; it may buffer them, so they need not have left the socket
        self.starting = false;
        loop {
            tokio::select! {
                biased;
                () = self.slot.ended() => return None,
                changed = self.publications.changed() => {
                    changed.ok()?;
                    if !self.is_allowed() {
                        return None;
                    }
                }
                message = self.client.next() => {
                    let message = message?;
                    return self.is_allowed().then(|| match message {
                        Message::Event(event) => frame(&event.id, &event.data),
                        Message::Heartbeat => Event::default().comment("heartbeat"),
                    });
                }
            }
        }
    }
}

/// In the extensions of an answer that is a stream of events, for the headers of the port and for the listener, which
/// ends a stream whose body it cannot poll.
#[derive(Clone)]
pub(crate) struct Streamed {
    stream: OpenStream,
    registry: Arc<Registry>,
}

impl Streamed {
    /// Resolves when the stream has to end: its slot ended, or its caller may no longer read its flag set.
    pub(crate) async fn ended(self) {
        let mut publications = self.registry.watch_publications();
        let slot = self.stream.slot();
        while self.stream.is_allowed(&self.registry.peek()) {
            tokio::select! {
                () = slot.ended() => return,
                changed = publications.changed() => if changed.is_err() {
                    return;
                },
            }
        }
    }
}

fn frame(id: &str, data: &str) -> Event {
    Event::default().id(id).data(data).event("message")
}

/// The stream of the changes of the flags, as server-sent events.
// the key and the slot were checked ahead of the router
#[utoipa::path(
    get,
    path = SSE_PATH,
    tag = STREAM_TAG,
    params(("Last-Event-ID" = Option<String>, Header, description = "The last event that the client has seen")),
    responses(
        (status = 200, description = "The events", content_type = "text/event-stream", body = String),
        (status = 401, description = "No key, or a wrong one"),
        (status = 503, description = "Too many open streams, or the relay is stopping"),
    ),
    security(("XApiKeyAuth" = []), ("BearerAuth" = []), ("ApiKeyQueryAuth" = []), ()),
)]
async fn sse_events(State(state): State<AppState>, request: Request) -> Response {
    ready(AppState::sse_response(&state, &request)).await
}

impl AppState {
    fn sse_response(state: &Self, request: &Request) -> Response {
        let (Some(stream), Some(sse)) = (
            request.extensions().get::<OpenStream>().cloned(),
            state.settings.sse.as_ref(),
        ) else {
            return StatusCode::NOT_FOUND.into_response();
        };
        // in this order: what changes after the subscription reaches it, what changed before is in the state
        let publications = state.registry.watch_publications();
        let name = stream.flag_set_name();
        let mut client = sse.hub.subscribe(name, stream.is_anonymous());
        let snapshot = state.registry.load();
        let Some(current) =
            config_of(&snapshot, name, state.clock.now()).filter(|_| stream.is_allowed(&snapshot))
        else {
            return StreamRefusal::Key { debug: sse.debug }.respond();
        };
        // a value that is no text is no id of ours: the client is behind
        let last = request
            .headers()
            .get("last-event-id")
            .map(|value| String::from_utf8_lossy(value.as_bytes()));
        let catch_up = client.begin(&current, last.as_deref());

        let mut first = vec![Event::default().comment("connected")];
        let slot = stream.slot();
        if let Some(limiter) = state.settings.streams.as_deref() {
            let delay = limiter.reconnect_delay();
            if !delay.is_zero() {
                first.push(Event::default().retry(delay));
            }
        }
        first.extend(catch_up.map(|event| frame(&event.id, &event.data)));
        // a HEAD request has no body to take, and its writes do not fail in Go
        let starting = request.method() != Method::HEAD;
        let streamed = Streamed {
            stream: stream.clone(),
            registry: Arc::clone(&state.registry),
        };
        let live = Live {
            starting,
            hub: Arc::clone(&sse.hub),
            client,
            stream,
            slot,
            publications,
            registry: Arc::clone(&state.registry),
            first: first.into_iter(),
        };
        let live = stream::unfold(live, |mut live| async move {
            let event = live.next().await?;
            Some((event, live))
        });
        let frames = live.map(Ok::<_, Infallible>);
        let mut response = Sse::new(frames).into_response();
        response.extensions_mut().insert(streamed);
        if request.version() < Version::HTTP_2 {
            response
                .headers_mut()
                .insert(header::CONNECTION, HeaderValue::from_static("keep-alive"));
        }
        response
    }
}

impl MainRoute {
    /// The route of the stream of server-sent events.
    pub(crate) fn sse_route() -> UtoipaMethodRouter<AppState> {
        routes!(sse_events)
    }
}
