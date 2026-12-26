//! The change stream over SSE, through the router: frames, resume, rights and the drain. The rows of semaphore
//! `resume_test.go`, `sse_newest_test.go` and `keys_test.go`.

use std::convert::Infallible;
use std::io::Read as _;
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering};
use std::task::Poll;
use std::time::Duration;

use axum::Router;
use axum::body::{Body, BodyDataStream};
use axum::extract::Request;
use axum::http::{Method, StatusCode};
use axum::response::Response;
use axum::routing::get;
use base64::Engine as _;
use base64::engine::general_purpose::STANDARD;
use futures_util::FutureExt as _;
use futures_util::StreamExt as _;
use semaffore_config::ApiKey;
use semaffore_core::{FlagSetState, Monotonic, Registry, Snapshot, Status};
use semaffore_http::{AppState, Settings, route_template, router};
use semaffore_http::{CutWrite, DEFAULT_DRAIN, ListenLimits, WS_PATH, serve_any};
use semaffore_http::{SSE_PATH, SseSettings, Streamed};
use semaffore_stream::hub::{Hub, config_of};
use semaffore_stream::limiter::{Caps, Limiter};
use semaffore_testhelpers::FixedClock;
use tokio::io::{AsyncReadExt as _, AsyncWriteExt as _};
use tokio::net::TcpSocket;
use tokio::sync::Notify;
use tower::ServiceExt as _;

const KEY_A_B64: &str = "c3RyZWFtLWtleS1h";
const KEY_B_B64: &str = "c3RyZWFtLWtleS1i";

/// The bound of a wait for a frame that is due.
const DUE: Duration = Duration::from_secs(60);

fn key(b64: &str) -> String {
    String::from_utf8(STANDARD.decode(b64).unwrap_or_default()).unwrap_or_default()
}

fn set(name: &str, key: Option<String>, version: &str) -> FlagSetState {
    FlagSetState::shared(
        name.to_owned(),
        key.into_iter().map(ApiKey::from).collect(),
        Default::default(),
        version.to_owned(),
        Arc::default(),
    )
}

struct Rig {
    state: AppState,
    hub: Arc<Hub>,
    limiter: Arc<Limiter>,
}

impl Rig {
    fn new() -> Self {
        let registry = Arc::new(Registry::new());
        registry.store(Snapshot::new(vec![
            set("a", Some(key(KEY_A_B64)), "1"),
            set("b", Some(key(KEY_B_B64)), "1"),
            set("open", None, "1"),
        ]));
        let hub = Arc::new(Hub::default());
        let caps = Caps {
            reconnect_min: Duration::from_secs(2),
            reconnect_max: Duration::from_secs(2),
            ..Caps::default()
        };
        let limiter = Arc::new(Limiter::new(
            caps,
            Arc::new(Monotonic::start()),
            Box::new(|| 0.0),
        ));
        let settings = Settings {
            streams: Some(Arc::clone(&limiter)),
            sse: Some(SseSettings {
                hub: Arc::clone(&hub),
                debug: false,
            }),
            ..Settings::default()
        };
        let state = AppState {
            registry,
            status: Arc::new(Status::new()),
            clock: Arc::new(FixedClock::epoch()),
            settings: Arc::new(settings),
        };
        Self {
            state,
            hub,
            limiter,
        }
    }

    async fn open(&self, key_b64: Option<&str>, last_event_id: Option<&str>) -> Response {
        let mut request = Request::get(SSE_PATH);
        if let Some(b64) = key_b64 {
            request = request.header("X-API-Key", key(b64));
        }
        if let Some(id) = last_event_id {
            request = request.header("Last-Event-ID", id);
        }
        let request = request.body(Body::empty()).unwrap_or_default();
        match router(self.state.clone()).oneshot(request).await {
            Ok(response) => response,
            Err(never) => match never {},
        }
    }

    /// A stream past its preamble.
    async fn stream(&self, key_b64: Option<&str>) -> BodyDataStream {
        let mut body = self
            .open(key_b64, None)
            .await
            .into_body()
            .into_data_stream();
        assert_eq!(frame(&mut body).await.as_deref(), Some(": connected\n\n"));
        assert_eq!(frame(&mut body).await.as_deref(), Some("retry: 2000\n\n"));
        body
    }

    fn id(&self, name: &str) -> String {
        config_of(
            &self.state.registry.load(),
            name,
            jiff::Timestamp::UNIX_EPOCH,
        )
        .map_or_default(|config| config.id())
    }

    fn publish(&self, name: &str) {
        let snapshot = self.state.registry.load();
        if let Some(config) = config_of(&snapshot, name, jiff::Timestamp::UNIX_EPOCH) {
            self.hub.publish(name, &config);
        }
    }

    fn event(&self, name: &str) -> String {
        let id = self.id(name);
        format!(
            "id: {id}\ndata: {{\"type\":\"refetchEvaluation\",\"etag\":\"{id}\"}}\nevent: message\n\n"
        )
    }
}

/// The next frame; none at the end of the stream.
async fn frame(body: &mut BodyDataStream) -> Option<String> {
    let next = tokio::time::timeout(DUE, body.next()).await;
    assert!(next.is_ok(), "no frame and no end");
    let bytes = next.ok()??.ok()?;
    Some(String::from_utf8_lossy(&bytes).into_owned())
}

#[tokio::test]
async fn a_stream_has_the_headers_and_frames_of_semaphore() {
    let rig = Rig::new();
    let response = rig.open(Some(KEY_A_B64), None).await;
    assert_eq!(response.status(), StatusCode::OK);
    let header = |name: &str| {
        response
            .headers()
            .get(name)
            .and_then(|value| value.to_str().ok())
            .map(str::to_owned)
    };
    let headers = ["content-type", "cache-control", "connection"].map(header);
    assert_eq!(
        headers.map(Option::unwrap_or_default),
        [
            "text/event-stream",
            "private, no-store, no-cache",
            "keep-alive"
        ]
    );

    let mut body = rig.stream(Some(KEY_A_B64)).await;
    assert_eq!(rig.limiter.open(), 2);
    // the event of the other flag set is not for this stream: the next frame is the own one
    rig.publish("b");
    rig.publish("a");
    assert_eq!(frame(&mut body).await, Some(rig.event("a")));
    rig.hub.beat();
    assert_eq!(frame(&mut body).await.as_deref(), Some(": heartbeat\n\n"));
    drop(body);
    drop(response);
    assert_eq!((rig.limiter.open(), rig.hub.clients()), (0, 0));
}

#[tokio::test]
async fn a_client_that_resumes_behind_is_caught_up_once() {
    let rig = Rig::new();
    let current = rig.id("a");
    let long = "f".repeat(129);
    for (name, last, behind) in [
        ("an old id", "1234", true),
        ("an over-long id", long.as_str(), true),
        ("the id served", current.as_str(), false),
    ] {
        let response = rig.open(Some(KEY_A_B64), Some(last)).await;
        let mut body = response.into_body().into_data_stream();
        frame(&mut body).await;
        frame(&mut body).await;
        if behind {
            assert_eq!(frame(&mut body).await, Some(rig.event("a")), "{name}");
        }
        // the live event that repeats what the client has is not sent: the heartbeat comes next
        rig.publish("a");
        rig.hub.beat();
        assert_eq!(
            frame(&mut body).await.as_deref(),
            Some(": heartbeat\n\n"),
            "{name}"
        );
    }
}

#[tokio::test]
async fn a_slow_client_gets_the_newest_event_and_the_others_are_counted() {
    let rig = Rig::new();
    let mut body = rig.stream(Some(KEY_A_B64)).await;
    for version in ["2", "3", "4"] {
        let previous = rig.state.registry.load();
        rig.state.registry.store(Snapshot::after(
            &previous,
            vec![set("a", Some(key(KEY_A_B64)), version)],
        ));
        rig.publish("a");
    }
    assert_eq!(frame(&mut body).await, Some(rig.event("a")));
    assert_eq!(rig.hub.stale(), 2);
}

#[tokio::test]
async fn a_stream_ends_when_its_access_does_and_gets_nothing_published_since() {
    for (name, caller, gone) in [
        ("a revoked key", Some(KEY_A_B64), "a"),
        ("public flags withdrawn", None, "open"),
    ] {
        let rig = Rig::new();
        let mut body = rig.stream(caller).await;
        let previous = rig.state.registry.load();
        let kept = [
            set("a", Some(key(KEY_A_B64)), "1"),
            set("b", Some(key(KEY_B_B64)), "1"),
            set("open", None, "1"),
        ];
        let kept = kept.into_iter().filter(|set| set.name != gone).collect();
        rig.state.registry.store(Snapshot::after(&previous, kept));
        rig.publish("a");
        rig.publish("@public");
        assert_eq!(frame(&mut body).await, None, "{name}");
        assert_eq!(rig.limiter.open(), 0, "{name}");
    }
}

/// What cuts a write that the client holds back resolves with the access of the caller, not with another change.
#[tokio::test]
async fn a_stream_hands_the_listener_a_cut_that_resolves_when_its_key_is_revoked() {
    let rig = Rig::new();
    let response = rig.open(Some(KEY_A_B64), None).await;
    let cut = response
        .extensions()
        .get::<CutWrite>()
        .map(CutWrite::signal);
    let mut cut = cut.expect("a stream has a cut");
    let previous = rig.state.registry.load();
    let same = vec![
        set("a", Some(key(KEY_A_B64)), "2"),
        set("b", Some(key(KEY_B_B64)), "1"),
    ];
    rig.state.registry.store(Snapshot::after(&previous, same));
    assert!((&mut cut).now_or_never().is_none());
    let previous = rig.state.registry.load();
    let revoked = vec![set("b", Some(key(KEY_B_B64)), "1")];
    rig.state
        .registry
        .store(Snapshot::after(&previous, revoked));
    assert!(cut.now_or_never().is_some());
}

/// semaphore `resume_test`, a configuration that goes back: it is a change like any other, for an open stream and for a
/// client that resumes with the id of the one in between.
#[tokio::test]
async fn a_configuration_that_goes_back_is_told_again() {
    let rig = Rig::new();
    let change = |version: &str| {
        let previous = rig.state.registry.load();
        let flags = semaffore_testhelpers::flags(&format!(
            "f:\n  variations: {{a: {version}}}\n  defaultRule: {{variation: a}}\n"
        ));
        let sets = vec![semaffore_testhelpers::flag_set(
            "a".to_owned(),
            vec![ApiKey::from(key(KEY_A_B64))],
            (flags.expect("flags").0, semaffore_eval::Queries::default()),
            version.to_owned(),
            Arc::default(),
        )];
        rig.state.registry.store(Snapshot::after(&previous, sets));
        rig.publish("a");
    };
    change("1");
    let first = rig.event("a");
    let mut body = rig.stream(Some(KEY_A_B64)).await;
    change("2");
    let between = rig.id("a");
    assert_eq!(frame(&mut body).await, Some(rig.event("a")));
    change("1");
    assert_eq!(rig.event("a"), first);
    assert_eq!(frame(&mut body).await, Some(first.clone()));
    let mut resumed = rig
        .open(Some(KEY_A_B64), Some(&between))
        .await
        .into_body()
        .into_data_stream();
    assert_eq!(
        frame(&mut resumed).await.as_deref(),
        Some(": connected\n\n")
    );
    assert_eq!(
        frame(&mut resumed).await.as_deref(),
        Some("retry: 2000\n\n")
    );
    assert_eq!(frame(&mut resumed).await, Some(first));
}

/// A client that takes nothing is closed at the write limit and gives its place back. Its window is empty from the
/// start, so the first frame waits; the clock is the mock clock of the runtime.
#[tokio::test(start_paused = true)]
async fn a_client_that_reads_nothing_is_closed_at_the_write_limit() {
    let rig = Rig::new();
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0")
        .await
        .expect("bind");
    let address = listener.local_addr().expect("address");
    let limits = ListenLimits::api(true, DEFAULT_DRAIN).with_streams();
    let served = tokio::spawn(serve_any(
        listener,
        router(rig.state.clone()),
        None,
        limits,
        std::future::pending(),
    ));
    let socket = tokio::net::TcpStream::connect(address)
        .await
        .expect("connect");
    let (send, connection) = h2::client::Builder::new()
        .initial_window_size(0)
        .handshake::<_, axum::body::Bytes>(socket)
        .await
        .expect("handshake");
    tokio::spawn(connection);
    let request = Request::get(format!("http://x{SSE_PATH}"))
        .header("X-API-Key", key(KEY_A_B64))
        .body(())
        .expect("request");
    let mut send = send.ready().await.expect("ready");
    let (response, _) = send.send_request(request, true).expect("send");
    let response = response.await.expect("head");
    assert_eq!(response.status(), 200);
    assert_eq!(rig.limiter.open(), 1);
    let mut body = response.into_body();
    let reset = body.data().await.expect("an end").expect_err("a reset");
    assert!(reset.is_reset(), "{reset}");
    assert_eq!(rig.limiter.open(), 0);
    served.abort();
}

#[tokio::test]
async fn the_drain_ends_a_stream_and_refuses_a_new_one() {
    let rig = Rig::new();
    let mut body = rig.stream(None).await;
    rig.limiter.end_all();
    assert_eq!(frame(&mut body).await, None);
    let refused = rig.open(None, None).await;
    assert_eq!(refused.status(), StatusCode::SERVICE_UNAVAILABLE);
}

/// semaphore `TestSSEServiceCloseDuringAHeldWriteDoesNotWait`: a stop does not wait for a client that takes nothing.
/// The idle stream ends at once; the held one keeps its place until its write ends, and ends then. The window of the
/// held client takes the preamble and one byte of the event, and it gives nothing back: once that byte is in, the write
/// of the event is pending.
#[tokio::test]
async fn a_stop_does_not_wait_for_a_stream_that_is_not_read() {
    let rig = Rig::new();
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0")
        .await
        .expect("bind");
    let address = listener.local_addr().expect("address");
    let mut limits = ListenLimits::api(true, DEFAULT_DRAIN).with_streams();
    // the write is not to be ended by its limit
    limits.stream_write = Some(DUE * 60);
    let served = tokio::spawn(serve_any(
        listener,
        router(rig.state.clone()),
        None,
        limits,
        std::future::pending(),
    ));
    let preamble = ": connected\n\nretry: 2000\n\n";
    let window = preamble.len() + 1;
    let socket = tokio::net::TcpStream::connect(address)
        .await
        .expect("connect");
    let (send, connection) = h2::client::Builder::new()
        .initial_window_size(u32::try_from(window).expect("window"))
        .handshake::<_, axum::body::Bytes>(socket)
        .await
        .expect("handshake");
    tokio::spawn(connection);
    let request = Request::get(format!("http://x{SSE_PATH}"))
        .header("X-API-Key", key(KEY_A_B64))
        .body(())
        .expect("request");
    let mut send = send.ready().await.expect("ready");
    let (response, _) = send.send_request(request, true).expect("send");
    let mut held = response.await.expect("head").into_body();
    let mut idle = rig.stream(Some(KEY_A_B64)).await;
    rig.publish("a");
    let event = rig.event("a");
    let mut read = Vec::new();
    while read.len() < window {
        let next = tokio::time::timeout(DUE, held.data()).await.expect("due");
        read.extend_from_slice(&next.expect("a frame").expect("no reset"));
    }
    let whole = format!("{preamble}{event}").into_bytes();
    assert_eq!(read.len(), window);
    assert!(whole.starts_with(&read), "the event has begun");
    assert_eq!(frame(&mut idle).await, Some(event.clone()));

    rig.limiter.end_all();
    assert_eq!(frame(&mut idle).await, None);
    drop(idle);
    assert_eq!(rig.limiter.open(), 1, "the held one");

    held.flow_control()
        .release_capacity(window)
        .expect("release");
    while let Some(next) = tokio::time::timeout(DUE, held.data())
        .await
        .expect("an end")
    {
        let bytes = next.expect("no reset");
        held.flow_control()
            .release_capacity(bytes.len())
            .expect("release");
        read.extend_from_slice(&bytes);
    }
    assert_eq!(read, whole);
    assert_eq!(rig.limiter.open(), 0);
    served.abort();
}

#[tokio::test]
async fn no_key_of_a_flag_set_and_no_setting_give_no_stream() {
    let rig = Rig::new();
    let previous = rig.state.registry.load();
    let keyed = vec![set("a", Some(key(KEY_A_B64)), "1")];
    rig.state.registry.store(Snapshot::after(&previous, keyed));
    assert_eq!(
        rig.open(None, None).await.status(),
        StatusCode::UNAUTHORIZED
    );
    let wrong = rig.open(Some(KEY_B_B64), None).await;
    assert_eq!(wrong.status(), StatusCode::UNAUTHORIZED);

    let mut off = Rig::new();
    off.state.settings = Arc::new(Settings::default());
    let answer = off.open(Some(KEY_A_B64), None).await;
    assert_eq!(answer.status(), StatusCode::NOT_FOUND);
}

#[tokio::test]
async fn a_caller_without_a_key_is_told_of_the_public_flags_alone() {
    let rig = Rig::new();
    let mut body = rig.stream(None).await;
    rig.publish("a");
    rig.publish("@public");
    assert_eq!(frame(&mut body).await, Some(rig.event("@public")));
}

/// semaphore `sse_window_test.go`: a change that lands after the answer began and before anything was read.
#[tokio::test]
async fn a_change_between_the_connect_and_the_first_write_is_sent_once() {
    let rig = Rig::new();
    let response = rig.open(Some(KEY_A_B64), None).await;
    rig.publish("a");
    let mut body = response.into_body().into_data_stream();
    frame(&mut body).await;
    frame(&mut body).await;
    assert_eq!(frame(&mut body).await, Some(rig.event("a")));
    rig.hub.beat();
    assert_eq!(frame(&mut body).await.as_deref(), Some(": heartbeat\n\n"));
}

/// semaphore `keys_test.go`: a rotation with an overlap disconnects only the holders of the key that left.
#[tokio::test]
async fn a_rotation_ends_the_streams_of_the_removed_key_alone() {
    let rig = Rig::new();
    let both = FlagSetState::shared(
        "a".to_owned(),
        vec![ApiKey::from(key(KEY_A_B64)), ApiKey::from(key(KEY_B_B64))],
        Default::default(),
        "1".to_owned(),
        Arc::default(),
    );
    let previous = rig.state.registry.load();
    rig.state
        .registry
        .store(Snapshot::after(&previous, vec![both]));
    let mut old = rig.stream(Some(KEY_A_B64)).await;
    let mut new = rig.stream(Some(KEY_B_B64)).await;
    let previous = rig.state.registry.load();
    let rotated = vec![set("a", Some(key(KEY_B_B64)), "1")];
    rig.state
        .registry
        .store(Snapshot::after(&previous, rotated));
    assert_eq!(frame(&mut old).await, None);
    rig.publish("a");
    assert_eq!(frame(&mut new).await, Some(rig.event("a")));
}

#[tokio::test]
async fn a_stream_gets_no_first_frame_once_its_access_or_the_relay_ended() {
    for (name, drain) in [("the key is revoked", false), ("the relay drains", true)] {
        let rig = Rig::new();
        let response = rig.open(Some(KEY_A_B64), Some("1234")).await;
        assert_eq!(response.status(), StatusCode::OK, "{name}");
        if drain {
            rig.limiter.end_all();
        } else {
            rig.state
                .registry
                .store(Snapshot::new(vec![set("b", Some(key(KEY_B_B64)), "2")]));
        }
        let mut body = response.into_body().into_data_stream();
        assert_eq!(frame(&mut body).await, None, "{name}");
    }
}

#[tokio::test]
async fn an_open_stream_keeps_no_flag_set_state_and_so_no_key() {
    let rig = Rig::new();
    let held = rig.state.registry.load().resolve(&key(KEY_A_B64));
    let old = Arc::downgrade(&held.expect("served"));
    let mut body = rig.stream(Some(KEY_A_B64)).await;
    assert!(old.upgrade().is_some(), "served");
    rig.state
        .registry
        .store(Snapshot::new(vec![set("a", Some(key(KEY_A_B64)), "2")]));
    assert!(
        old.upgrade().is_none(),
        "the stream holds the replaced flag set"
    );
    rig.publish("a");
    assert_eq!(frame(&mut body).await, Some(rig.event("a")));
}

#[tokio::test]
async fn nothing_of_one_flag_set_reaches_the_stream_of_another() {
    let rig = Rig::new();
    let mut a = rig.stream(Some(KEY_A_B64)).await;
    let mut b = rig.stream(Some(KEY_B_B64)).await;
    let mut anonymous = rig.stream(None).await;
    rig.publish("a");
    rig.hub.beat();
    assert_eq!(frame(&mut a).await, Some(rig.event("a")));
    for (name, body) in [("another key", &mut b), ("no key", &mut anonymous)] {
        assert_eq!(
            frame(body).await.as_deref(),
            Some(": heartbeat\n\n"),
            "{name}"
        );
    }
}

#[test]
fn the_stream_paths_have_their_route_templates() {
    for path in [SSE_PATH, WS_PATH] {
        for method in [Method::GET, Method::HEAD] {
            assert_eq!(route_template(&method, path), Some(path), "{method} {path}");
        }
        assert_eq!(route_template(&Method::POST, path), None, "{path}");
    }
}

/// semaphore `StartWriteErrors`: a stream that ends before its first frames are written is counted, one that got them
/// and a `HEAD` request are not.
#[tokio::test]
async fn a_stream_that_ends_before_its_first_frames_is_counted() {
    struct Case {
        name: &'static str,
        method: Method,
        read: usize,
        /// The connection asks for what follows, as it does once what it took has left.
        asked: bool,
        want: u64,
    }
    for case in [
        Case {
            name: "nothing taken",
            method: Method::GET,
            read: 0,
            asked: false,
            want: 1,
        },
        Case {
            name: "the comment alone",
            method: Method::GET,
            read: 1,
            asked: false,
            want: 1,
        },
        Case {
            name: "the last first frame not yet written",
            method: Method::GET,
            read: 2,
            asked: false,
            want: 1,
        },
        Case {
            name: "comment and retry written",
            method: Method::GET,
            read: 2,
            asked: true,
            want: 0,
        },
        Case {
            name: "no body",
            method: Method::HEAD,
            read: 0,
            asked: false,
            want: 0,
        },
    ] {
        let rig = Rig::new();
        let request = Request::builder()
            .method(case.method)
            .uri(SSE_PATH)
            .header("X-API-Key", key(KEY_A_B64))
            .body(Body::empty())
            .unwrap_or_default();
        let Ok(response) = router(rig.state.clone()).oneshot(request).await;
        let mut body = response.into_body().into_data_stream();
        for _ in 0..case.read {
            assert!(frame(&mut body).await.is_some(), "{}", case.name);
        }
        if case.asked {
            // nothing is published, so the frame that follows is not there yet
            assert!(body.next().now_or_never().is_none(), "{}", case.name);
        }
        drop(body);
        assert_eq!(rig.hub.start_failures(), case.want, "{}", case.name);
    }
}

/// A write that waits is not taken up again once access has ended: the frame the server library holds does not leave
/// when the client makes room, as with the write deadline in the past of semaphore. The signal of the cut wakes nobody,
/// so only the writable socket brings the connection back, as when both happen at once. The buffers are small, and
/// each frame ends in the one `!` of it.
#[tokio::test]
async fn a_waiting_frame_does_not_leave_when_the_socket_frees_after_access_ended() {
    let pulled = Arc::new(AtomicUsize::new(0));
    let revoked = Arc::new(AtomicBool::new(false));
    let waiting = Arc::new(Notify::new());
    let route = {
        let (pulled, revoked, waiting) = (
            Arc::clone(&pulled),
            Arc::clone(&revoked),
            Arc::clone(&waiting),
        );
        get(move || {
            let pulled = Arc::clone(&pulled);
            let (revoked, waiting) = (Arc::clone(&revoked), Arc::clone(&waiting));
            async move {
                let frames = futures_util::stream::repeat_with(move || {
                    pulled.fetch_add(1, Ordering::SeqCst);
                    Ok::<_, Infallible>(format!("{}!", "x".repeat(1023)))
                });
                let cut = CutWrite::new(move || {
                    let (revoked, waiting) = (Arc::clone(&revoked), Arc::clone(&waiting));
                    std::future::poll_fn(move |_| {
                        if revoked.load(Ordering::SeqCst) {
                            return Poll::Ready(());
                        }
                        waiting.notify_one();
                        Poll::Pending
                    })
                });
                let mut response = Response::new(Body::from_stream(frames));
                response.extensions_mut().insert(Streamed);
                response.extensions_mut().insert(cut);
                response
            }
        })
    };
    let socket = TcpSocket::new_v4().expect("socket");
    socket.set_send_buffer_size(4096).expect("send buffer");
    socket
        .bind("127.0.0.1:0".parse().expect("address"))
        .expect("bind");
    let listener = socket.listen(1).expect("listen");
    let address = listener.local_addr().expect("address");
    let mut limits = ListenLimits::api(true, DEFAULT_DRAIN).with_streams();
    // the write is not to be ended by its limit
    limits.stream_write = Some(DUE * 60);
    let served = tokio::spawn(serve_any(
        listener,
        Router::new().route("/", route),
        None,
        limits,
        std::future::pending(),
    ));
    let socket = TcpSocket::new_v4().expect("socket");
    socket.set_recv_buffer_size(4096).expect("receive buffer");
    let mut client = socket.connect(address).await.expect("connect");
    client
        .write_all(b"GET / HTTP/1.1\r\nHost: x\r\n\r\n")
        .await
        .expect("request");
    tokio::time::timeout(DUE, waiting.notified())
        .await
        .expect("a write that waits");
    let handed = pulled.load(Ordering::SeqCst);
    revoked.store(true, Ordering::SeqCst);

    // room is made while the server cannot run
    let mut client = client.into_std().expect("std");
    let mut read = Vec::new();
    let mut chunk = [0; 4096];
    while let Ok(n @ 1..) = client.read(&mut chunk) {
        read.extend_from_slice(chunk.get(..n).unwrap_or_default());
    }
    let mut client = tokio::net::TcpStream::from_std(client).expect("tokio");
    // the end may be a reset
    while let Ok(n @ 1..) = tokio::time::timeout(DUE, client.read(&mut chunk))
        .await
        .expect("an end")
    {
        read.extend_from_slice(chunk.get(..n).unwrap_or_default());
    }
    let whole = String::from_utf8_lossy(&read).matches('!').count();
    assert!(whole < handed, "{whole} frames of {handed} arrived");
    served.abort();
}
