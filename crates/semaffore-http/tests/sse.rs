//! The change stream over SSE, through the router: frames, resume, rights and the drain. The rows of semaphore
//! `resume_test.go`, `sse_newest_test.go` and `keys_test.go`.

pub mod common;

use common::app_state;
use semaffore_testhelpers::snapshot_of;
use std::sync::Arc;
use std::time::Duration;

use axum::body::{Body, BodyDataStream};
use axum::extract::Request;
use axum::http::{Method, StatusCode};
use axum::response::Response;
use common::sample_value;
use futures_util::StreamExt as _;
use rstest::rstest;
use semaffore_config::ApiKey;
use semaffore_core::{FlagSetState, Monotonic, Registry, Snapshot};
use semaffore_http::{AppState, Settings, router};
use semaffore_http::{DEFAULT_DRAIN, ListenLimits, serve_any};
use semaffore_http::{SSE_PATH, SseSettings};
use semaffore_stream::hub::{Hub, config_of};
use semaffore_stream::limiter::{Caps, Limiter};
use tower::ServiceExt as _;

const KEY_A: &str = "a";
const KEY_B: &str = "b";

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
        Self::capped(None)
    }

    /// A relay with at most `max` open streams.
    fn capped(max: Option<u64>) -> Self {
        let registry = Arc::new(Registry::default());
        registry.store(snapshot_of(vec![
            set("a", Some(sample_value(KEY_A)), "1"),
            set("b", Some(sample_value(KEY_B)), "1"),
            set("open", None, "1"),
        ]));
        let hub = Arc::new(Hub::default());
        let caps = Caps {
            max,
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
        let state = app_state(registry, settings);
        Self {
            state,
            hub,
            limiter,
        }
    }

    async fn open(&self, key_name: Option<&str>, last_event_id: Option<&str>) -> Response {
        let mut request = Request::get(SSE_PATH);
        if let Some(name) = key_name {
            request = request.header("X-API-Key", sample_value(name));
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
    async fn stream(&self, key_name: Option<&str>) -> BodyDataStream {
        let mut body = self
            .open(key_name, None)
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
    let next = tokio::time::timeout(semaffore_testhelpers::test_timeout(), body.next()).await;
    assert!(next.is_ok(), "no frame and no end");
    let bytes = next.ok()??.ok()?;
    Some(String::from_utf8_lossy(&bytes).into_owned())
}

#[rstest]
#[tokio::test]
async fn a_stream_has_the_headers_and_frames_of_semaphore() {
    let rig = Rig::new();
    let response = rig.open(Some(KEY_A), None).await;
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

    let mut body = rig.stream(Some(KEY_A)).await;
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

/// `GET /stream/v1/sse/flag/change`.
mod get_stream_v1_sse_flag_change {
    use super::{
        Body, KEY_A, KEY_B, Method, Request, Rig, SSE_PATH, Snapshot, StatusCode, frame, router,
        sample_value, set, snapshot_of,
    };
    use futures_util::{FutureExt as _, StreamExt as _};
    use rstest::rstest;
    use tower::ServiceExt as _;

    /// No last id: the id that is served.
    #[rstest]
    #[case::an_old_id(Some("1234".to_owned()), true)]
    #[case::an_over_long_id(Some("f".repeat(129)), true)]
    #[case::the_id_served(None, false)]
    #[tokio::test]
    async fn resume(#[case] last: Option<String>, #[case] behind: bool) {
        let rig = Rig::new();
        let last = last.unwrap_or_else(|| rig.id("a"));
        let response = rig.open(Some(KEY_A), Some(&last)).await;
        let mut body = response.into_body().into_data_stream();
        frame(&mut body).await;
        frame(&mut body).await;
        if behind {
            assert_eq!(frame(&mut body).await, Some(rig.event("a")));
        }
        // the live event that repeats what the client has is not sent: the heartbeat comes next
        rig.publish("a");
        rig.hub.beat();
        assert_eq!(frame(&mut body).await.as_deref(), Some(": heartbeat\n\n"));
    }

    #[rstest]
    #[case::a_revoked_key(Some(KEY_A), "a")]
    #[case::public_flags_withdrawn(None, "open")]
    #[tokio::test]
    async fn access_ended(#[case] caller: Option<&str>, #[case] gone: &str) {
        let rig = Rig::new();
        let mut body = rig.stream(caller).await;
        let previous = rig.state.registry.load();
        let kept = [
            set("a", Some(sample_value(KEY_A)), "1"),
            set("b", Some(sample_value(KEY_B)), "1"),
            set("open", None, "1"),
        ];
        let kept = kept.into_iter().filter(|set| set.name != gone).collect();
        rig.state.registry.store(Snapshot::after(&previous, kept));
        rig.publish("a");
        rig.publish("@public");
        assert_eq!(frame(&mut body).await, None);
        assert_eq!(rig.limiter.open(), 0);
    }

    #[rstest]
    #[case::the_key_is_revoked(false)]
    #[case::the_relay_drains(true)]
    #[tokio::test]
    async fn no_first_frame(#[case] drain: bool) {
        let rig = Rig::new();
        let response = rig.open(Some(KEY_A), Some("1234")).await;
        assert_eq!(response.status(), StatusCode::OK);
        if drain {
            rig.limiter.end_all();
        } else {
            rig.state
                .registry
                .store(snapshot_of(vec![set("b", Some(sample_value(KEY_B)), "2")]));
        }
        let mut body = response.into_body().into_data_stream();
        assert_eq!(frame(&mut body).await, None);
    }

    /// semaphore `StartWriteErrors`: a stream that ends before its first frames are written is counted, one that got them
    /// and a `HEAD` request are not. `asked`: the connection asks for what follows, as it does once what it took has left.
    #[rstest]
    #[case::nothing_taken(Method::GET, 0, false, 1)]
    #[case::the_comment_alone(Method::GET, 1, false, 1)]
    #[case::the_last_first_frame_not_yet_written(Method::GET, 2, false, 1)]
    #[case::comment_and_retry_written(Method::GET, 2, true, 0)]
    #[case::no_body(Method::HEAD, 0, false, 0)]
    #[tokio::test]
    async fn start_failures(
        #[case] method: Method,
        #[case] read: usize,
        #[case] asked: bool,
        #[case] want: u64,
    ) {
        let rig = Rig::new();
        let request = Request::builder()
            .method(method)
            .uri(SSE_PATH)
            .header("X-API-Key", sample_value(KEY_A))
            .body(Body::empty())
            .unwrap_or_default();
        let Ok(response) = router(rig.state.clone()).oneshot(request).await;
        let mut body = response.into_body().into_data_stream();
        for _ in 0..read {
            assert!(frame(&mut body).await.is_some());
        }
        if asked {
            // nothing is published, so the frame that follows is not there yet
            assert!(body.next().now_or_never().is_none());
        }
        drop(body);
        assert_eq!(rig.hub.start_failures(), want);
    }
}

#[rstest]
#[tokio::test]
async fn a_slow_client_gets_the_newest_event_and_the_others_are_counted() {
    let rig = Rig::new();
    let mut body = rig.stream(Some(KEY_A)).await;
    for version in ["2", "3", "4"] {
        let previous = rig.state.registry.load();
        rig.state.registry.store(Snapshot::after(
            &previous,
            vec![set("a", Some(sample_value(KEY_A)), version)],
        ));
        rig.publish("a");
    }
    assert_eq!(frame(&mut body).await, Some(rig.event("a")));
    assert_eq!(rig.hub.stale(), 2);
}

/// semaphore `resume_test`, a configuration that goes back: it is a change like any other, for an open stream and for a
/// client that resumes with the id of the one in between.
#[rstest]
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
            vec![ApiKey::from(sample_value(KEY_A))],
            (flags.expect("flags").0, semaffore_eval::Queries::default()),
            version.to_owned(),
            Arc::default(),
        )];
        rig.state.registry.store(Snapshot::after(&previous, sets));
        rig.publish("a");
    };
    change("1");
    let first = rig.event("a");
    let mut body = rig.stream(Some(KEY_A)).await;
    change("2");
    let between = rig.id("a");
    assert_eq!(frame(&mut body).await, Some(rig.event("a")));
    change("1");
    assert_eq!(rig.event("a"), first);
    assert_eq!(frame(&mut body).await, Some(first.clone()));
    let mut resumed = rig
        .open(Some(KEY_A), Some(&between))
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

#[rstest]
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
#[rstest]
#[tokio::test]
async fn a_stop_does_not_wait_for_a_stream_that_is_not_read() {
    let rig = Rig::new();
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0")
        .await
        .expect("bind");
    let address = listener.local_addr().expect("address");
    let mut limits = ListenLimits::api(true, DEFAULT_DRAIN).with_streams();
    // the write is not to be ended by its limit
    limits.stream_write = Some(Duration::from_secs(3600));
    let served = tokio::spawn(serve_any(
        listener,
        router(rig.state.clone()),
        None,
        limits,
        std::future::pending(),
    ));
    let preamble = ": connected\n\nretry: 2000\n\n";
    let window = preamble.len().saturating_add(1);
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
        .header("X-API-Key", sample_value(KEY_A))
        .body(())
        .expect("request");
    let mut send = send.ready().await.expect("ready");
    let (response, _) = send.send_request(request, true).expect("send");
    let mut held = response.await.expect("head").into_body();
    let mut idle = rig.stream(Some(KEY_A)).await;
    rig.publish("a");
    let event = rig.event("a");
    let mut read = Vec::new();
    while read.len() < window {
        let next = tokio::time::timeout(semaffore_testhelpers::test_timeout(), held.data())
            .await
            .expect("due");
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
    while let Some(next) = tokio::time::timeout(semaffore_testhelpers::test_timeout(), held.data())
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

/// An HTTP/2 connection whose client takes `window` bytes of each stream, and no more until it says so.
async fn h2_client(
    socket: std::io::Result<tokio::net::TcpStream>,
    window: u32,
) -> Result<h2::client::SendRequest<axum::body::Bytes>, Box<dyn std::error::Error>> {
    let socket = socket?;
    let (send, connection) = h2::client::Builder::new()
        .initial_window_size(window)
        .handshake::<_, axum::body::Bytes>(socket)
        .await?;
    tokio::spawn(connection);
    Ok(send.ready().await?)
}

/// On a listener with streams the write limit still resets an ordinary answer whose client opens no send window, and
/// not a change stream. Real time with a short limit: the paused clock jumps over socket reads.
#[rstest]
#[tokio::test]
async fn with_streams_the_write_limit_resets_an_ordinary_answer_and_not_a_change_stream() {
    let rig = Rig::new();
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0")
        .await
        .expect("bind");
    let address = listener.local_addr().expect("address");
    let write = Duration::from_secs(2);
    let mut limits = ListenLimits::api(true, DEFAULT_DRAIN).with_streams();
    limits.write = Some(write);
    let served = tokio::spawn(serve_any(
        listener,
        router(rig.state.clone()),
        None,
        limits,
        std::future::pending(),
    ));
    // one byte of the preamble, so the stream waits for its window from its first frame on
    let request = Request::get(format!("http://x{SSE_PATH}"))
        .header("X-API-Key", sample_value(KEY_A))
        .body(())
        .expect("request");
    let (response, _) = h2_client(tokio::net::TcpStream::connect(address).await, 1)
        .await
        .expect("connection")
        .send_request(request, true)
        .expect("send");
    let mut stream = response.await.expect("head").into_body();
    // asked after the stream, so its limit ends after that of the stream
    let began = tokio::time::Instant::now();
    let request = Request::get("http://x/health").body(()).expect("request");
    let (response, _) = h2_client(tokio::net::TcpStream::connect(address).await, 0)
        .await
        .expect("connection")
        .send_request(request, true)
        .expect("send");
    let mut ordinary = response.await.expect("head").into_body();
    let cut = tokio::time::timeout(semaffore_testhelpers::test_timeout(), ordinary.data())
        .await
        .expect("an end");
    let reason = cut.and_then(Result::err).and_then(|error| error.reason());
    assert_eq!(reason, Some(h2::Reason::CANCEL));
    assert!(began.elapsed() >= write, "{:?}", began.elapsed());

    rig.publish("a");
    let want = format!(": connected\n\nretry: 2000\n\n{}", rig.event("a"));
    let mut read = Vec::new();
    while read.len() < want.len() {
        let next = tokio::time::timeout(semaffore_testhelpers::test_timeout(), stream.data())
            .await
            .expect("due");
        let bytes = next.expect("a frame").expect("no reset");
        stream
            .flow_control()
            .release_capacity(bytes.len())
            .expect("release");
        read.extend_from_slice(&bytes);
    }
    assert_eq!(String::from_utf8(read).expect("text"), want);
    served.abort();
}

#[rstest]
#[tokio::test]
async fn no_key_of_a_flag_set_and_no_setting_give_no_stream() {
    let rig = Rig::new();
    let previous = rig.state.registry.load();
    let keyed = vec![set("a", Some(sample_value(KEY_A)), "1")];
    rig.state.registry.store(Snapshot::after(&previous, keyed));
    assert_eq!(
        rig.open(None, None).await.status(),
        StatusCode::UNAUTHORIZED
    );
    let wrong = rig.open(Some(KEY_B), None).await;
    assert_eq!(wrong.status(), StatusCode::UNAUTHORIZED);

    let mut off = Rig::new();
    off.state.settings = Arc::new(Settings::default());
    let answer = off.open(Some(KEY_A), None).await;
    assert_eq!(answer.status(), StatusCode::NOT_FOUND);
}

#[rstest]
#[tokio::test]
async fn a_caller_without_a_key_is_told_of_the_public_flags_alone() {
    let rig = Rig::new();
    let mut body = rig.stream(None).await;
    rig.publish("a");
    rig.publish("@public");
    assert_eq!(frame(&mut body).await, Some(rig.event("@public")));
}

/// semaphore `sse_window_test.go`: a change that lands after the answer began and before anything was read.
#[rstest]
#[tokio::test]
async fn a_change_between_the_connect_and_the_first_write_is_sent_once() {
    let rig = Rig::new();
    let response = rig.open(Some(KEY_A), None).await;
    rig.publish("a");
    let mut body = response.into_body().into_data_stream();
    frame(&mut body).await;
    frame(&mut body).await;
    assert_eq!(frame(&mut body).await, Some(rig.event("a")));
    rig.hub.beat();
    assert_eq!(frame(&mut body).await.as_deref(), Some(": heartbeat\n\n"));
}

/// semaphore `keys_test.go`: a rotation with an overlap disconnects only the holders of the key that left.
#[rstest]
#[tokio::test]
async fn a_rotation_ends_the_streams_of_the_removed_key_alone() {
    let rig = Rig::new();
    let both = FlagSetState::shared(
        "a".to_owned(),
        vec![
            ApiKey::from(sample_value(KEY_A)),
            ApiKey::from(sample_value(KEY_B)),
        ],
        Default::default(),
        "1".to_owned(),
        Arc::default(),
    );
    let previous = rig.state.registry.load();
    rig.state
        .registry
        .store(Snapshot::after(&previous, vec![both]));
    let mut old = rig.stream(Some(KEY_A)).await;
    let mut new = rig.stream(Some(KEY_B)).await;
    let previous = rig.state.registry.load();
    let rotated = vec![set("a", Some(sample_value(KEY_B)), "1")];
    rig.state
        .registry
        .store(Snapshot::after(&previous, rotated));
    assert_eq!(frame(&mut old).await, None);
    rig.publish("a");
    assert_eq!(frame(&mut new).await, Some(rig.event("a")));
}

#[rstest]
#[tokio::test]
async fn an_open_stream_keeps_no_flag_set_state_and_so_no_key() {
    let rig = Rig::new();
    let held = rig.state.registry.load().resolve(&sample_value(KEY_A));
    let old = Arc::downgrade(&held.expect("served"));
    let mut body = rig.stream(Some(KEY_A)).await;
    assert!(old.upgrade().is_some(), "served");
    rig.state
        .registry
        .store(snapshot_of(vec![set("a", Some(sample_value(KEY_A)), "2")]));
    assert!(
        old.upgrade().is_none(),
        "the stream holds the replaced flag set"
    );
    rig.publish("a");
    assert_eq!(frame(&mut body).await, Some(rig.event("a")));
}

#[rstest]
#[tokio::test]
async fn nothing_of_one_flag_set_reaches_the_stream_of_another() {
    let rig = Rig::new();
    let mut a = rig.stream(Some(KEY_A)).await;
    let mut b = rig.stream(Some(KEY_B)).await;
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

/// A change stream whose client grants no send window is never polled again: it is reset and gives its slot back all the
/// same when its key is revoked, or when the relay stops. `want`: what the next client gets, at a cap of one stream.
#[rstest]
#[case::the_key_is_revoked(false, StatusCode::OK)]
#[case::the_relay_stops(true, StatusCode::SERVICE_UNAVAILABLE)]
#[tokio::test]
async fn a_stream_with_no_send_window_gives_its_slot_back(
    #[case] stop: bool,
    #[case] want: StatusCode,
) {
    let rig = Rig::capped(Some(1));
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0")
        .await
        .expect("bind");
    let address = listener.local_addr().expect("address");
    let served = tokio::spawn(serve_any(
        listener,
        router(rig.state.clone()),
        None,
        ListenLimits::api(true, DEFAULT_DRAIN).with_streams(),
        std::future::pending(),
    ));
    let request = Request::get(format!("http://x{SSE_PATH}"))
        .header("X-API-Key", sample_value(KEY_A))
        .body(())
        .expect("request");
    let (response, _) = h2_client(tokio::net::TcpStream::connect(address).await, 0)
        .await
        .expect("connection")
        .send_request(request, true)
        .expect("send");
    let mut held = response.await.expect("head").into_body();
    assert_eq!(rig.limiter.open(), 1);
    assert_eq!(
        rig.open(Some(KEY_B), None).await.status(),
        StatusCode::SERVICE_UNAVAILABLE,
        "the cap is taken"
    );

    if stop {
        rig.limiter.end_all();
    } else {
        rig.state
            .registry
            .store(snapshot_of(vec![set("b", Some(sample_value(KEY_B)), "2")]));
    }
    let timeout = semaffore_testhelpers::test_timeout();
    tokio::time::timeout(timeout, rig.limiter.all_closed())
        .await
        .expect("the slot is given back");
    let stats = rig.limiter.stats();
    assert_eq!((stats.open.sse, stats.keys), (0, 0));
    let next = tokio::time::timeout(timeout, held.data())
        .await
        .expect("an end");
    let reason = next.and_then(Result::err).and_then(|error| error.reason());
    assert_eq!(reason, Some(h2::Reason::CANCEL));
    assert_eq!(rig.open(Some(KEY_B), None).await.status(), want);
    served.abort();
}
