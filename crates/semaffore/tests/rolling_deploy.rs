//! A rolling deploy behind a load balancer: the relay process under keep-alive and new-connection load gets SIGTERM
//! with a drain delay. The load acts as the balancer does: it goes on while `/readyz` turns not-ready, sends
//! [`AFTER`] more requests each, and stops. No request may fail, the requests in flight when the listener closes are
//! answered, and every connection, long-lived or short, ends without an error.

#![cfg(test)]

use std::convert::Infallible;
use std::path::PathBuf;
use std::process::Stdio;
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering};
use std::time::Duration;

use bytes::Bytes;
use futures_util::future::{BoxFuture, FutureExt};
use http_body_util::combinators::BoxBody;
use http_body_util::{BodyExt as _, Full, StreamBody};
use hyper::body::Frame;
use hyper::{Request, Response, StatusCode, header};
use hyper_util::rt::{TokioExecutor, TokioIo};
use semaffore_testhelpers::{free_port, scaled, signal_target, wait_until};
use tokio::net::TcpStream;
use tokio::process::{Child, Command};
use tokio::sync::oneshot;
use tokio::task::{JoinHandle, JoinSet};

/// The bound of every wait, before the factor of a sanitized build (`SEMAFFORE_TEST_SLOW`) is applied.
const BOUND: Duration = Duration::from_secs(20);
/// Long enough for [`AFTER`] requests of every worker, which take milliseconds.
const DRAIN: Duration = Duration::from_secs(4);
/// The most a drain delay is scaled to: the request held across it must end within the read limit of the relay (30 s),
/// which does not scale.
const DRAIN_CEILING: Duration = Duration::from_secs(20);
/// The drain delay of a connection that asks only after it: never scaled, far inside the 5 s a stop gives it and the
/// 10 s header limit.
const UNASKED_DRAIN: Duration = Duration::from_secs(1);

/// The drain delay of a relay under load.
fn load_drain() -> Duration {
    scaled(DRAIN).min(DRAIN_CEILING)
}
/// The requests each worker still sends after it learnt that the relay is not ready.
const AFTER: usize = 25;
const WORKERS: usize = 4;
const SET: &str = "f:\n  variations: {a: 1, b: 2}\n  defaultRule: {variation: a}\n";
const EVALUATE: &str = "/ofrep/v1/evaluate/flags/f";
const CONTEXT: &[u8] = br#"{"context":{"targetingKey":"u"}}"#;

type Body = BoxBody<Bytes, Infallible>;

/// The relay process on one port; it is killed when dropped.
struct Relay {
    child: Child,
    port: u16,
    log: PathBuf,
    _dir: tempfile::TempDir,
}

impl Relay {
    async fn start(protocols: &str, drain: Duration) -> Self {
        let dir = tempfile::tempdir().unwrap();
        std::fs::write(dir.path().join("s.yaml"), SET).unwrap();
        let port = free_port();
        let config = dir.path().join("bootstrap.yaml");
        std::fs::write(
            &config,
            format!(
                "version: 2\nconnections:\n  control: {{type: file, path: {}}}\nflags:\n  sources:\n    - {{connection: control, key: s.yaml}}\nserver:\n  listeners:\n    - {{name: api, address: \"127.0.0.1:{port}\"{protocols}}}\n  shutdown: {{drainDelay: {}s, timeout: {}s}}\n",
                dir.path().display(),
                drain.as_secs(),
                scaled(BOUND).as_secs(),
            ),
        )
        .unwrap();
        let log = dir.path().join("relay.log");
        let file = std::fs::File::create(&log).unwrap();
        let mut command = Command::new(env!("CARGO_BIN_EXE_semaffore"));
        for (name, _) in std::env::vars_os() {
            if name
                .to_str()
                .is_some_and(|name| name.starts_with("OTEL_") || name.starts_with("SEMAPHORE_"))
            {
                command.env_remove(name);
            }
        }
        command
            .env("SEMAPHORE_CONFIG", &config)
            .stdout(Stdio::from(file.try_clone().unwrap()))
            .stderr(Stdio::from(file))
            .kill_on_drop(true);
        let child = command.spawn().unwrap();
        let relay = Self {
            child,
            port,
            log,
            _dir: dir,
        };
        let ready = wait_until(Duration::from_millis(20), BOUND, async || {
            readiness(port).await == Some(StatusCode::OK)
        })
        .await;
        assert!(ready, "{}", relay.output());
        relay
    }

    fn output(&self) -> String {
        std::fs::read_to_string(&self.log).unwrap_or_default()
    }

    async fn terminate(&self) {
        let target = signal_target(self.child.id().unwrap()).unwrap();
        let status = Command::new("kill")
            .arg("-TERM")
            .arg(target.to_string())
            .status()
            .await
            .unwrap();
        assert!(status.success());
    }

    /// The listener is closed: a connection is refused.
    async fn closed(&self) {
        let closed = wait_until(Duration::from_millis(5), BOUND, async || {
            TcpStream::connect(("127.0.0.1", self.port)).await.is_err()
        })
        .await;
        assert!(closed, "{}", self.output());
    }

    /// The exit is clean and no request was cut.
    async fn ended_cleanly(mut self) {
        let status = tokio::time::timeout(scaled(BOUND), self.child.wait())
            .await
            .expect("the relay ends")
            .unwrap();
        let output = self.output();
        assert_eq!(status.code(), Some(0), "{output}");
        assert!(!output.contains("requests in flight were cut"), "{output}");
    }
}

/// The status of `/readyz` on a connection of its own.
async fn readiness(port: u16) -> Option<StatusCode> {
    let mut client = Http1::connect(port).await.ok()?;
    let request = request("GET", "/readyz", full(b""));
    let answer = client.sender.send_request(request).await.ok()?;
    Some(answer.status())
}

fn full(bytes: &'static [u8]) -> Body {
    Full::new(Bytes::from_static(bytes)).boxed()
}

/// A body that is sent only when `release` is.
fn held(release: oneshot::Receiver<()>) -> Body {
    let body = async move {
        release.await.unwrap();
        Ok::<_, Infallible>(Frame::data(Bytes::from_static(CONTEXT)))
    };
    BoxBody::new(StreamBody::new(Box::pin(futures_util::stream::once(body))))
}

fn request(method: &str, target: &str, body: Body) -> Request<Body> {
    Request::builder()
        .method(method)
        .uri(target)
        .header(header::HOST, "relay")
        .header(header::CONTENT_TYPE, "application/json")
        .body(body)
        .unwrap()
}

/// The answer read to its end.
async fn whole(answer: Response<hyper::body::Incoming>) -> Result<StatusCode, hyper::Error> {
    let status = answer.status();
    answer.into_body().collect().await?;
    Ok(status)
}

/// A client connection; `connection` ends when the connection does, with an error unless it ended cleanly.
struct Http1 {
    sender: hyper::client::conn::http1::SendRequest<Body>,
    connection: JoinHandle<hyper::Result<()>>,
}

impl Http1 {
    async fn connect(port: u16) -> std::io::Result<Self> {
        let stream = TcpStream::connect(("127.0.0.1", port)).await?;
        let (sender, connection) = hyper::client::conn::http1::handshake(TokioIo::new(stream))
            .await
            .map_err(std::io::Error::other)?;
        Ok(Self {
            sender,
            connection: tokio::spawn(connection),
        })
    }

    fn send(&mut self, body: Body) -> BoxFuture<'static, hyper::Result<StatusCode>> {
        let answer = self.sender.send_request(request("POST", EVALUATE, body));
        async move { whole(answer.await?).await }.boxed()
    }

    async fn evaluate(&mut self) -> hyper::Result<StatusCode> {
        self.sender.ready().await?;
        self.send(full(CONTEXT)).await
    }
}

#[derive(Clone)]
struct Http2 {
    sender: hyper::client::conn::http2::SendRequest<Body>,
}

impl Http2 {
    async fn connect(port: u16) -> (Self, JoinHandle<hyper::Result<()>>) {
        let stream = TcpStream::connect(("127.0.0.1", port)).await.unwrap();
        let (sender, connection) =
            hyper::client::conn::http2::handshake(TokioExecutor::new(), TokioIo::new(stream))
                .await
                .unwrap();
        (Self { sender }, tokio::spawn(connection))
    }

    fn send(&mut self, body: Body) -> BoxFuture<'static, hyper::Result<StatusCode>> {
        let mut request = request("POST", EVALUATE, body);
        *request.uri_mut() = format!("http://relay{EVALUATE}").parse().unwrap();
        let answer = self.sender.send_request(request);
        async move { whole(answer.await?).await }.boxed()
    }

    async fn evaluate(&mut self) -> hyper::Result<StatusCode> {
        self.sender.ready().await?;
        self.send(full(CONTEXT)).await
    }
}

/// What the load shares.
#[derive(Default)]
struct Balancer {
    not_ready: AtomicBool,
    /// The workers that have had an answer.
    started: AtomicUsize,
}

impl Balancer {
    fn load(&self) -> Load<'_> {
        Load {
            balancer: self,
            left: AFTER,
            started: false,
            after: false,
        }
    }

    /// Wait for `workers` under way, send SIGTERM, and tell them once `/readyz` answers 503 on a new connection.
    async fn terminate(&self, relay: &Relay, workers: usize) {
        let under_way = wait_until(Duration::from_millis(1), BOUND, async || {
            self.started.load(Ordering::SeqCst) == workers
        })
        .await;
        assert!(under_way, "{}", relay.output());
        relay.terminate().await;
        let not_ready = wait_until(Duration::from_millis(5), BOUND, async || {
            readiness(relay.port).await == Some(StatusCode::SERVICE_UNAVAILABLE)
        })
        .await;
        assert!(
            not_ready,
            "not-ready while the listener still accepts: {}",
            relay.output()
        );
        self.not_ready.store(true, Ordering::SeqCst);
    }
}

/// The requests of one worker: ask while [`Load::more`], and hand every answer to [`Load::answered`].
struct Load<'a> {
    balancer: &'a Balancer,
    left: usize,
    started: bool,
    /// The request that goes now is sent after the relay was seen not ready.
    after: bool,
}

impl Load<'_> {
    /// Whether to send another request: until [`AFTER`] were answered after the relay was seen not ready.
    fn more(&mut self) -> bool {
        self.after = self.balancer.not_ready.load(Ordering::SeqCst);
        self.left > 0
    }

    fn answered(&mut self, answer: &hyper::Result<StatusCode>) {
        assert!(
            matches!(answer, Ok(StatusCode::OK)),
            "after not-ready: {}, {answer:?}",
            self.after
        );
        if !self.started {
            self.started = true;
            self.balancer.started.fetch_add(1, Ordering::SeqCst);
        }
        if self.after {
            self.left = self.left.saturating_sub(1);
        }
    }
}

#[tokio::test(flavor = "multi_thread")]
async fn a_stop_under_http1_load_fails_no_request() {
    let relay = Relay::start("", load_drain()).await;
    let port = relay.port;
    let balancer = Arc::new(Balancer::default());
    let mut keep_alive = JoinSet::new();
    let mut fresh = JoinSet::new();
    for _ in 0..WORKERS {
        let balancer_of = Arc::clone(&balancer);
        keep_alive.spawn(async move {
            let mut client = Http1::connect(port).await.unwrap();
            let mut load = balancer_of.load();
            while load.more() {
                load.answered(&client.evaluate().await);
            }
            client
        });
        let balancer_of = Arc::clone(&balancer);
        fresh.spawn(async move {
            let mut load = balancer_of.load();
            while load.more() {
                let mut client = Http1::connect(port).await.expect("accepted");
                load.answered(&client.evaluate().await);
                drop(client.sender);
                client.connection.await.unwrap().unwrap();
            }
        });
    }
    // a request in flight: its body is sent after the listener closed
    let mut slow = Http1::connect(port).await.unwrap();
    let (release, released) = oneshot::channel();
    let in_flight = tokio::spawn(slow.send(held(released)));

    balancer.terminate(&relay, WORKERS * 2).await;
    while let Some(done) = fresh.join_next().await {
        done.unwrap();
    }
    let mut idle = Vec::new();
    while let Some(client) = keep_alive.join_next().await {
        idle.push(client.unwrap());
    }
    relay.closed().await;
    release.send(()).unwrap();
    assert_eq!(in_flight.await.unwrap().unwrap(), StatusCode::OK);
    idle.push(slow);
    for client in idle {
        let ended = tokio::time::timeout(scaled(BOUND), client.connection).await;
        ended.expect("closed by the relay").unwrap().unwrap();
    }
    relay.ended_cleanly().await;
}

#[tokio::test(flavor = "multi_thread")]
async fn a_stop_under_http2_load_finishes_the_streams_and_says_goaway() {
    let relay = Relay::start(", protocols: [h2c]", load_drain()).await;
    let port = relay.port;
    let balancer = Arc::new(Balancer::default());
    let mut shared = JoinSet::new();
    let mut fresh = JoinSet::new();
    let (long_lived, connection) = Http2::connect(port).await;
    for _ in 0..WORKERS {
        let balancer_of = Arc::clone(&balancer);
        let mut client = long_lived.clone();
        shared.spawn(async move {
            let mut load = balancer_of.load();
            while load.more() {
                load.answered(&client.evaluate().await);
            }
        });
        let balancer_of = Arc::clone(&balancer);
        fresh.spawn(async move {
            let mut load = balancer_of.load();
            while load.more() {
                let (mut client, connection) = Http2::connect(port).await;
                load.answered(&client.evaluate().await);
                drop(client);
                connection.await.unwrap().unwrap();
            }
        });
    }
    // a stream in flight: opened before the next one on the connection is answered, its body sent after the close
    let mut client = long_lived.clone();
    let (release, released) = oneshot::channel();
    client.sender.ready().await.unwrap();
    let in_flight = tokio::spawn(client.send(held(released)));
    assert_eq!(client.evaluate().await.unwrap(), StatusCode::OK);

    balancer.terminate(&relay, WORKERS * 2).await;
    while let Some(done) = fresh.join_next().await {
        done.unwrap();
    }
    while let Some(done) = shared.join_next().await {
        done.unwrap();
    }
    relay.closed().await;
    // the GOAWAY: the connection takes no new stream, while the one in flight goes on
    let refused = wait_until(Duration::from_millis(5), BOUND, async || {
        client.evaluate().await.is_err()
    })
    .await;
    assert!(refused, "no GOAWAY: {}", relay.output());
    release.send(()).unwrap();
    assert_eq!(in_flight.await.unwrap().unwrap(), StatusCode::OK);
    drop((client, long_lived));
    let ended = tokio::time::timeout(scaled(BOUND), connection).await;
    ended.expect("closed by the relay").unwrap().unwrap();
    relay.ended_cleanly().await;
}

/// `net/http` `Shutdown` leaves a connection younger than 5 s that has sent nothing yet, and answers its request.
#[tokio::test(flavor = "multi_thread")]
async fn a_new_connection_that_has_not_asked_yet_is_still_answered() {
    for protocols in ["", ", protocols: [h2c]"] {
        let relay = Relay::start(protocols, UNASKED_DRAIN).await;
        let mut late = Http1::connect(relay.port).await.unwrap();
        // accepts are in order: once a later connection is answered, `late` is accepted
        assert_eq!(readiness(relay.port).await, Some(StatusCode::OK));
        relay.terminate().await;
        relay.closed().await;
        let answer = late.evaluate().await;
        assert!(
            matches!(answer, Ok(StatusCode::OK)),
            "{protocols:?}: {answer:?} {}",
            relay.output()
        );
        relay.ended_cleanly().await;
    }
}
