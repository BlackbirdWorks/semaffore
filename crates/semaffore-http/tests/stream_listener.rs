//! What a listener that serves streams adds: a limit for each write in place of the one of the whole answer, and the
//! connection handed over to the handler that answers 101. The clock is the mock clock of the runtime.

#[cfg(test)]
mod rows {
    use std::convert::Infallible;
    use std::net::SocketAddr;
    use std::sync::{Arc, Mutex};
    use std::time::Duration;

    use axum::Router;
    use axum::body::{Body, Bytes};
    use axum::extract::Request;
    use axum::http::{StatusCode, header};
    use axum::response::Response;
    use axum::routing::get;
    use hyper_util::rt::TokioIo;
    use semaffore_http::listen::{
        DEFAULT_DRAIN, IDLE_TIMEOUT, Limits, STREAM_WRITE_TIMEOUT, Streamed, WRITE_TIMEOUT,
        serve_any,
    };
    use tokio::io::{AsyncReadExt, AsyncWriteExt};
    use tokio::net::{TcpListener, TcpStream};
    use tokio::sync::{mpsc, oneshot};

    const SECOND: Duration = Duration::from_secs(1);
    /// Under the ping interval of HTTP/2, so no ping crosses the mock clock.
    const SHORT_WRITE: Duration = Duration::from_secs(20);

    /// Tells its channel at what time it is dropped.
    struct Dropped(Option<oneshot::Sender<tokio::time::Instant>>);

    impl Drop for Dropped {
        fn drop(&mut self) {
            if let Some(tx) = self.0.take() {
                let _ = tx.send(tokio::time::Instant::now());
            }
        }
    }

    /// The far ends of the test routes; each is taken by one request.
    #[derive(Clone, Default)]
    struct Ends {
        events: Arc<Mutex<Option<mpsc::Receiver<Bytes>>>>,
        dropped: Arc<Mutex<Option<oneshot::Sender<tokio::time::Instant>>>>,
        upgraded: Arc<Mutex<Option<oneshot::Sender<std::io::ErrorKind>>>>,
    }

    fn streamed(body: Body, mark: bool) -> Response {
        let mut response = Response::new(body);
        if mark {
            response.extensions_mut().insert(Streamed);
        }
        response
    }

    impl Ends {
        fn event_body(&self) -> Body {
            let events = self.events.lock().unwrap().take().expect("one request");
            let guard = Dropped(self.dropped.lock().unwrap().take());
            Body::from_stream(futures_util::stream::unfold(
                (events, guard),
                |(mut events, guard)| async move {
                    let event = events.recv().await?;
                    Some((Ok::<_, Infallible>(event), (events, guard)))
                },
            ))
        }

        /// A body that always has another chunk.
        fn flood_body(&self) -> Body {
            let guard = Dropped(self.dropped.lock().unwrap().take());
            let chunk = Bytes::from(vec![b'x'; 1 << 16]);
            Body::from_stream(futures_util::stream::repeat_with(move || {
                let _held = &guard;
                Ok::<_, Infallible>(chunk.clone())
            }))
        }
    }

    /// Echoes until the client leaves; tells how the connection failed when it did.
    async fn echo(
        upgrade: hyper::upgrade::OnUpgrade,
        failed: Option<oneshot::Sender<std::io::ErrorKind>>,
    ) {
        let Ok(upgraded) = upgrade.await else { return };
        let mut io = TokioIo::new(upgraded);
        let mut buf = [0_u8; 64];
        loop {
            match io.read(&mut buf).await {
                Ok(0) => return,
                Ok(count) => {
                    let _ = io.write_all(&buf[..count]).await;
                    let _ = io.flush().await;
                }
                Err(error) => {
                    if let Some(failed) = failed {
                        let _ = failed.send(error.kind());
                    }
                    return;
                }
            }
        }
    }

    fn switching() -> Response {
        Response::builder()
            .status(StatusCode::SWITCHING_PROTOCOLS)
            .header(header::CONNECTION, "upgrade")
            .header(header::UPGRADE, "echo")
            .body(Body::empty())
            .expect("response")
    }

    fn routes(ends: &Ends) -> Router {
        let (marked, plain, flood, upgraded) =
            (ends.clone(), ends.clone(), ends.clone(), ends.clone());
        Router::new()
            .route("/ok", get(|| async { "ok" }))
            .route("/stuck", get(std::future::pending::<&'static str>))
            .route(
                "/events",
                get(move || async move { streamed(marked.event_body(), true) }),
            )
            .route(
                "/plain",
                get(move || async move { streamed(plain.event_body(), false) }),
            )
            .route(
                "/flood",
                get(move || async move { streamed(flood.flood_body(), true) }),
            )
            .route(
                "/short",
                get(|| async { streamed(Body::from("short"), true) }),
            )
            .route(
                "/idle",
                get(|mut request: Request| async move {
                    let upgrade = hyper::upgrade::on(&mut request);
                    tokio::spawn(async move {
                        // holds the connection and never touches it
                        let _held = upgrade.await;
                        std::future::pending::<()>().await;
                    });
                    switching()
                }),
            )
            .route(
                "/echo",
                get(move |mut request: Request| async move {
                    let failed = upgraded.upgraded.lock().unwrap().take();
                    tokio::spawn(echo(hyper::upgrade::on(&mut request), failed));
                    switching()
                }),
            )
    }

    struct Running {
        address: SocketAddr,
        stop: oneshot::Sender<()>,
        task: tokio::task::JoinHandle<()>,
    }

    impl Running {
        async fn end(self) {
            drop(self.stop);
            self.task.await.expect("ends");
        }
    }

    async fn start(ends: &Ends, limits: Limits) -> Running {
        let listener = TcpListener::bind("127.0.0.1:0").await.expect("bind");
        let address = listener.local_addr().expect("address");
        let (stop, stopped) = oneshot::channel::<()>();
        let router = routes(ends);
        let task = tokio::spawn(async move {
            serve_any(listener, router, None, limits, async {
                let _ = stopped.await;
            })
            .await
            .expect("serves");
        });
        Running {
            address,
            stop,
            task,
        }
    }

    async fn ask(address: SocketAddr, path: &str) -> TcpStream {
        let mut client = TcpStream::connect(address).await.expect("connect");
        send(&mut client, path).await;
        client
    }

    async fn send(client: &mut TcpStream, path: &str) {
        client
            .write_all(format!("GET {path} HTTP/1.1\r\nHost: x\r\n\r\n").as_bytes())
            .await
            .expect("write");
    }

    /// Reads until `needle` has arrived.
    async fn read_until(client: &mut TcpStream, needle: &str) -> String {
        let mut seen = Vec::new();
        let mut chunk = [0_u8; 1024];
        while !String::from_utf8_lossy(&seen).contains(needle) {
            let count = client.read(&mut chunk).await.expect("read");
            assert!(
                count > 0,
                "closed before {needle:?}: {}",
                String::from_utf8_lossy(&seen)
            );
            seen.extend_from_slice(&chunk[..count]);
        }
        String::from_utf8_lossy(&seen).into_owned()
    }

    /// An open HTTP/2 connection with one request on `path`.
    async fn ask_h2(
        address: SocketAddr,
        path: &str,
    ) -> (h2::client::SendRequest<Bytes>, h2::RecvStream) {
        let socket = TcpStream::connect(address).await.expect("connect");
        let (send, connection) = h2::client::handshake(socket).await.expect("handshake");
        tokio::spawn(connection);
        let request = axum::http::Request::get(format!("http://x{path}"))
            .body(())
            .expect("request");
        let mut send = send.ready().await.expect("ready");
        let (response, _) = send.send_request(request, true).expect("send");
        let response = response.await.expect("head");
        assert_eq!(response.status(), 200);
        (send, response.into_body())
    }

    fn short_limits(h2c: bool) -> Limits {
        Limits {
            write: Some(SHORT_WRITE),
            ..Limits::api(h2c, DEFAULT_DRAIN).with_streams()
        }
    }

    #[tokio::test(start_paused = true)]
    async fn a_stream_outlives_the_write_and_idle_limits_over_http1() {
        let (events, received) = mpsc::channel(1);
        let ends = Ends::default();
        *ends.events.lock().unwrap() = Some(received);
        let server = start(&ends, Limits::api(false, DEFAULT_DRAIN).with_streams()).await;
        let mut client = ask(server.address, "/events").await;
        read_until(&mut client, "\r\n\r\n").await;
        for name in ["one", "two", "three"] {
            // the mock clock moves past every limit, nothing is waited for
            tokio::time::sleep(WRITE_TIMEOUT + IDLE_TIMEOUT).await;
            events.send(Bytes::from(name)).await.expect("open");
            read_until(&mut client, name).await;
        }
        drop(events);
        read_until(&mut client, "0\r\n\r\n").await;
        server.end().await;
    }

    #[tokio::test(start_paused = true)]
    async fn a_stream_outlives_the_write_limit_over_http2() {
        let (events, received) = mpsc::channel(1);
        let ends = Ends::default();
        *ends.events.lock().unwrap() = Some(received);
        let server = start(&ends, short_limits(true)).await;
        let (_send, mut body) = ask_h2(server.address, "/events").await;
        tokio::time::sleep(SHORT_WRITE + SECOND).await;
        events
            .send(Bytes::from_static(b"late"))
            .await
            .expect("open");
        let mut seen = Vec::new();
        while seen.len() < 4 {
            let data = body.data().await.expect("open").expect("no reset");
            seen.extend_from_slice(&data);
        }
        assert_eq!(seen, b"late");
        drop(events);
        assert!(
            body.data()
                .await
                .is_none_or(|end| end.is_ok_and(|end| end.is_empty()))
        );
        server.stop.send(()).expect("runs");
        server.task.await.expect("ends");
    }

    /// The unmarked answer keeps the limit of the whole answer, and so does a marked one where no stream is served.
    #[tokio::test(start_paused = true)]
    async fn any_other_answer_is_cut_at_the_write_limit() {
        struct Case {
            name: &'static str,
            path: &'static str,
            h2: bool,
            streams: bool,
        }
        let cases = [
            Case {
                name: "no mark, http1",
                path: "/plain",
                h2: false,
                streams: true,
            },
            Case {
                name: "no mark, http2",
                path: "/plain",
                h2: true,
                streams: true,
            },
            Case {
                name: "a mark on a listener with no streams, http1",
                path: "/events",
                h2: false,
                streams: false,
            },
            Case {
                name: "a mark on a listener with no streams, http2",
                path: "/events",
                h2: true,
                streams: false,
            },
        ];
        for case in cases {
            let (events, received) = mpsc::channel(1);
            let (dropped, cut) = oneshot::channel();
            let ends = Ends::default();
            *ends.events.lock().unwrap() = Some(received);
            *ends.dropped.lock().unwrap() = Some(dropped);
            let mut limits = short_limits(case.h2);
            if !case.streams {
                limits.stream_write = None;
            }
            let server = start(&ends, limits).await;
            let began = tokio::time::Instant::now();
            events
                .send(Bytes::from_static(b"first"))
                .await
                .expect("open");
            let (mut http1, mut http2) = (None, None);
            if case.h2 {
                http2 = Some(ask_h2(server.address, case.path).await);
            } else {
                http1 = Some(ask(server.address, case.path).await);
            }
            let at = cut.await.expect("the body is dropped");
            assert!(at - began >= SHORT_WRITE, "{}: {:?}", case.name, at - began);
            assert!(
                at - began < SHORT_WRITE + SECOND,
                "{}: {:?}",
                case.name,
                at - began
            );
            drop((http1.take(), http2.take(), events));
            server.end().await;
        }
    }

    /// The client stops reading: the write that is held back ends the stream at its own limit.
    #[tokio::test(start_paused = true)]
    async fn a_stream_whose_client_stops_reading_is_cut_at_the_limit_of_one_write() {
        for h2 in [false, true] {
            let (dropped, cut) = oneshot::channel();
            let ends = Ends::default();
            *ends.dropped.lock().unwrap() = Some(dropped);
            let server = start(&ends, Limits::api(h2, DEFAULT_DRAIN).with_streams()).await;
            let began = tokio::time::Instant::now();
            let (mut http1, mut http2) = (None, None);
            if h2 {
                http2 = Some(ask_h2(server.address, "/flood").await);
            } else {
                http1 = Some(ask(server.address, "/flood").await);
            }
            let held = cut.await.expect("the body is dropped") - began;
            assert!(held >= STREAM_WRITE_TIMEOUT, "h2 {h2}: {held:?}");
            assert!(held < WRITE_TIMEOUT, "h2 {h2}: {held:?}");
            if let Some((send, _body)) = http2.take() {
                // the other streams of the connection live on
                let request = axum::http::Request::get("http://x/ok")
                    .body(())
                    .expect("request");
                let mut send = send.ready().await.expect("ready");
                let (response, _) = send.send_request(request, true).expect("send");
                assert_eq!(response.await.expect("served").status(), 200);
            }
            drop(http1.take());
            server.end().await;
        }
    }

    #[tokio::test(start_paused = true)]
    async fn the_request_after_a_stream_has_the_write_limit_again() {
        let server = start(&Ends::default(), short_limits(false)).await;
        let mut client = ask(server.address, "/short").await;
        read_until(&mut client, "short").await;
        tokio::time::sleep(SHORT_WRITE).await;
        let began = tokio::time::Instant::now();
        send(&mut client, "/stuck").await;
        let mut rest = Vec::new();
        let _ = client.read_to_end(&mut rest).await;
        assert!(rest.is_empty(), "no status");
        let held = began.elapsed();
        assert!(
            held >= SHORT_WRITE && held < SHORT_WRITE + SECOND,
            "{held:?}"
        );
        server.end().await;
    }

    async fn upgraded(address: SocketAddr) -> TcpStream {
        upgraded_on(address, "/echo").await
    }

    async fn upgraded_on(address: SocketAddr, path: &str) -> TcpStream {
        let mut client = TcpStream::connect(address).await.expect("connect");
        let head = format!(
            "GET {path} HTTP/1.1\r\nHost: x\r\nConnection: upgrade\r\nUpgrade: echo\r\n\r\n"
        );
        client.write_all(head.as_bytes()).await.expect("write");
        let head = read_until(&mut client, "\r\n\r\n").await;
        assert!(head.starts_with("HTTP/1.1 101 "), "{head}");
        client
    }

    #[tokio::test(start_paused = true)]
    async fn an_upgraded_connection_has_no_limit_of_the_listener() {
        for h2c in [false, true] {
            let server = start(
                &Ends::default(),
                Limits::api(h2c, DEFAULT_DRAIN).with_streams(),
            )
            .await;
            let mut client = upgraded(server.address).await;
            for text in ["one", "two"] {
                tokio::time::sleep(WRITE_TIMEOUT + IDLE_TIMEOUT).await;
                client.write_all(text.as_bytes()).await.expect("write");
                read_until(&mut client, text).await;
            }
            drop(client);
            server.end().await;
        }
    }

    #[tokio::test(start_paused = true)]
    async fn the_stop_waits_for_an_upgraded_connection_and_cuts_it_at_the_bound() {
        let bound = Duration::from_secs(7);
        let inside = Duration::from_secs(6);
        let limits = Limits::api(false, bound).with_streams();

        let server = start(&Ends::default(), limits).await;
        let mut client = upgraded(server.address).await;
        let began = tokio::time::Instant::now();
        server.stop.send(()).expect("runs");
        tokio::time::sleep(inside).await;
        assert!(!server.task.is_finished(), "the listener waits");
        client.write_all(b"still").await.expect("write");
        read_until(&mut client, "still").await;
        drop(client);
        server.task.await.expect("ends");
        assert!(began.elapsed() < bound, "it ends with the connection");

        let (failed, how) = oneshot::channel();
        let ends = Ends::default();
        *ends.upgraded.lock().unwrap() = Some(failed);
        let server = start(&ends, limits).await;
        let mut client = upgraded(server.address).await;
        let began = tokio::time::Instant::now();
        server.stop.send(()).expect("runs");
        server.task.await.expect("ends");
        assert!(began.elapsed() >= bound, "not before the bound");
        assert_eq!(
            how.await.expect("the handler is told"),
            std::io::ErrorKind::ConnectionAborted
        );
        let mut rest = Vec::new();
        let _ = client.read_to_end(&mut rest).await;
        assert!(rest.is_empty(), "closed");
    }

    #[tokio::test(start_paused = true)]
    async fn the_hard_stop_closes_an_upgraded_connection_whose_handler_is_idle() {
        for h2c in [false, true] {
            let server = start(
                &Ends::default(),
                Limits::api(h2c, DEFAULT_DRAIN).with_streams(),
            )
            .await;
            let mut client = upgraded_on(server.address, "/idle").await;
            let began = tokio::time::Instant::now();
            server.end().await;
            let took = began.elapsed();
            assert!(
                took >= DEFAULT_DRAIN && took < DEFAULT_DRAIN + SECOND,
                "h2c {h2c}: {took:?}"
            );
            let mut rest = Vec::new();
            let read = tokio::time::timeout(WRITE_TIMEOUT, client.read_to_end(&mut rest)).await;
            assert!(matches!(read, Ok(Ok(0))), "h2c {h2c}: {read:?}");
        }
    }

    /// Where HTTP/2 over cleartext is off it stays off, with and without streams.
    #[tokio::test(start_paused = true)]
    async fn an_http1_listener_does_not_take_the_preface_of_http2() {
        let plain = Limits::api(false, DEFAULT_DRAIN);
        let mut answers = Vec::new();
        for limits in [plain, plain.with_streams()] {
            let server = start(&Ends::default(), limits).await;
            let mut client = TcpStream::connect(server.address).await.expect("connect");
            client
                .write_all(b"PRI * HTTP/2.0\r\n\r\nSM\r\n\r\n\x00\x00\x00\x04\x00\x00\x00\x00\x00")
                .await
                .expect("write");
            let mut seen = Vec::new();
            let _ = client.read_to_end(&mut seen).await;
            answers.push(seen);
            server.end().await;
        }
        assert_eq!(answers[0], answers[1]);
        assert!(
            answers[0].is_empty() || answers[0].starts_with(b"HTTP/1.1 4"),
            "{:?}",
            answers[0]
        );
    }

    /// The body of a stream is dropped, and with it all the handler put into it, when the client leaves.
    #[tokio::test]
    async fn the_body_of_a_stream_ends_with_its_client() {
        for h2 in [false, true] {
            let (events, received) = mpsc::channel(1);
            let (dropped, ended) = oneshot::channel();
            let ends = Ends::default();
            *ends.events.lock().unwrap() = Some(received);
            *ends.dropped.lock().unwrap() = Some(dropped);
            let server = start(&ends, Limits::api(h2, DEFAULT_DRAIN).with_streams()).await;
            if h2 {
                let (send, body) = ask_h2(server.address, "/events").await;
                drop((send, body));
            } else {
                let mut client = ask(server.address, "/events").await;
                read_until(&mut client, "\r\n\r\n").await;
                drop(client);
            }
            tokio::time::timeout(Duration::from_secs(60), ended)
                .await
                .expect("the server sees the client leave")
                .expect("dropped");
            drop(events);
            server.end().await;
        }
    }
}
