//! The write timeout of a listener, and what a listener that serves streams adds: a shorter one, and the connection
//! handed over to the handler that answers 101. The clock is the mock clock of the runtime.

#[cfg(test)]
mod rows {
    use std::convert::Infallible;
    use std::net::SocketAddr;
    use std::num::NonZeroUsize;
    use std::sync::{Arc, Mutex};
    use std::time::Duration;

    use axum::Router;
    use axum::body::{Body, Bytes};
    use axum::extract::Request;
    use axum::http::{StatusCode, header};
    use axum::response::Response;
    use axum::routing::get;
    use hyper_util::rt::TokioIo;
    use rstest::rstest;
    use semaffore_http::{
        Connections, Counted, DEFAULT_DRAIN, IDLE_TIMEOUT, ListenLimits, STREAM_WRITE_TIMEOUT,
        WRITE_TIMEOUT, serve_any,
    };
    use tokio::io::{AsyncReadExt, AsyncWriteExt};
    use tokio::net::{TcpListener, TcpStream};
    use tokio::sync::oneshot::error::TryRecvError;
    use tokio::sync::{mpsc, oneshot};

    const SECOND: Duration = Duration::from_secs(1);
    /// Under the ping interval of HTTP/2, so no ping crosses the mock clock.
    const SHORT_WRITE: Duration = Duration::from_secs(20);
    /// More than the sockets of a connection and the buffers of the relay hold.
    const LARGE: usize = 16 << 20;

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

    /// What tells when a body of a route was dropped.
    type Gone = oneshot::Receiver<tokio::time::Instant>;

    impl Ends {
        /// The ends of routes whose first body tells when it is dropped.
        fn watched() -> (Self, Gone) {
            let (dropped, gone) = oneshot::channel();
            let ends = Self::default();
            *ends.dropped.lock().unwrap() = Some(dropped);
            (ends, gone)
        }

        /// [`Self::watched`] with what feeds `/events`.
        fn fed() -> (Self, mpsc::Sender<Bytes>, Gone) {
            let (events, received) = mpsc::channel(1);
            let (ends, gone) = Self::watched();
            *ends.events.lock().unwrap() = Some(received);
            (ends, events, gone)
        }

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
        let (fed, flood, upgraded) = (ends.clone(), ends.clone(), ends.clone());
        Router::new()
            .route("/ok", get(|| async { "ok" }))
            .route(
                "/length",
                axum::routing::post(|body: Bytes| async move { body.len().to_string() }),
            )
            .route("/stuck", get(std::future::pending::<&'static str>))
            .route("/large", get(|| async { Bytes::from(vec![b'x'; LARGE]) }))
            .route(
                "/events",
                get(move || async move { Response::new(fed.event_body()) }),
            )
            .route(
                "/flood",
                get(move || async move { Response::new(flood.flood_body()) }),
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

    async fn start(ends: &Ends, limits: ListenLimits) -> Running {
        let listener = TcpListener::bind("127.0.0.1:0").await.expect("bind");
        start_on(listener, ends, limits)
    }

    /// A listener whose sockets hold little that the client has not taken.
    fn start_narrow(ends: &Ends, limits: ListenLimits) -> Running {
        let socket = tokio::net::TcpSocket::new_v4().expect("socket");
        socket.set_send_buffer_size(1 << 14).expect("buffer");
        socket
            .bind("127.0.0.1:0".parse().expect("address"))
            .expect("bind");
        start_on(socket.listen(8).expect("listen"), ends, limits)
    }

    fn start_on(listener: TcpListener, ends: &Ends, limits: ListenLimits) -> Running {
        start_counted(listener, Arc::default(), ends, limits)
    }

    fn start_counted(
        listener: TcpListener,
        connections: Arc<Connections>,
        ends: &Ends,
        limits: ListenLimits,
    ) -> Running {
        let address = listener.local_addr().expect("address");
        let listener = Counted::new(listener, connections);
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

    /// `path` over HTTP/2 with windows wide open, on a connection that takes little and is polled no further than
    /// the head of the answer.
    async fn quiet_h2(
        address: SocketAddr,
        path: &str,
    ) -> (h2::RecvStream, h2::client::Connection<TcpStream, Bytes>) {
        let (send, mut connection) = h2::client::Builder::new()
            .initial_window_size(1 << 30)
            .initial_connection_window_size(1 << 30)
            .handshake::<_, Bytes>(narrow(address).await)
            .await
            .expect("handshake");
        let request = axum::http::Request::get(format!("http://x{path}"))
            .body(())
            .expect("request");
        let asked = async {
            let mut send = send.ready().await.expect("ready");
            let (response, _) = send.send_request(request, true).expect("send");
            response.await.expect("head").into_body()
        };
        let body = tokio::select! {
            answered = asked => answered,
            ended = &mut connection => panic!("closed: {ended:?}"),
        };
        (body, connection)
    }

    fn short_limits(h2c: bool) -> ListenLimits {
        ListenLimits {
            write: Some(SHORT_WRITE),
            ..ListenLimits::api(h2c, DEFAULT_DRAIN).with_streams()
        }
    }

    /// Limits that no row reaches, so that only the bytes and the end of the client move the connection.
    fn patient_limits(streams: bool) -> ListenLimits {
        let hour = Duration::from_secs(3600);
        let limits = ListenLimits {
            read_header: hour,
            read: hour,
            idle: hour,
            ..ListenLimits::api(false, DEFAULT_DRAIN)
        };
        if streams {
            limits.with_streams()
        } else {
            limits
        }
    }

    /// The answer to the first request shows that the listener has read what came with it, the start of the second one,
    /// and waits for more: what arrives after that has to wake the read.
    #[rstest]
    #[case::with_streams(true)]
    #[case::without_streams(false)]
    #[tokio::test]
    async fn a_request_that_arrives_in_two_parts_is_answered(#[case] streams: bool) {
        let server = start(&Ends::default(), patient_limits(streams)).await;
        let mut client = TcpStream::connect(server.address).await.expect("connect");
        client
            .write_all(b"GET /ok HTTP/1.1\r\nHost: x\r\n\r\nGET /ok HT")
            .await
            .expect("write");
        // a guard against a hang only: a first request that is not read fails here
        tokio::time::timeout(
            semaffore_testhelpers::test_timeout(),
            read_until(&mut client, "\r\n\r\nok"),
        )
        .await
        .unwrap_or_else(|_| panic!("streams {streams}: the first request was not answered"));
        client
            .write_all(b"TP/1.1\r\nHost: x\r\nConnection: close\r\n\r\n")
            .await
            .expect("write");
        let mut rest = String::new();
        // a guard against a hang only: a lost wakeup fails here
        tokio::time::timeout(
            semaffore_testhelpers::test_timeout(),
            client.read_to_string(&mut rest),
        )
        .await
        .unwrap_or_else(|_| panic!("streams {streams}: the second request was not read"))
        .expect("read");
        assert!(
            rest.starts_with("HTTP/1.1 200 OK"),
            "streams {streams}: {rest}"
        );
        server.end().await;
    }

    /// The end of the client may arrive with the last bytes of a short read; the next read has to see it all the same.
    #[rstest]
    #[case::with_streams(true)]
    #[case::without_streams(false)]
    #[tokio::test]
    async fn a_half_closed_request_closes_the_connection(#[case] streams: bool) {
        let server = start(&Ends::default(), patient_limits(streams)).await;
        let mut client = TcpStream::connect(server.address).await.expect("connect");
        client.write_all(b"GET /ok HT").await.expect("write");
        client.shutdown().await.expect("shutdown");
        let mut rest = Vec::new();
        // a guard against a hang only: an end that is not seen fails here
        tokio::time::timeout(
            semaffore_testhelpers::test_timeout(),
            client.read_to_end(&mut rest),
        )
        .await
        .unwrap_or_else(|_| panic!("streams {streams}: the end was not seen"))
        .expect("read");
        server.end().await;
    }

    /// The request fills the read buffer of the server many times over, and the client sends nothing after it: the reads
    /// after a full one have to take what already waits in the socket, as no new bytes wake them.
    #[rstest]
    #[case::with_streams(true)]
    #[case::without_streams(false)]
    #[tokio::test]
    async fn a_request_larger_than_the_read_buffer_is_answered(#[case] streams: bool) {
        const LENGTH: usize = 64 * 1024;
        let server = start(&Ends::default(), patient_limits(streams)).await;
        let mut client = TcpStream::connect(server.address).await.expect("connect");
        let mut request = format!(
                "POST /length HTTP/1.1\r\nHost: x\r\nContent-Length: {LENGTH}\r\nConnection: close\r\n\r\n"
            )
            .into_bytes();
        request.resize(request.len().saturating_add(LENGTH), b'x');
        // one write on the runtime of the server: the request waits in the socket before the server reads it
        // a guard against a hang only: a write that the server never makes room for fails here
        tokio::time::timeout(
            semaffore_testhelpers::test_timeout(),
            client.write_all(&request),
        )
        .await
        .unwrap_or_else(|_| panic!("streams {streams}: the request was not taken"))
        .expect("write");
        let mut answer = String::new();
        // a guard against a hang only: bytes left in the socket fail here
        tokio::time::timeout(
            semaffore_testhelpers::test_timeout(),
            client.read_to_string(&mut answer),
        )
        .await
        .unwrap_or_else(|_| panic!("streams {streams}: the request was not read"))
        .expect("read");
        assert!(
            answer.starts_with("HTTP/1.1 200 OK") && answer.ends_with(&format!("\r\n\r\n{LENGTH}")),
            "streams {streams}: {answer}"
        );
        server.end().await;
    }

    #[rstest]
    #[tokio::test(start_paused = true)]
    async fn a_stream_outlives_the_write_and_idle_limits_over_http1() {
        let (events, received) = mpsc::channel(1);
        let ends = Ends::default();
        *ends.events.lock().unwrap() = Some(received);
        let server = start(
            &ends,
            ListenLimits::api(false, DEFAULT_DRAIN).with_streams(),
        )
        .await;
        let mut client = ask(server.address, "/events").await;
        read_until(&mut client, "\r\n\r\n").await;
        for name in ["one", "two", "three"] {
            // the mock clock moves past every limit, nothing is waited for
            tokio::time::sleep(WRITE_TIMEOUT.saturating_add(IDLE_TIMEOUT)).await;
            events.send(Bytes::from(name)).await.expect("open");
            read_until(&mut client, name).await;
        }
        drop(events);
        read_until(&mut client, "0\r\n\r\n").await;
        server.end().await;
    }

    #[rstest]
    #[tokio::test(start_paused = true)]
    async fn a_stream_outlives_the_write_limit_over_http2() {
        let (events, received) = mpsc::channel(1);
        let ends = Ends::default();
        *ends.events.lock().unwrap() = Some(received);
        let server = start(&ends, short_limits(true)).await;
        let (_send, mut body) = ask_h2(server.address, "/events").await;
        tokio::time::sleep(SHORT_WRITE.saturating_add(SECOND)).await;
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

    /// Without streams an HTTP/2 stream has the write limit to end in, whatever the socket does.
    #[rstest]
    #[tokio::test(start_paused = true)]
    async fn an_http2_answer_that_does_not_end_is_reset_at_the_write_limit_without_streams() {
        let (ends, events, cut) = Ends::fed();
        let limits = ListenLimits {
            stream_write: None,
            ..short_limits(true)
        };
        let server = start(&ends, limits).await;
        let began = tokio::time::Instant::now();
        events
            .send(Bytes::from_static(b"first"))
            .await
            .expect("open");
        let client = ask_h2(server.address, "/events").await;
        let at = cut.await.expect("the body is dropped");
        let after = at.duration_since(began);
        assert!(after >= SHORT_WRITE, "{after:?}");
        assert!(after < SHORT_WRITE.saturating_add(SECOND), "{after:?}");
        drop((client, events));
        server.end().await;
    }

    /// The client of a stream stops reading: the write that is held back ends the connection.
    #[rstest]
    #[case::http_1(false)]
    #[case::http_2(true)]
    #[tokio::test(start_paused = true)]
    async fn a_stream_whose_client_stops_reading_is_cut_at_the_limit_of_one_write(
        #[case] h2: bool,
    ) {
        let (ends, cut) = Ends::watched();
        let server = start_narrow(&ends, ListenLimits::api(h2, DEFAULT_DRAIN).with_streams());
        let began = tokio::time::Instant::now();
        let (mut http1, mut http2) = (None, None);
        if h2 {
            http2 = Some(quiet_h2(server.address, "/flood").await);
        } else {
            let mut client = narrow(server.address).await;
            send(&mut client, "/flood").await;
            http1 = Some(client);
        }
        let held = cut
            .await
            .expect("the body is dropped")
            .duration_since(began);
        assert!(held >= STREAM_WRITE_TIMEOUT, "h2 {h2}: {held:?}");
        assert!(held < WRITE_TIMEOUT, "h2 {h2}: {held:?}");
        drop((http1.take(), http2.take()));
        server.end().await;
    }

    /// A handler that does not answer is cut at the write limit, on a connection that has carried an answer before too.
    #[rstest]
    #[tokio::test(start_paused = true)]
    async fn a_handler_that_does_not_answer_is_cut_at_the_write_limit() {
        let server = start(&Ends::default(), short_limits(false)).await;
        let mut client = ask(server.address, "/ok").await;
        read_until(&mut client, "ok").await;
        tokio::time::sleep(SHORT_WRITE).await;
        let began = tokio::time::Instant::now();
        send(&mut client, "/stuck").await;
        let mut rest = Vec::new();
        let _ = client.read_to_end(&mut rest).await;
        assert!(rest.is_empty(), "no status");
        let held = began.elapsed();
        assert!(
            held >= SHORT_WRITE && held < SHORT_WRITE.saturating_add(SECOND),
            "{held:?}"
        );
        server.end().await;
    }

    /// A listener of one counted connection whose sockets hold little.
    fn start_narrow_counted(ends: &Ends, limits: ListenLimits) -> (Running, Arc<Connections>) {
        let socket = tokio::net::TcpSocket::new_v4().expect("socket");
        socket.set_send_buffer_size(1 << 14).expect("buffer");
        socket
            .bind("127.0.0.1:0".parse().expect("address"))
            .expect("bind");
        let listener = socket.listen(8).expect("listen");
        let connections = Arc::new(Connections::new(NonZeroUsize::new(1)));
        let server = start_counted(listener, Arc::clone(&connections), ends, limits);
        (server, connections)
    }

    /// How long until the listener holds no connection; it is looked at once a second.
    async fn closed_after(connections: &Connections) -> Duration {
        let began = tokio::time::Instant::now();
        while connections.open() > 0 {
            tokio::time::sleep(SECOND).await;
        }
        began.elapsed()
    }

    /// A client that takes nothing of a large answer: its socket accepts no more bytes, and the write timeout of the
    /// listener ends the connection.
    #[rstest]
    #[case::http_1(false, false, WRITE_TIMEOUT)]
    #[case::http_1_with_streams(false, true, STREAM_WRITE_TIMEOUT)]
    #[case::http_2(true, false, WRITE_TIMEOUT)]
    #[case::http_2_with_streams(true, true, STREAM_WRITE_TIMEOUT)]
    #[tokio::test(start_paused = true)]
    async fn a_client_that_stops_reading_a_large_answer_is_cut_at_the_write_timeout(
        #[case] h2: bool,
        #[case] streams: bool,
        #[case] limit: Duration,
    ) {
        let plain = ListenLimits::api(h2, DEFAULT_DRAIN);
        let limits = if streams { plain.with_streams() } else { plain };
        let (server, connections) = start_narrow_counted(&Ends::default(), limits);
        let (mut http1, mut http2) = (None, None);
        if h2 {
            http2 = Some(quiet_h2(server.address, "/large").await);
        } else {
            let mut client = narrow(server.address).await;
            send(&mut client, "/large").await;
            read_until(&mut client, "\r\n\r\n").await;
            http1 = Some(client);
        }
        assert_eq!(connections.open(), 1);
        let held = closed_after(&connections).await;
        assert!(
            held >= limit && held <= limit.saturating_add(SECOND),
            "h2 {h2}, streams {streams}: {held:?}"
        );
        drop((http1.take(), http2.take()));
        server.end().await;
    }

    /// The write timeout bounds a write that makes no progress, not the answer: a slow client that keeps reading takes
    /// longer than it and is not cut.
    #[rstest]
    #[tokio::test(start_paused = true)]
    async fn a_slow_client_of_a_large_answer_is_not_cut_past_the_write_timeout() {
        let limits = ListenLimits::api(false, DEFAULT_DRAIN);
        let (server, connections) = start_narrow_counted(&Ends::default(), limits);
        let mut client = narrow(server.address).await;
        send(&mut client, "/large").await;
        let mut part = vec![0_u8; 1 << 15];
        for _ in 0..WRITE_TIMEOUT.as_secs().saturating_mul(2) {
            client.read_exact(&mut part).await.expect("still open");
            tokio::time::sleep(SECOND).await;
        }
        assert_eq!(connections.open(), 1);
        drop(client);
        server.end().await;
    }

    async fn upgraded(address: SocketAddr) -> TcpStream {
        let mut client = TcpStream::connect(address).await.expect("connect");
        client
            .write_all(
                b"GET /echo HTTP/1.1\r\nHost: x\r\nConnection: upgrade\r\nUpgrade: echo\r\n\r\n",
            )
            .await
            .expect("write");
        let head = read_until(&mut client, "\r\n\r\n").await;
        assert!(head.starts_with("HTTP/1.1 101 "), "{head}");
        client
    }

    #[rstest]
    #[case::without_h2c(false)]
    #[case::with_h2c(true)]
    #[tokio::test(start_paused = true)]
    async fn an_upgraded_connection_has_no_limit_of_the_listener(#[case] h2c: bool) {
        let server = start(
            &Ends::default(),
            ListenLimits::api(h2c, DEFAULT_DRAIN).with_streams(),
        )
        .await;
        let mut client = upgraded(server.address).await;
        for text in ["one", "two"] {
            tokio::time::sleep(WRITE_TIMEOUT.saturating_add(IDLE_TIMEOUT)).await;
            client.write_all(text.as_bytes()).await.expect("write");
            read_until(&mut client, text).await;
        }
        drop(client);
        server.end().await;
    }

    /// An upgraded connection belongs to its handler: it holds no place among the `maxConnections` of the listener and
    /// the stop neither waits for it nor closes it.
    #[rstest]
    #[case::without_h2c(false)]
    #[case::with_h2c(true)]
    #[tokio::test(start_paused = true)]
    async fn an_upgraded_connection_is_left_to_its_handler(#[case] h2c: bool) {
        let listener = TcpListener::bind("127.0.0.1:0").await.expect("bind");
        let connections = Arc::new(Connections::new(NonZeroUsize::new(1)));
        let limits = ListenLimits::api(h2c, DEFAULT_DRAIN).with_streams();
        let ends = Ends::default();
        let server = start_counted(listener, Arc::clone(&connections), &ends, limits);
        let mut client = upgraded(server.address).await;
        let mut second = ask(server.address, "/ok").await;
        read_until(&mut second, "ok").await;
        drop(second);
        let began = tokio::time::Instant::now();
        server.end().await;
        assert!(began.elapsed() < SECOND, "h2c {h2c}: {:?}", began.elapsed());
        client.write_all(b"still").await.expect("write");
        read_until(&mut client, "still").await;
    }

    /// A connection whose client takes little at a time: what it does not read stays with the relay.
    async fn narrow(address: SocketAddr) -> TcpStream {
        let socket = tokio::net::TcpSocket::new_v4().expect("socket");
        socket.set_recv_buffer_size(4096).expect("buffer");
        socket.connect(address).await.expect("connect")
    }

    /// Every frame has a limit of its own, so a client that is slow and never stops keeps its stream, however long the
    /// backlog stays.
    #[rstest]
    #[tokio::test(start_paused = true)]
    async fn a_slow_client_that_keeps_reading_keeps_its_stream_over_http1() {
        let (ends, mut cut) = Ends::watched();
        let server = start_narrow(
            &ends,
            ListenLimits::api(false, DEFAULT_DRAIN).with_streams(),
        );
        let mut client = narrow(server.address).await;
        send(&mut client, "/flood").await;
        let mut part = vec![0_u8; 1 << 15];
        for round in 0..STREAM_WRITE_TIMEOUT.as_secs().saturating_mul(3) {
            client.read_exact(&mut part).await.expect("still open");
            tokio::time::sleep(SECOND).await;
            assert_eq!(
                cut.try_recv(),
                Err(TryRecvError::Empty),
                "cut in round {round}"
            );
        }
        let began = tokio::time::Instant::now();
        let held = cut.await.expect("cut once it stops").duration_since(began);
        assert!(held <= STREAM_WRITE_TIMEOUT, "{held:?}");
        drop(client);
        server.end().await;
    }

    /// Windows wide open and a socket that takes nothing: what the stream sent waits in the connection, under the same
    /// limit.
    #[rstest]
    #[tokio::test(start_paused = true)]
    async fn a_quiet_http2_stream_whose_socket_takes_nothing_is_cut_at_the_limit_of_one_write() {
        let (ends, events, cut) = Ends::fed();
        let server = start_narrow(&ends, ListenLimits::api(true, DEFAULT_DRAIN).with_streams());
        let (body, connection) = quiet_h2(server.address, "/events").await;
        // from here on the connection is not polled: nothing more is read from the socket
        let began = tokio::time::Instant::now();
        events
            .send(Bytes::from(vec![b'x'; 300 * 1024]))
            .await
            .expect("open");
        let held = cut
            .await
            .expect("the body is dropped")
            .duration_since(began);
        assert!(held >= STREAM_WRITE_TIMEOUT, "{held:?}");
        assert!(held < SHORT_WRITE, "{held:?}");
        drop((body, connection, events));
        server.end().await;
    }

    /// The stream ends while its last data is still queued for a socket that takes nothing: the limit stays.
    #[rstest]
    #[tokio::test(start_paused = true)]
    async fn an_ended_http2_stream_keeps_the_limit_of_the_socket_for_what_is_still_queued() {
        let (ends, events, ended) = Ends::fed();
        let server = start_narrow(&ends, ListenLimits::api(true, DEFAULT_DRAIN).with_streams());
        let (mut body, connection) = quiet_h2(server.address, "/events").await;
        let length = 300 * 1024;
        events
            .send(Bytes::from(vec![b'x'; length]))
            .await
            .expect("open");
        drop(events);
        ended.await.expect("the body is dropped");
        // nothing is read for longer than one write may take
        tokio::time::sleep(SHORT_WRITE).await;
        tokio::spawn(connection);
        let mut seen = 0_usize;
        while let Some(Ok(data)) = body.data().await {
            body.flow_control()
                .release_capacity(data.len())
                .expect("window");
            seen = seen.saturating_add(data.len());
        }
        assert!(seen < length, "the connection was not closed: {seen}");
        server.end().await;
    }

    /// The descriptors of this process that are the server's side of `client`.
    fn descriptors_of(client: &TcpStream) -> usize {
        let port = |address: std::io::Result<SocketAddr>| {
            format!(":{:04X}", address.expect("address").port())
        };
        let (server, own) = (port(client.peer_addr()), port(client.local_addr()));
        let table = std::fs::read_to_string("/proc/net/tcp").expect("table");
        let inode = table
            .lines()
            .map(|line| line.split_whitespace().collect::<Vec<_>>())
            .find(|fields| fields[1].ends_with(&server) && fields[2].ends_with(&own))
            .map(|fields| format!("socket:[{}]", fields[9]))
            .expect("the socket of the server");
        std::fs::read_dir("/proc/self/fd")
            .expect("descriptors")
            .filter_map(|entry| std::fs::read_link(entry.ok()?.path()).ok())
            .filter(|link| link.as_os_str() == inode.as_str())
            .count()
    }

    #[rstest]
    #[case::without_h2c(false)]
    #[case::with_h2c(true)]
    #[tokio::test(start_paused = true)]
    async fn an_upgraded_connection_holds_one_descriptor(#[case] h2c: bool) {
        let server = start(
            &Ends::default(),
            ListenLimits::api(h2c, DEFAULT_DRAIN).with_streams(),
        )
        .await;
        let client = upgraded(server.address).await;
        assert_eq!(descriptors_of(&client), 1, "h2c {h2c}");
        drop(client);
        server.end().await;
    }

    /// Where HTTP/2 over cleartext is off it stays off, with and without streams.
    #[rstest]
    #[tokio::test(start_paused = true)]
    async fn an_http1_listener_does_not_take_the_preface_of_http2() {
        let plain = ListenLimits::api(false, DEFAULT_DRAIN);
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

    #[derive(Clone, Copy)]
    enum Closer {
        /// The write limit of the stream, with the client still there.
        WriteLimit,
        Client,
    }

    /// A connection that carries a stream holds one place among the `maxConnections` of its listener until its socket
    /// is closed, whoever closes it.
    #[rstest]
    #[case::a_stalled_stream("/flood", Closer::WriteLimit)]
    #[case::a_stream_left_by_its_client("/flood", Closer::Client)]
    #[tokio::test(start_paused = true)]
    async fn a_stream_holds_one_place_of_a_listener_until_its_connection_closes(
        #[case] path: &str,
        #[case] closer: Closer,
    ) {
        let listener = TcpListener::bind("127.0.0.1:0").await.expect("bind");
        let connections = Arc::new(Connections::new(NonZeroUsize::new(1)));
        let (ends, cut) = Ends::watched();
        let limits = ListenLimits::api(false, DEFAULT_DRAIN).with_streams();
        let server = start_counted(listener, Arc::clone(&connections), &ends, limits);
        // never read, only seen to have begun
        let first = ask(server.address, path).await;
        first.readable().await.expect("answered");
        assert_eq!(connections.open(), 1);
        let mut second = ask(server.address, "/ok").await;
        let mut byte = [0_u8; 1];
        let early = tokio::time::timeout(SECOND, second.peek(&mut byte)).await;
        assert!(early.is_err(), "served over the limit");
        assert_eq!(connections.open(), 1);
        let held = match closer {
            Closer::WriteLimit => {
                cut.await.expect("the body is dropped");
                Some(first)
            }
            Closer::Client => {
                drop(first);
                None
            }
        };
        read_until(&mut second, "ok").await;
        assert_eq!(connections.open(), 1, "the second alone");
        drop((second, held));
        server.end().await;
        assert_eq!(connections.open(), 0);
    }

    /// The body of a stream is dropped, and with it all the handler put into it, when the client leaves.
    #[rstest]
    #[case::http_1(false)]
    #[case::http_2(true)]
    #[tokio::test]
    async fn the_body_of_a_stream_ends_with_its_client(#[case] h2: bool) {
        let (ends, events, ended) = Ends::fed();
        let server = start(&ends, ListenLimits::api(h2, DEFAULT_DRAIN).with_streams()).await;
        if h2 {
            let (send, body) = ask_h2(server.address, "/events").await;
            drop((send, body));
        } else {
            let mut client = ask(server.address, "/events").await;
            read_until(&mut client, "\r\n\r\n").await;
            drop(client);
        }
        tokio::time::timeout(semaffore_testhelpers::test_timeout(), ended)
            .await
            .expect("the server sees the client leave")
            .expect("dropped");
        drop(events);
        server.end().await;
    }
}
