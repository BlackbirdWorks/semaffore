//! The time limits, the drain bound and the protocols of a plain listener, and the sniff of plain HTTP on a TLS port.
//! Go rows: `server_lifecycle_test.go` (read header, read, write, idle timeouts; the hard stop; h2c). The clock is the
//! mock clock of the runtime (`start_paused`): a limit is crossed by waiting, never by sleeping.

#[cfg(test)]
mod rows {
    use std::future::pending;
    use std::net::SocketAddr;
    use std::pin::Pin;
    use std::sync::Arc;
    use std::sync::atomic::{AtomicUsize, Ordering};
    use std::task::{Context, Poll};
    use std::time::Duration;

    use axum::Router;
    use axum::routing::{get, post};
    use futures_util::StreamExt;
    use rstest::rstest;
    use semaffore_http::{
        DEFAULT_DRAIN, IDLE_TIMEOUT, ListenLimits, READ_HEADER_TIMEOUT, READ_TIMEOUT,
        WRITE_TIMEOUT, serve_any, speaks_http,
    };
    use semaffore_testhelpers::{capture_logs, within_test_timeout};
    use tokio::io::{AsyncRead, AsyncReadExt, AsyncWriteExt, ReadBuf};
    use tokio::net::{TcpListener, TcpStream};
    use tokio::sync::oneshot;

    /// An answer far larger than the socket buffers of both sides.
    const BIG: usize = 64 << 20;

    const HEADERS: &str = "GET /ok HTTP/1.1\r\nHost: x\r\n\r\n";

    /// Tells its channel when the handler it sits in is dropped.
    struct Dropped(Option<oneshot::Sender<()>>);

    impl Drop for Dropped {
        fn drop(&mut self) {
            if let Some(tx) = self.0.take() {
                let _ = tx.send(());
            }
        }
    }

    fn routes() -> Router {
        Router::new()
            .route("/ok", get(|| async { "ok" }))
            .route(
                "/trickle",
                get(|| async {
                    let head = futures_util::stream::once(std::future::ready(Ok::<
                        _,
                        std::convert::Infallible,
                    >(
                        axum::body::Bytes::from("a"),
                    )));
                    axum::body::Body::from_stream(head.chain(futures_util::stream::pending()))
                }),
            )
            .route(
                "/sink",
                post(|body: axum::body::Bytes| async move { body.len().to_string() }),
            )
            .route("/big", get(|| async { vec![b'a'; BIG] }))
            .route("/stuck", get(|| async { pending::<&'static str>().await }))
    }

    struct Running {
        address: SocketAddr,
        stop: oneshot::Sender<()>,
        task: tokio::task::JoinHandle<()>,
    }

    impl Running {
        /// Stops the listener and waits for its end.
        async fn end(self) {
            drop(self.stop);
            self.task.await.expect("ends");
        }
    }

    async fn send(client: &mut TcpStream, bytes: &[u8]) {
        client.write_all(bytes).await.expect("write");
    }

    /// A connection to `address` that has sent `bytes`.
    async fn sent(address: SocketAddr, bytes: &[u8]) -> TcpStream {
        let mut client = connect(address).await;
        send(&mut client, bytes).await;
        client
    }

    async fn start(limits: ListenLimits) -> Running {
        start_with(routes(), limits).await
    }

    async fn start_with(router: Router, limits: ListenLimits) -> Running {
        let listener = TcpListener::bind("127.0.0.1:0").await.expect("bind");
        let address = listener.local_addr().expect("address");
        let (stop, stopped) = oneshot::channel::<()>();
        let task = tokio::spawn(async move {
            let _ = serve_any(listener, router, None, limits, async {
                let _ = stopped.await;
            })
            .await;
        });
        Running {
            address,
            stop,
            task,
        }
    }

    /// What the server sent before it closed the connection.
    async fn until_closed(stream: &mut TcpStream) -> Vec<u8> {
        let mut seen = Vec::new();
        let _ = stream.read_to_end(&mut seen).await;
        seen
    }

    async fn connect(address: SocketAddr) -> TcpStream {
        TcpStream::connect(address).await.expect("connect")
    }

    /// Whether the connection is still open after `wait` (nothing arrived, no end).
    async fn still_open(stream: &mut TcpStream, wait: Duration) -> bool {
        let mut byte = [0_u8; 1];
        tokio::time::timeout(wait, stream.read(&mut byte))
            .await
            .is_err()
    }

    #[rstest]
    #[tokio::test(start_paused = true)]
    async fn a_client_that_stops_inside_the_headers_is_cut_with_no_status() {
        let server = start(ListenLimits::api(false, DEFAULT_DRAIN)).await;
        let mut client = connect(server.address).await;
        send(&mut client, b"GET /ok HTTP/1.1\r\nHost: x\r\n").await;
        let seen = tokio::time::timeout(
            READ_HEADER_TIMEOUT.saturating_add(Duration::from_secs(1)),
            until_closed(&mut client),
        )
        .await
        .expect("closed at the header limit");
        assert!(seen.is_empty(), "no status: {seen:?}");
        server.end().await;
    }

    #[rstest]
    #[tokio::test(start_paused = true)]
    async fn a_body_that_is_not_finished_in_the_read_time_is_answered_400_and_closed() {
        let server = start(ListenLimits::api(false, DEFAULT_DRAIN)).await;
        let mut client = connect(server.address).await;
        send(
            &mut client,
            b"POST /sink HTTP/1.1\r\nHost: x\r\nContent-Length: 10\r\n\r\nabc",
        )
        .await;
        assert!(
            still_open(
                &mut client,
                READ_TIMEOUT.saturating_sub(Duration::from_secs(1))
            )
            .await
        );
        let seen = tokio::time::timeout(Duration::from_secs(2), until_closed(&mut client))
            .await
            .expect("closed at the read limit");
        answered_400_and_closed(&seen);
        server.end().await;
    }

    #[rstest]
    #[tokio::test(start_paused = true)]
    async fn a_response_that_is_not_written_in_the_write_time_cuts_the_connection_on_the_api_only()
    {
        let api = start(ListenLimits::api(false, DEFAULT_DRAIN)).await;
        let mut client = connect(api.address).await;
        send(&mut client, b"GET /stuck HTTP/1.1\r\nHost: x\r\n\r\n").await;
        assert!(
            still_open(
                &mut client,
                WRITE_TIMEOUT.saturating_sub(Duration::from_secs(1))
            )
            .await
        );
        let seen = tokio::time::timeout(Duration::from_secs(2), until_closed(&mut client))
            .await
            .expect("closed at the write limit");
        assert!(seen.is_empty(), "no status, no 408: {seen:?}");
        api.end().await;

        let ops = start(ListenLimits::ops(false, DEFAULT_DRAIN)).await;
        let mut client = connect(ops.address).await;
        send(&mut client, b"GET /stuck HTTP/1.1\r\nHost: x\r\n\r\n").await;
        assert!(
            still_open(&mut client, WRITE_TIMEOUT.saturating_mul(5)).await,
            "the ops listener has no write limit"
        );
        ops.end().await;
    }

    /// Reads to the end of the connection, whatever way it ends; the bytes read.
    async fn drain(stream: &mut TcpStream) -> usize {
        let mut total = 0_usize;
        let mut chunk = vec![0_u8; 1 << 16];
        while let Ok(count) = stream.read(&mut chunk).await {
            if count == 0 {
                break;
            }
            total = total.saturating_add(count);
        }
        total
    }

    /// Reads the response head, then counts the body bytes until `BIG` or the end of the connection.
    async fn body_len(stream: &mut TcpStream) -> usize {
        let mut head = Vec::new();
        let mut chunk = vec![0_u8; 1 << 16];
        let mut body = 0_usize;
        let mut in_body = false;
        while body < BIG {
            let Ok(count) = stream.read(&mut chunk).await else {
                break;
            };
            if count == 0 {
                break;
            }
            let data = chunk.get(..count).unwrap_or_default();
            if in_body {
                body = body.saturating_add(count);
                continue;
            }
            head.extend_from_slice(data);
            if let Some(end) = head.windows(4).position(|w| w == b"\r\n\r\n") {
                in_body = true;
                body = head.len().saturating_sub(end.saturating_add(4));
            }
        }
        body
    }

    #[rstest]
    #[tokio::test(start_paused = true)]
    async fn a_body_that_starts_late_gets_only_what_is_left_of_the_whole_request_time() {
        let server = start(ListenLimits::api(false, DEFAULT_DRAIN)).await;
        let mut client = connect(server.address).await;
        let slow = Duration::from_secs(9);
        send(
            &mut client,
            b"POST /sink HTTP/1.1\r\nHost: x\r\nContent-Length: 10\r\n",
        )
        .await;
        // the paused clock: the sleep moves the time of the server, it waits for nothing
        tokio::time::sleep(slow).await;
        send(&mut client, b"\r\nabc").await;
        // the 30 seconds count from the first byte of the request: 21 seconds are left, not 30
        let left = READ_TIMEOUT.saturating_sub(slow);
        assert!(
            still_open(&mut client, left.saturating_sub(Duration::from_secs(2))).await,
            "the connection lives until the whole-request limit"
        );
        let seen = tokio::time::timeout(Duration::from_secs(4), until_closed(&mut client))
            .await
            .expect("closed at the whole-request limit, not 30 seconds after the headers");
        answered_400_and_closed(&seen);
        server.end().await;
    }

    /// Over HTTP/2 the stream gets the 400 and the connection serves on, as the Go `http2` server.
    #[rstest]
    #[tokio::test(start_paused = true)]
    async fn an_h2_body_that_is_late_is_answered_400_and_the_connection_stays() {
        let server = start(ListenLimits::api(true, DEFAULT_DRAIN)).await;
        let began = tokio::time::Instant::now();
        let (send, connection) = h2::client::Builder::new()
            .handshake::<_, axum::body::Bytes>(prompt(server.address).await)
            .await
            .expect("handshake");
        let connection = tokio::spawn(connection);
        let request = axum::http::Request::post("http://x/sink")
            .body(())
            .expect("request");
        let mut send = send.ready().await.expect("ready");
        let (response, mut body) = send.send_request(request, false).expect("send");
        body.send_data(axum::body::Bytes::from_static(b"abc"), false)
            .expect("data");
        let response = response.await.expect("an answer, not a reset");
        assert_eq!(response.status(), 400);
        assert!(began.elapsed() >= READ_TIMEOUT, "not before the limit");
        let request = axum::http::Request::get("http://x/ok")
            .body(())
            .expect("request");
        let (response, _) = send
            .ready()
            .await
            .expect("ready")
            .send_request(request, true)
            .expect("send");
        assert_eq!(response.await.expect("still served").status(), 200);
        connection.abort();
        server.end().await;
    }

    fn answered_400_and_closed(seen: &[u8]) {
        let seen = String::from_utf8_lossy(seen);
        assert!(seen.starts_with("HTTP/1.1 400 "), "{seen}");
        assert!(seen.contains("\r\nconnection: close\r\n"), "{seen}");
    }

    #[rstest]
    #[tokio::test(start_paused = true)]
    async fn a_response_body_that_the_client_does_not_read_is_cut_at_the_write_time() {
        let server = start(ListenLimits::api(false, DEFAULT_DRAIN)).await;
        let mut client = connect(server.address).await;
        send(&mut client, b"GET /big HTTP/1.1\r\nHost: x\r\n\r\n").await;
        // the paused clock: this moves past the write limit, it waits for nothing
        tokio::time::sleep(WRITE_TIMEOUT.saturating_add(Duration::from_secs(1))).await;
        let got = tokio::time::timeout(Duration::from_secs(5), drain(&mut client))
            .await
            .expect("the connection is closed");
        assert!(got < BIG, "the body was cut, got {got} of {BIG} bytes");
        server.end().await;
    }

    #[rstest]
    #[tokio::test(start_paused = true)]
    async fn a_reader_that_is_slow_but_finishes_inside_the_write_time_gets_the_whole_body() {
        let server = start(ListenLimits::api(false, DEFAULT_DRAIN)).await;
        let mut client = connect(server.address).await;
        send(&mut client, b"GET /big HTTP/1.1\r\nHost: x\r\n\r\n").await;
        // the paused clock: the reader starts inside the write limit, nothing is waited for
        tokio::time::sleep(WRITE_TIMEOUT.saturating_sub(Duration::from_secs(10))).await;
        let got = tokio::time::timeout(Duration::from_secs(5), body_len(&mut client))
            .await
            .expect("read");
        assert_eq!(got, BIG, "the body is whole");
        server.end().await;
    }

    /// Real time with a short limit: the paused clock jumps over socket reads, so it cannot say when a reset arrived.
    #[rstest]
    #[tokio::test]
    async fn an_h2_response_body_that_stalls_is_reset_at_the_write_time() {
        let write = Duration::from_secs(3);
        let server = start(ListenLimits {
            write: Some(write),
            ..ListenLimits::api(true, DEFAULT_DRAIN)
        })
        .await;
        // the client timeout is far past the server limit, so only the server can end the stream
        let client = http_client(true);
        let began = tokio::time::Instant::now();
        let mut response = client
            .get(format!("http://{}/trickle", server.address))
            .send()
            .await
            .expect("head");
        assert_eq!(response.version(), reqwest::Version::HTTP_2);
        assert_eq!(
            response.chunk().await.expect("first").as_deref(),
            Some(b"a".as_slice())
        );
        let early = tokio::time::timeout(Duration::from_secs(1), response.chunk()).await;
        assert!(early.is_err(), "the stream is open before the limit");
        let next = tokio::time::timeout(Duration::from_secs(10), response.chunk())
            .await
            .expect("the stream ends at the write limit, it does not hang");
        assert!(next.is_err(), "the stream was reset: {next:?}");
        assert!(
            began.elapsed() >= write,
            "not before the limit: {:?}",
            began.elapsed()
        );
        server.end().await;
    }

    /// Whether the connection is still open after `wait`: a read that ends with no bytes or an error is a close.
    async fn open_after(stream: &mut TcpStream, wait: Duration) -> bool {
        let mut chunk = [0_u8; 256];
        let deadline = tokio::time::Instant::now()
            .checked_add(wait)
            .expect("deadline");
        loop {
            match tokio::time::timeout_at(deadline, stream.read(&mut chunk)).await {
                Err(_) => return true,
                Ok(Ok(0) | Err(_)) => return false,
                Ok(Ok(_)) => {}
            }
        }
    }

    #[rstest]
    #[tokio::test(start_paused = true)]
    async fn an_idle_h2c_connection_whose_preface_came_in_pieces_is_not_cut_at_the_header_time() {
        let server = start(ListenLimits::api(true, DEFAULT_DRAIN)).await;
        let mut client = connect(server.address).await;
        send(&mut client, b"PR").await;
        assert!(open_after(&mut client, Duration::from_secs(1)).await);
        send(&mut client, b"I * HTTP/2.0\r\n\r\nSM\r\n\r\n").await;
        // an empty SETTINGS frame, then silence
        send(&mut client, &[0, 0, 0, 4, 0, 0, 0, 0, 0]).await;
        assert!(
            open_after(
                &mut client,
                READ_HEADER_TIMEOUT.saturating_add(Duration::from_secs(5))
            )
            .await,
            "open past the header time"
        );
        // a PING keeps the connection in use and is answered
        send(
            &mut client,
            &[0, 0, 8, 6, 0, 0, 0, 0, 0, 1, 2, 3, 4, 5, 6, 7, 8],
        )
        .await;
        assert!(
            open_after(
                &mut client,
                READ_HEADER_TIMEOUT.saturating_add(Duration::from_secs(5))
            )
            .await
        );
        server.end().await;
    }

    /// `net/http` waits 2 seconds for the whole first SETTINGS frame: its header alone does not end the wait.
    #[rstest]
    #[tokio::test(start_paused = true)]
    async fn an_h2c_first_settings_frame_without_its_payload_is_closed() {
        let server = start(ListenLimits::api(true, DEFAULT_DRAIN)).await;
        let mut client = connect(server.address).await;
        send(&mut client, b"PRI * HTTP/2.0\r\n\r\nSM\r\n\r\n").await;
        // a SETTINGS frame of 6 bytes, of which none comes
        send(&mut client, &[0, 0, 6, 4, 0, 0, 0, 0, 0]).await;
        assert!(!open_after(&mut client, Duration::from_secs(5)).await);
        server.end().await;
    }

    #[rstest]
    #[tokio::test(start_paused = true)]
    async fn a_kept_alive_connection_that_stays_silent_is_closed_after_the_idle_time() {
        let server = start(ListenLimits::api(false, DEFAULT_DRAIN)).await;
        let mut client = connect(server.address).await;
        send(&mut client, HEADERS.as_bytes()).await;
        let mut answer = [0_u8; 256];
        let count = client.read(&mut answer).await.expect("read");
        assert!(
            answer
                .get(..count)
                .is_some_and(|got| got.starts_with(b"HTTP/1.1 200"))
        );
        assert!(
            still_open(
                &mut client,
                IDLE_TIMEOUT.saturating_sub(Duration::from_secs(1))
            )
            .await
        );
        let seen = tokio::time::timeout(Duration::from_secs(2), until_closed(&mut client))
            .await
            .expect("closed at the idle limit");
        assert_eq!(seen, Vec::<u8>::new());
        server.end().await;
    }

    /// One finished keep-alive request on `client`.
    async fn one_request(client: &mut TcpStream) {
        send(client, HEADERS.as_bytes()).await;
        let mut answer = [0_u8; 256];
        let count = client.read(&mut answer).await.expect("read");
        assert!(
            answer
                .get(..count)
                .is_some_and(|got| got.starts_with(b"HTTP/1.1 200"))
        );
    }

    #[rstest]
    #[tokio::test(start_paused = true)]
    async fn a_second_request_after_a_long_idle_time_is_served() {
        let server = start(ListenLimits::api(false, DEFAULT_DRAIN)).await;
        let mut client = connect(server.address).await;
        one_request(&mut client).await;
        assert!(still_open(&mut client, Duration::from_secs(100)).await);
        one_request(&mut client).await;
        server.end().await;
    }

    #[rstest]
    #[tokio::test(start_paused = true)]
    async fn a_slow_header_after_an_idle_time_is_cut_ten_seconds_after_its_first_byte() {
        let server = start(ListenLimits::api(false, DEFAULT_DRAIN)).await;
        let mut client = connect(server.address).await;
        one_request(&mut client).await;
        assert!(still_open(&mut client, Duration::from_secs(100)).await);
        send(&mut client, b"GET /ok HTTP/1.1\r\n").await;
        assert!(
            still_open(
                &mut client,
                READ_HEADER_TIMEOUT.saturating_sub(Duration::from_secs(1))
            )
            .await
        );
        let seen = tokio::time::timeout(Duration::from_secs(2), until_closed(&mut client))
            .await
            .expect("closed at the header limit");
        assert!(seen.is_empty(), "no status: {seen:?}");
        server.end().await;
    }

    #[rstest]
    #[tokio::test(start_paused = true)]
    async fn a_stuck_request_does_not_hold_the_stop_past_the_drain_bound() {
        let bound = Duration::from_secs(7);
        let server = start(ListenLimits::api(false, bound)).await;
        let mut client = connect(server.address).await;
        send(&mut client, b"GET /stuck HTTP/1.1\r\nHost: x\r\n\r\n").await;
        assert!(still_open(&mut client, Duration::from_secs(1)).await);
        let _ = server.stop.send(());
        tokio::time::timeout(bound.saturating_add(Duration::from_secs(1)), server.task)
            .await
            .expect("the listener ends at the bound")
            .expect("task");
        assert_eq!(until_closed(&mut client).await, Vec::<u8>::new());
    }

    #[rstest]
    #[tokio::test]
    async fn the_stop_aborts_the_handler_of_an_h2_stream() {
        let (dropped, gone) = oneshot::channel::<()>();
        let guard = Arc::new(std::sync::Mutex::new(Some(Dropped(Some(dropped)))));
        let entered = Arc::new(tokio::sync::Notify::new());
        let router = Router::new().route(
            "/held",
            get({
                let entered = Arc::clone(&entered);
                move || {
                    let held = guard.lock().ok().and_then(|mut slot| slot.take());
                    let entered = Arc::clone(&entered);
                    async move {
                        let _held = held;
                        entered.notify_one();
                        pending::<&'static str>().await
                    }
                }
            }),
        );
        let bound = Duration::from_millis(300);
        // only how long to wait before an event is called missing; below the server's write timeout, which would drop
        // the handler by itself
        let ceiling = Duration::from_secs(30);
        let server = start_with(router, ListenLimits::api(true, bound)).await;
        let url = format!("http://{}/held", server.address);
        // no client timeout: one would reset the stream and drop the handler with no help from the stop
        let client = reqwest::Client::builder()
            .http2_prior_knowledge()
            .build()
            .expect("client");
        let request = tokio::spawn(async move { client.get(&url).send().await });
        tokio::time::timeout(ceiling, entered.notified())
            .await
            .expect("the handler runs");
        let _ = server.stop.send(());
        tokio::time::timeout(ceiling, server.task)
            .await
            .expect("the listener ends at the bound")
            .expect("task");
        tokio::time::timeout(ceiling, gone)
            .await
            .expect("the handler future is dropped with the connection")
            .expect("signalled");
        request.abort();
    }

    #[rstest]
    #[tokio::test(start_paused = true)]
    async fn an_h2_peer_that_ignores_the_goaway_does_not_hold_the_stop_past_the_drain_bound() {
        let bound = Duration::from_secs(7);
        let server = start(ListenLimits::api(true, bound)).await;
        let mut client = connect(server.address).await;
        // the preface and an empty SETTINGS frame; the peer never answers a ping and never closes
        send(
            &mut client,
            b"PRI * HTTP/2.0\r\n\r\nSM\r\n\r\n\x00\x00\x00\x04\x00\x00\x00\x00\x00",
        )
        .await;
        // the settings of the server: it has taken the connection
        let mut first = [0_u8; 64];
        assert!(client.read(&mut first).await.expect("read") > 0);
        let _ = server.stop.send(());
        tokio::time::timeout(bound.saturating_add(Duration::from_secs(1)), server.task)
            .await
            .expect("the listener ends at the bound")
            .expect("task");
    }

    /// `:method`, `:scheme`, `:authority`, `:path` and the `accept` of the client count too.
    #[rstest]
    #[case::values_500(495, 0, 200)]
    #[case::values_501(496, 0, 431)]
    #[case::announced_trailers_500(0, 500, 200)]
    #[case::announced_trailers_501(0, 501, 431)]
    #[tokio::test]
    async fn an_h2_request_with_more_than_500_header_values_is_answered_431_before_the_handler(
        #[case] fields: usize,
        #[case] announced: usize,
        #[case] status: u16,
    ) {
        const REFUSED: &str = "<h1>HTTP Error 431</h1><p>Request Header Field(s) Too Large</p>";
        let reached = Arc::new(AtomicUsize::new(0));
        let counter = Arc::clone(&reached);
        let router = Router::new().route(
            "/ok",
            get(move || {
                counter.fetch_add(1, Ordering::Relaxed);
                async { "ok" }
            }),
        );
        let server = start_with(router, ListenLimits::api(true, DEFAULT_DRAIN)).await;
        let mut headers = reqwest::header::HeaderMap::new();
        for _ in 0..fields {
            headers.append("x-a", reqwest::header::HeaderValue::from_static("1"));
        }
        if announced > 0 {
            let names = vec!["x-t"; announced].join(",");
            headers.insert(reqwest::header::TRAILER, names.parse().expect("value"));
        }
        let answer = http_client(true)
            .get(format!("http://{}/ok", server.address))
            .headers(headers)
            .send()
            .await
            .expect("answer");
        let got = (answer.status().as_u16(), answer.text().await.expect("body"));
        let served = status == 200;
        let body = if served { "ok" } else { REFUSED };
        assert_eq!(got, (status, body.to_owned()));
        assert_eq!(reached.load(Ordering::Relaxed), usize::from(served));
        server.end().await;
    }

    /// The types of HTTP/2 frames, and the flags that end a header block and a stream (RFC 9113 section 6).
    const HEADERS_FRAME: u8 = 1;
    const RST_STREAM: u8 = 3;
    const GOAWAY: u8 = 7;
    const CONTINUATION: u8 = 9;
    const DATA: u8 = 0;
    const END_STREAM: u8 = 1;
    const END_HEADERS: u8 = 4;

    fn frame(kind: u8, flags: u8, stream: u32, payload: &[u8]) -> Vec<u8> {
        let [_, length @ ..] = u32::try_from(payload.len()).expect("length").to_be_bytes();
        [&length[..], &[kind, flags], &stream.to_be_bytes(), payload].concat()
    }

    /// `GET /stuck`, whose handler never answers: the fields of the static table, then the path as it is.
    fn asks(stream: u32) -> Vec<u8> {
        get_of(stream, "/stuck")
    }

    /// The header block of a request of `path`, with the method as its index in the static table.
    fn block(method: u8, path: &str) -> Vec<u8> {
        let length = u8::try_from(path.len()).expect("a short path");
        [&[method, 0x86, 0x04, length][..], path.as_bytes()].concat()
    }

    fn get_of(stream: u32, path: &str) -> Vec<u8> {
        frame(
            HEADERS_FRAME,
            END_STREAM | END_HEADERS,
            stream,
            &block(0x82, path),
        )
    }

    /// `count` requests, each on a stream of its own.
    fn asked(count: usize) -> impl Iterator<Item = (u32, Vec<u8>)> {
        (1..).step_by(2).take(count).map(|at| (at, asks(at)))
    }

    /// The request `ask` of stream `at`, and its `RST_STREAM(CANCEL)`.
    fn cancelled((at, ask): (u32, Vec<u8>)) -> Vec<u8> {
        [ask, frame(RST_STREAM, 0, at, &[0, 0, 0, 8])].concat()
    }

    fn opened_and_reset(count: usize) -> Vec<u8> {
        asked(count).flat_map(cancelled).collect()
    }

    fn opened(count: usize) -> Vec<u8> {
        asked(count).flat_map(|(_, ask)| ask).collect()
    }

    /// A header block that does not end, in `count` frames of 16,000 bytes.
    fn endless_headers(count: usize) -> Vec<u8> {
        let part = [0, 3, b'x', b'-', b'a', 2, b'1', b'2'].repeat(2000);
        let mut bytes = frame(HEADERS_FRAME, END_STREAM, 1, &part);
        bytes.extend(frame(CONTINUATION, 0, 1, &part).repeat(count));
        bytes
    }

    /// The next frame: its type, its stream and its payload.
    async fn next_frame(client: &mut (impl AsyncRead + Unpin)) -> (u8, u32, Vec<u8>) {
        let mut head = [0_u8; 9];
        client.read_exact(&mut head).await.expect("a frame");
        let [a, b, c, kind, _, stream @ ..] = head;
        let mut payload = vec![0; u32::from_be_bytes([0, a, b, c]).try_into().expect("size")];
        client.read_exact(&mut payload).await.expect("its payload");
        (kind, u32::from_be_bytes(stream), payload)
    }

    /// The type of the first frame that refuses a stream or the connection, and its error code.
    async fn refused(client: &mut TcpStream) -> (u8, u32) {
        loop {
            let (kind, _, payload) = next_frame(client).await;
            if [RST_STREAM, GOAWAY].contains(&kind) {
                // the code ends the first and follows the last stream of the second
                let code = payload.get(if kind == GOAWAY { 4.. } else { 0.. });
                let code = code.and_then(|rest| rest.first_chunk()).expect("a code");
                return (kind, u32::from_be_bytes(*code));
            }
        }
    }

    /// What one connection can ask for without a key is bounded: resets, a header block and the open streams. The error
    /// codes are `ENHANCE_YOUR_CALM` (11) and `REFUSED_STREAM` (7).
    #[rstest]
    #[case::streams_opened_and_reset_at_once(opened_and_reset(300), (GOAWAY, 11))]
    #[case::a_header_block_that_does_not_end(endless_headers(100), (GOAWAY, 11))]
    #[case::one_stream_over_the_limit(opened(251), (RST_STREAM, 7))]
    #[tokio::test]
    async fn an_h2_connection_that_asks_for_too_much_is_refused(
        #[case] bytes: Vec<u8>,
        #[case] want: (u8, u32),
    ) {
        let server = start(ListenLimits::api(true, Duration::ZERO)).await;
        let mut client = connect(server.address).await;
        send(
            &mut client,
            b"PRI * HTTP/2.0\r\n\r\nSM\r\n\r\n\0\0\0\x04\0\0\0\0\0",
        )
        .await;
        // the listener may close while the rest is still on its way
        let _ = client.write_all(&bytes).await;
        let got = within_test_timeout("a refusal", refused(&mut client))
            .await
            .expect("the listener refuses");
        assert_eq!(got, want);
        drop(client);
        server.end().await;
    }

    const PREFACE: &[u8] = b"PRI * HTTP/2.0\r\n\r\nSM\r\n\r\n\0\0\0\x04\0\0\0\0\0";

    /// `MaxConcurrentStreams` of the relay.
    const STREAM_LIMIT: usize = 250;

    /// `/upload` answers with the size of its body and tells `entered` that it has the request; `/stuck` never answers
    /// and counts its starts.
    fn stalled(entered: tokio::sync::mpsc::Sender<()>, started: Arc<AtomicUsize>) -> Router {
        Router::new()
            .route("/ok", get(|| async { "ok" }))
            .route(
                "/upload",
                post(move |body: axum::body::Body| async move {
                    entered.send(()).await.expect("the row listens");
                    let body = axum::body::to_bytes(body, 16).await.expect("body");
                    body.len().to_string()
                }),
            )
            .route(
                "/stuck",
                get(move || {
                    started.fetch_add(1, Ordering::SeqCst);
                    pending::<&'static str>()
                }),
            )
    }

    /// A connection whose stream 1 is an upload that the relay has, with a part of its body.
    async fn uploading(
        address: SocketAddr,
        entered: &mut tokio::sync::mpsc::Receiver<()>,
    ) -> TcpStream {
        let head = frame(HEADERS_FRAME, END_HEADERS, 1, &block(0x83, "/upload"));
        let client = sent(
            address,
            &[PREFACE, &head, &frame(DATA, 0, 1, b"a")].concat(),
        )
        .await;
        within_test_timeout("the upload", entered.recv())
            .await
            .expect("in time")
            .expect("the handler runs");
        client
    }

    /// `count` requests after stream 1 that their client gave up, and then the end of the upload.
    fn given_up_and_the_end(count: usize) -> Vec<u8> {
        let given_up = asked(count.saturating_add(1)).skip(1).flat_map(cancelled);
        given_up.chain(frame(DATA, END_STREAM, 1, b"b")).collect()
    }

    /// The first HEADERS of `stream`, or the first GOAWAY and its code.
    async fn answer_of(client: &mut TcpStream, stream: u32) -> (u8, u32) {
        loop {
            let (kind, at, payload) = next_frame(client).await;
            if kind == HEADERS_FRAME && at == stream {
                return (kind, 0);
            }
            if kind == GOAWAY {
                let code = payload.get(4..).and_then(|rest| rest.first_chunk());
                return (kind, u32::from_be_bytes(*code.expect("a code")));
            }
        }
    }

    /// What a relay that stood still reads at once: requests with their cancels, as many as a client may have open. The
    /// connection stays, the upload in flight is answered and so is a later request.
    #[rstest]
    #[case::twenty(20)]
    #[case::twenty_one(21)]
    #[case::fifty(50)]
    #[case::the_stream_limit(STREAM_LIMIT)]
    #[tokio::test]
    async fn requests_given_up_in_one_read_leave_the_connection(#[case] count: usize) {
        let (entered, mut uploads) = tokio::sync::mpsc::channel(1);
        let router = stalled(entered, Arc::default());
        let server = start_with(router, ListenLimits::api(true, Duration::ZERO)).await;
        let mut client = uploading(server.address, &mut uploads).await;
        send(&mut client, &given_up_and_the_end(count)).await;
        let got = within_test_timeout("the upload's answer", answer_of(&mut client, 1)).await;
        assert_eq!(got.expect("in time"), (HEADERS_FRAME, 0));
        let (later, _) = asked(count.saturating_add(2)).last().expect("a stream");
        send(&mut client, &get_of(later, "/ok")).await;
        let got = within_test_timeout("a later answer", answer_of(&mut client, later)).await;
        assert_eq!(got.expect("in time"), (HEADERS_FRAME, 0));
        drop(client);
        server.end().await;
    }

    /// One more than a client may have open is not a stall of an honest client: the connection ends, and the log says
    /// how many requests it cut.
    #[rstest]
    #[case::one_over_the_stream_limit(STREAM_LIMIT.saturating_add(1))]
    #[tokio::test]
    async fn more_requests_given_up_in_one_read_end_the_connection(#[case] count: usize) {
        let logs = capture_logs();
        let (entered, mut uploads) = tokio::sync::mpsc::channel(1);
        let router = stalled(entered, Arc::default());
        let server = start_with(router, ListenLimits::api(true, Duration::ZERO)).await;
        let mut client = uploading(server.address, &mut uploads).await;
        send(&mut client, &given_up_and_the_end(count)).await;
        let got = within_test_timeout("a refusal", answer_of(&mut client, 1)).await;
        assert_eq!(got.expect("in time"), (GOAWAY, 11));
        within_test_timeout("the close", until_closed(&mut client))
            .await
            .expect("closed");
        let line = "an HTTP/2 connection was ended with ENHANCE_YOUR_CALM, for too many reset streams or header frames in_flight_requests=1";
        assert_eq!(logs.lines_with(line), 1, "{}", logs.text());
        server.end().await;
    }

    /// Opens and resets streams without end, `batch` at a write, until the connection takes no more.
    async fn flood(mut client: tokio::net::tcp::OwnedWriteHalf, batch: usize) {
        let cancels = |from: u32| {
            (from..)
                .step_by(2)
                .take(batch)
                .flat_map(|at| cancelled((at, asks(at))))
                .collect::<Vec<u8>>()
        };
        let step = u32::try_from(batch.saturating_mul(2)).expect("a batch");
        let mut from = 1;
        while client.write_all(&cancels(from)).await.is_ok() {
            from = from.saturating_add(step);
            tokio::task::yield_now().await;
        }
    }

    /// `GET /ok` over a connection of the `h2` client.
    async fn ok_over(client: &h2::client::SendRequest<axum::body::Bytes>) -> u16 {
        let mut client = client.clone().ready().await.expect("ready");
        let request = axum::http::Request::get("http://relay/ok")
            .body(())
            .expect("a request");
        let (answer, _) = client.send_request(request, true).expect("sent");
        answer.await.expect("answered").status().as_u16()
    }

    /// The rapid reset attack: the relay ends the connection after a bounded number of streams and starts no handler
    /// for them, and a second connection is served before, during and after.
    #[rstest]
    #[case::a_flood(1000)]
    #[tokio::test]
    async fn an_endless_flood_of_reset_streams_ends_its_connection_alone(#[case] batch: usize) {
        let logs = capture_logs();
        let started = Arc::new(AtomicUsize::new(0));
        let (entered, _uploads) = tokio::sync::mpsc::channel(1);
        let router = stalled(entered, Arc::clone(&started));
        let server = start_with(router, ListenLimits::api(true, Duration::ZERO)).await;
        let (honest, connection) = h2::client::handshake(connect(server.address).await)
            .await
            .expect("handshake");
        let connection = tokio::spawn(connection);
        assert_eq!(ok_over(&honest).await, 200);

        let (mut read, write) = sent(server.address, PREFACE).await.into_split();
        let writer = tokio::spawn(flood(write, batch));
        let goaway = async {
            loop {
                let (kind, _, payload) = next_frame(&mut read).await;
                if kind == GOAWAY {
                    return payload;
                }
            }
        };
        let both = async { tokio::join!(goaway, ok_over(&honest)) };
        let (payload, during) = within_test_timeout("a refusal", both)
            .await
            .expect("in time");
        assert_eq!(during, 200);
        let (last, code) = payload.split_first_chunk().expect("a last stream");
        assert_eq!(
            code.first_chunk().map(|code| u32::from_be_bytes(*code)),
            Some(11)
        );
        let processed = u32::from_be_bytes(*last);
        let (bound, _) = asked(STREAM_LIMIT.saturating_add(1))
            .last()
            .expect("a stream");
        assert!(processed <= bound, "{processed}");

        within_test_timeout("the end of the flood", writer)
            .await
            .expect("in time")
            .expect("the writer ends");
        assert_eq!(started.load(Ordering::SeqCst), 0);
        let line = "an HTTP/2 connection was ended with ENHANCE_YOUR_CALM, for too many reset streams or header frames in_flight_requests=0";
        assert_eq!(logs.lines_with(line), 1, "{}", logs.text());
        assert_eq!(ok_over(&honest).await, 200);
        drop(honest);
        connection.abort();
        server.end().await;
    }

    /// The answer of `/words`.
    const WORDS: &str = "a body of forty bytes, sent bit by bit.";

    fn words() -> Router {
        Router::new().route("/words", get(|| async { WORDS }))
    }

    type H2Connection = tokio::task::JoinHandle<Result<(), h2::Error>>;

    /// A client whose small writes leave at once: one held back for an acknowledgement is invisible to the paused
    /// clock, which then jumps past it.
    async fn prompt(address: SocketAddr) -> TcpStream {
        let stream = connect(address).await;
        stream.set_nodelay(true).expect("nodelay");
        stream
    }

    /// An HTTP/2 client that gives the server `window` bytes of each stream, and only what it releases after that.
    async fn h2_get(address: SocketAddr, window: u32) -> (h2::RecvStream, H2Connection) {
        let (send, connection) = h2::client::Builder::new()
            .initial_window_size(window)
            .handshake::<_, axum::body::Bytes>(prompt(address).await)
            .await
            .expect("handshake");
        let connection = tokio::spawn(connection);
        let request = axum::http::Request::get("http://x/words")
            .body(())
            .expect("request");
        let (response, _) = send
            .ready()
            .await
            .expect("ready")
            .send_request(request, true)
            .expect("send");
        let body = response.await.expect("head").into_body();
        (body, connection)
    }

    #[rstest]
    #[case::no_window_at_all(0)]
    #[case::a_window_smaller_than_the_answer(5)]
    #[tokio::test(start_paused = true)]
    async fn an_h2_answer_that_gets_no_window_is_reset_at_the_write_time_and_frees_the_connection(
        #[case] window: u32,
    ) {
        let server = start_with(words(), ListenLimits::api(true, DEFAULT_DRAIN)).await;
        let began = tokio::time::Instant::now();
        let (mut body, connection) = h2_get(server.address, window).await;
        let mut got = 0_usize;
        let error = loop {
            match body.data().await {
                Some(Ok(data)) => got = got.saturating_add(data.len()),
                Some(Err(error)) => break error,
                None => panic!("the answer ended whole"),
            }
        };
        assert_eq!(
            (error.is_reset(), error.reason()),
            (true, Some(h2::Reason::CANCEL)),
            "the stream alone is reset"
        );
        assert!(got <= usize::try_from(window).expect("small"));
        assert!(began.elapsed() >= WRITE_TIMEOUT);
        // no request is open any more, so the idle limit closes the connection
        connection.await.expect("task").expect("closed");
        assert!(began.elapsed() >= WRITE_TIMEOUT.saturating_add(IDLE_TIMEOUT));
        server.end().await;
    }

    /// The handler moves the paused clock on before it waits, so the limit inside the stream cannot take its deadline
    /// from the time it is first polled: the stream task would then end it first, and `h2` would send `CANCEL`.
    #[rstest]
    #[tokio::test(start_paused = true)]
    async fn an_h2_handler_still_running_at_the_write_time_is_reset_with_internal_error() {
        let router = Router::new().route(
            "/slow",
            get(|| async {
                tokio::time::advance(Duration::from_secs(1)).await;
                pending::<&'static str>().await
            }),
        );
        let server = start_with(router, ListenLimits::api(true, DEFAULT_DRAIN)).await;
        let began = tokio::time::Instant::now();
        let (send, connection) = h2::client::Builder::new()
            .handshake::<_, axum::body::Bytes>(prompt(server.address).await)
            .await
            .expect("handshake");
        let connection = tokio::spawn(connection);
        let request = axum::http::Request::get("http://x/slow")
            .body(())
            .expect("request");
        let (response, _) = send
            .ready()
            .await
            .expect("ready")
            .send_request(request, true)
            .expect("send");
        let error = response.await.expect_err("no answer");
        assert_eq!(
            (error.is_reset(), error.reason()),
            (true, Some(h2::Reason::INTERNAL_ERROR))
        );
        assert!(began.elapsed() >= WRITE_TIMEOUT, "not before the limit");
        connection.abort();
        server.end().await;
    }

    #[rstest]
    #[tokio::test(start_paused = true)]
    async fn a_slow_h2_client_that_keeps_giving_window_gets_the_whole_answer() {
        let server = start_with(words(), ListenLimits::api(true, DEFAULT_DRAIN)).await;
        let began = tokio::time::Instant::now();
        let (mut body, connection) = h2_get(server.address, 5).await;
        let mut got = Vec::new();
        while let Some(data) = body.data().await {
            let data = data.expect("not cut");
            got.extend_from_slice(&data);
            // the paused clock: the client takes its time, inside the write limit
            tokio::time::advance(Duration::from_secs(4)).await;
            body.flow_control()
                .release_capacity(data.len())
                .expect("window");
        }
        assert_eq!(got, WORDS.as_bytes());
        assert!(began.elapsed() >= Duration::from_secs(28), "it was slow");
        connection.abort();
        server.end().await;
    }

    #[rstest]
    #[tokio::test(start_paused = true)]
    async fn an_h2_peer_that_stays_after_the_idle_goaway_is_closed_a_second_later() {
        let idle = Duration::from_secs(7);
        let server = start(ListenLimits {
            idle,
            ..ListenLimits::api(true, DEFAULT_DRAIN)
        })
        .await;
        let began = tokio::time::Instant::now();
        let mut client = connect(server.address).await;
        // the preface and an empty SETTINGS frame; the peer answers no ping and never closes
        send(
            &mut client,
            b"PRI * HTTP/2.0\r\n\r\nSM\r\n\r\n\x00\x00\x00\x04\x00\x00\x00\x00\x00",
        )
        .await;
        let seen = until_closed(&mut client).await;
        let closed = began.elapsed();
        let mut rest = seen.as_slice();
        let mut kinds = Vec::new();
        while let Some(&[a, b, c, kind]) = rest.first_chunk::<4>() {
            let length = usize::try_from(u32::from_be_bytes([0, a, b, c])).expect("length");
            kinds.push(kind);
            rest = rest.get(length.saturating_add(9)..).unwrap_or_default();
        }
        assert!(kinds.contains(&GOAWAY), "{kinds:?}");
        assert!(
            closed >= idle.saturating_add(Duration::from_secs(1)),
            "{closed:?}"
        );
        // virtual time: without the forced close only the ping timeout, far later, would end it
        assert!(
            closed < idle.saturating_add(Duration::from_secs(10)),
            "{closed:?}"
        );
        server.end().await;
    }

    const SETTINGS: u8 = 4;
    const PING: u8 = 6;
    const ACK: u8 = 1;

    /// How often the raw client pings.
    const CLIENT_PING: Duration = Duration::from_millis(100);

    /// Take the whole frames off `seen` and put the acknowledgements they ask for in `reply`; true when one of them is a
    /// GOAWAY.
    fn answer_frames(seen: &mut Vec<u8>, reply: &mut Vec<u8>) -> bool {
        let mut goaway = false;
        while let Some(&[a, b, c, kind, flags]) = seen.first_chunk::<5>() {
            let length = usize::try_from(u32::from_be_bytes([0, a, b, c])).expect("length");
            let end = length.saturating_add(9);
            if seen.len() < end {
                break;
            }
            if kind == SETTINGS && flags & ACK == 0 {
                reply.extend(frame(SETTINGS, ACK, 0, &[]));
            } else if kind == PING && flags & ACK == 0 {
                reply.extend(frame(PING, ACK, 0, &seen[9..end]));
            } else if kind == GOAWAY {
                goaway = true;
            }
            seen.drain(..end);
        }
        goaway
    }

    /// A raw HTTP/2 client that pings and answers until the server closes. It sends one request once `ask_after` has
    /// passed. When it was sent, and when the first GOAWAY arrived.
    async fn idle_h2(
        address: SocketAddr,
        mut ask_after: Option<Duration>,
    ) -> (Option<Duration>, Option<Duration>) {
        let began = tokio::time::Instant::now();
        let mut client = connect(address).await;
        let mut hello = b"PRI * HTTP/2.0\r\n\r\nSM\r\n\r\n".to_vec();
        hello.extend(frame(SETTINGS, 0, 0, &[]));
        client.write_all(&hello).await.expect("preface");
        let (mut asked, mut goaway) = (None, None);
        let mut next = CLIENT_PING;
        let mut seen = Vec::new();
        let mut chunk = [0_u8; 1024];
        loop {
            let mut reply = Vec::new();
            tokio::select! {
                () = tokio::time::sleep_until(began.checked_add(next).expect("in range")) => {
                    reply = frame(PING, 0, 0, &[0; 8]);
                    if ask_after.is_some_and(|after| began.elapsed() >= after) {
                        ask_after = None;
                        asked = Some(began.elapsed());
                        // GET http://x/ok, from the static table of HPACK
                        let block = [0x82, 0x86, 0x41, 1, b'x', 0x04, 3, b'/', b'o', b'k'];
                        reply.extend(frame(1, 0x05, 1, &block));
                    }
                    next = next.saturating_add(CLIENT_PING);
                }
                read = client.read(&mut chunk) => match read {
                    Ok(0) | Err(_) => return (asked, goaway),
                    Ok(count) => seen.extend_from_slice(&chunk[..count]),
                },
            }
            if answer_frames(&mut seen, &mut reply) {
                goaway.get_or_insert_with(|| began.elapsed());
            }
            if !reply.is_empty() && client.write_all(&reply).await.is_err() {
                return (asked, goaway);
            }
        }
    }

    /// Real time with a short limit, as the stalled h2 body above: the paused clock jumps over bytes that are still in
    /// a socket. Only lower bounds on the times.
    #[rstest]
    #[case::nothing_is_asked(None)]
    #[case::a_request_restarts_the_limit(Some(Duration::from_secs(1)))]
    #[tokio::test]
    async fn an_idle_h2_connection_gets_a_goaway_and_is_closed_at_the_idle_limit_despite_pings(
        #[case] ask_after: Option<Duration>,
    ) {
        let idle = Duration::from_secs(3);
        let server = start(ListenLimits {
            idle,
            ..ListenLimits::api(true, DEFAULT_DRAIN)
        })
        .await;
        let (asked, goaway) = tokio::time::timeout(
            semaffore_testhelpers::test_timeout(),
            idle_h2(server.address, ask_after),
        )
        .await
        .expect("the connection is closed");
        assert_eq!(asked.is_some(), ask_after.is_some());
        let goaway = goaway.expect("a GOAWAY");
        assert!(
            goaway >= asked.unwrap_or_default().saturating_add(idle),
            "{goaway:?}"
        );
        server.end().await;
    }

    fn http_client(prior_knowledge: bool) -> reqwest::Client {
        let builder = reqwest::Client::builder().timeout(semaffore_testhelpers::test_timeout());
        if prior_knowledge {
            builder.http2_prior_knowledge().build().expect("client")
        } else {
            builder.http1_only().build().expect("client")
        }
    }

    /// HTTP/1.1 is answered either way; HTTP/2 with prior knowledge only when the listener lists h2c.
    #[rstest]
    #[case::h2c_prior_knowledge_and_http1_are_both_answered_when_the_listener_lists_h2c(true)]
    #[case::h2c_prior_knowledge_is_not_served_when_the_listener_does_not_list_h2c(false)]
    #[tokio::test]
    async fn h2c_prior_knowledge_is_served_as_the_listener_lists_it(#[case] h2c: bool) {
        let server = start(ListenLimits::api(h2c, DEFAULT_DRAIN)).await;
        let url = format!("http://{}/ok", server.address);
        match http_client(true).get(&url).send().await {
            Ok(h2) => {
                assert!(h2c, "HTTP/2 answered: {:?}", h2.version());
                assert_eq!(h2.version(), reqwest::Version::HTTP_2);
                assert_eq!(h2.text().await.expect("body"), "ok");
            }
            Err(error) => assert!(!h2c, "{error:?}"),
        }
        let h1 = http_client(false).get(&url).send().await.expect("h1");
        assert_eq!(h1.version(), reqwest::Version::HTTP_11);
        assert_eq!(h1.text().await.expect("body"), "ok");
        server.end().await;
    }

    /// A stream that counts the polls of its reads.
    struct Counted {
        inner: tokio::io::DuplexStream,
        polls: Arc<AtomicUsize>,
    }

    impl AsyncRead for Counted {
        fn poll_read(
            mut self: Pin<&mut Self>,
            cx: &mut Context<'_>,
            buf: &mut ReadBuf<'_>,
        ) -> Poll<std::io::Result<()>> {
            self.polls.fetch_add(1, Ordering::Relaxed);
            Pin::new(&mut self.inner).poll_read(cx, buf)
        }
    }

    #[rstest]
    #[tokio::test(start_paused = true)]
    async fn a_partial_http_prefix_costs_no_wakeup_until_the_next_byte_or_the_deadline() {
        let polls = Arc::new(AtomicUsize::new(0));
        let mut held = Vec::new();
        for _ in 0..200 {
            let (mut client, server) = tokio::io::duplex(64);
            client.write_all(b"G").await.expect("write");
            let mut counted = Counted {
                inner: server,
                polls: Arc::clone(&polls),
            };
            let decided =
                tokio::time::timeout(READ_HEADER_TIMEOUT, speaks_http(&mut counted)).await;
            assert!(decided.is_err(), "no decision on one byte");
            held.push(client);
        }
        // a few polls per connection for the whole deadline, never a loop of 1 ms steps (10 000 per connection)
        assert!(polls.load(Ordering::Relaxed) <= 200 * 3);
        assert_eq!(held.len(), 200, "the clients stay open until the end");
    }

    /// `MaxHeaderBytes` of Go and its 4 KiB of slop: the largest request head `net/http` reads.
    const HEAD_LIMIT: usize = (1 << 20) + 4096;

    /// A request of `lines` header lines, `Host` and `Connection` included.
    fn head_of_lines(lines: usize) -> String {
        format!(
            "GET /ok HTTP/1.1\r\nHost: x\r\nConnection: close\r\n{}\r\n",
            "a: v\r\n".repeat(lines.saturating_sub(2))
        )
    }

    /// A request whose head is exactly `bytes` long, one long header value in it.
    fn head_of_bytes(bytes: usize) -> String {
        let start = "GET /ok HTTP/1.1\r\nHost: x\r\nConnection: close\r\nv: ";
        format!(
            "{start}{}\r\n\r\n",
            "a".repeat(bytes.saturating_sub(start.len().saturating_add(4)))
        )
    }

    /// A head of `bytes` with no end yet. The relay reads all of it before it refuses, so no unread byte can turn the
    /// close into a reset that loses the answer.
    fn unfinished_head(bytes: usize) -> String {
        let start = "GET /ok HTTP/1.1\r\nv: ";
        format!("{start}{}", "a".repeat(bytes.saturating_sub(start.len())))
    }

    const OK: &str = "HTTP/1.1 200 OK";
    const TOO_MANY: &str = "HTTP/1.1 431 Request Header Fields Too Large";

    /// The statuses are those semaphore answers to the same shapes (Go 1.27 `net/http`, its default limits).
    #[rstest]
    #[case::lines_50(head_of_lines(50), OK)]
    #[case::lines_101(head_of_lines(101), OK)]
    #[case::lines_500(head_of_lines(500), OK)]
    #[case::lines_501(head_of_lines(501), TOO_MANY)]
    #[case::lines_2000(head_of_lines(2000), TOO_MANY)]
    #[case::head_of_64_kib(head_of_bytes(64 << 10), OK)]
    #[case::head_at_the_limit(head_of_bytes(HEAD_LIMIT), OK)]
    #[case::unfinished_head_at_the_limit(unfinished_head(HEAD_LIMIT), TOO_MANY)]
    #[tokio::test]
    async fn the_header_limits_are_those_of_semaphore(#[case] request: String, #[case] want: &str) {
        let server = start(ListenLimits::api(false, DEFAULT_DRAIN)).await;
        let mut client = sent(server.address, request.as_bytes()).await;
        let seen = until_closed(&mut client).await;
        let status = seen.split(|byte| *byte == b'\r').next().unwrap_or_default();
        assert_eq!(String::from_utf8_lossy(status), want);
        server.end().await;
    }

    #[rstest]
    #[tokio::test(start_paused = true)]
    async fn the_hard_stop_tells_the_requests_in_flight_of_all_connections() {
        let logs = capture_logs();
        let (entered, mut handlers) = tokio::sync::mpsc::unbounded_channel();
        let router = routes().route(
            "/held",
            get(move || {
                let _ = entered.send(());
                pending::<&'static str>()
            }),
        );
        let server = start_with(router, ListenLimits::ops(false, Duration::from_secs(1))).await;
        let mut done = connect(server.address).await;
        send(&mut done, HEADERS.as_bytes()).await;
        let mut held = Vec::new();
        for _ in 0..3 {
            let mut client = connect(server.address).await;
            send(&mut client, b"GET /held HTTP/1.1\r\nHost: x\r\n\r\n").await;
            handlers.recv().await.expect("the handler runs");
            held.push(client);
        }
        server.end().await;
        drop(held);
        assert_eq!(
            logs.lines_with("in_flight_requests=3"),
            1,
            "{}",
            logs.text()
        );
    }

    /// A route for each refusal that leaves the body unread, as the relay answers it.
    fn refusals() -> Router {
        let refused = || async {
            (
                axum::http::StatusCode::UNAUTHORIZED,
                [(axum::http::header::CONNECTION, "close")],
                "refused",
            )
        };
        let too_large = || async { (axum::http::StatusCode::PAYLOAD_TOO_LARGE, "refused") };
        let ignored = || async { "not read" };
        let read = |_: axum::body::Bytes| async { (axum::http::StatusCode::NOT_FOUND, "refused") };
        Router::new()
            .route("/200", post(ignored))
            .route("/read", post(read))
            .route("/401", post(refused))
            .route("/413", post(too_large))
    }

    /// `net/http` leaves no client writing into a closed socket: it takes a small unread body before it closes, and
    /// waits (`closeWriteAndWait`) after a large one or one refused for its size. The answer and its end come first,
    /// and what the client sends after them is still taken for a while.
    #[rstest]
    #[case::unauthorized_small("/401", "Content-Length: 200", "401")]
    #[case::unauthorized_large("/401", "Content-Length: 20000000", "401")]
    #[case::unauthorized_chunked("/401", "Transfer-Encoding: chunked", "401")]
    #[case::no_route("/404", "Content-Length: 20000000", "404")]
    #[case::too_large("/413", "Content-Length: 20000000", "413")]
    // a success that left a small body unread closes too, here
    #[case::success_unread("/200", "Content-Length: 200", "200")]
    #[case::success_unread_close_asked("/200", "Connection: close\r\nContent-Length: 200", "200")]
    #[tokio::test(start_paused = true)]
    async fn a_client_still_writing_a_refused_body_gets_the_answer_before_the_close(
        #[case] path: &str,
        #[case] framing: &str,
        #[case] status: &str,
    ) {
        let server = start_with(refusals(), ListenLimits::api(false, DEFAULT_DRAIN)).await;
        let head = format!("POST {path} HTTP/1.1\r\nHost: x\r\n{framing}\r\n\r\n");
        let mut client = sent(server.address, head.as_bytes()).await;
        let mut answer = Vec::new();
        client.read_to_end(&mut answer).await.expect("no reset");
        let line = format!("HTTP/1.1 {status} ");
        assert!(answer.starts_with(line.as_bytes()), "{answer:?}");
        for _ in 0..3 {
            send(&mut client, b"4\r\nmore\r\n").await;
            tokio::task::yield_now().await;
        }
    }

    /// Most of the body is still to come, and the handler does not read it.
    const UNREAD: &str = "POST /401 HTTP/1.1\r\nHost: x\r\nContent-Length: 20000000\r\n\r\n";
    /// A refusal given after the whole body was read leaves nothing to take.
    const READ: &str =
        "POST /read HTTP/1.1\r\nHost: x\r\nConnection: close\r\nContent-Length: 2\r\n\r\nab";
    const WAIT: Duration = Duration::from_millis(500);

    /// How long a connection stays after its answer, told by when the drain of the listener ends: the clock is paused, so
    /// it moves only when every task waits, and an end that an event causes takes no time of it. `sends`: bytes of the
    /// body the client sends after the answer, before it closes; `None`: it sends and closes nothing.
    #[rstest]
    #[case::closes_at_once(UNREAD, Some(0), Duration::ZERO)]
    #[case::sends_less_than_is_taken(UNREAD, Some(200 << 10), Duration::ZERO)]
    // the end of this client is behind more bytes than the relay takes, so only the timer ends the connection
    #[case::sends_more_than_is_taken(UNREAD, Some(1 << 20), WAIT)]
    #[case::neither_sends_nor_closes(UNREAD, None, WAIT)]
    #[case::the_body_was_read(READ, None, Duration::ZERO)]
    #[tokio::test(start_paused = true)]
    async fn a_refused_connection_ends_with_its_client_at_the_cap_or_after_the_wait(
        #[case] request: &str,
        #[case] sends: Option<usize>,
        #[case] ends_after: Duration,
    ) {
        let server = start_with(refusals(), ListenLimits::api(false, DEFAULT_DRAIN)).await;
        let mut client = connect(server.address).await;
        let began = tokio::time::Instant::now();
        send(&mut client, request.as_bytes()).await;
        let answer = until_closed(&mut client).await;
        assert!(answer.ends_with(b"refused"), "{answer:?}");
        let (held, sender) = match sends {
            Some(length) => (
                None,
                Some(tokio::spawn(async move {
                    // past the cap the relay may close before all of it is written
                    let _ = client.write_all(&vec![b'a'; length]).await;
                })),
            ),
            None => (Some(client), None),
        };
        server.end().await;
        let after = began.elapsed();
        // the timer of the runtime counts whole milliseconds, rounded up
        assert!(
            after >= ends_after && after <= ends_after.saturating_add(Duration::from_millis(1)),
            "{after:?}"
        );
        if let Some(sender) = sender {
            sender.await.expect("the client ends");
        }
        drop(held);
    }

    /// The whole answer reaches a client that writes all of a large body before it reads.
    #[rstest]
    #[case::unauthorized("/401", "401")]
    #[case::too_large("/413", "413")]
    #[tokio::test]
    async fn a_client_that_writes_a_large_body_first_gets_the_whole_refusal(
        #[case] path: &str,
        #[case] status: &str,
    ) {
        let server = start_with(refusals(), ListenLimits::api(false, DEFAULT_DRAIN)).await;
        let body = vec![b'a'; 20_000_000];
        let head = format!(
            "POST {path} HTTP/1.1\r\nHost: x\r\nContent-Length: {}\r\n\r\n",
            body.len()
        );
        let mut client = sent(server.address, head.as_bytes()).await;
        // semaphore too closes while such a client writes: only the answer is owed to it
        let _ = client.write_all(&body).await;
        let mut answer = Vec::new();
        let _ = client.read_to_end(&mut answer).await;
        let line = format!("HTTP/1.1 {status} ");
        assert!(answer.starts_with(line.as_bytes()), "{answer:?}");
        assert!(answer.ends_with(b"refused"), "{answer:?}");
    }
}
