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
    use semaffore_http::{
        DEFAULT_DRAIN, IDLE_TIMEOUT, ListenLimits, READ_HEADER_TIMEOUT, READ_TIMEOUT,
        WRITE_TIMEOUT, serve_any, speaks_http,
    };
    use semaffore_testhelpers::capture_logs;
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

    #[tokio::test(start_paused = true)]
    async fn a_client_that_stops_inside_the_headers_is_cut_with_no_status() {
        let server = start(ListenLimits::api(false, DEFAULT_DRAIN)).await;
        let mut client = connect(server.address).await;
        client
            .write_all(b"GET /ok HTTP/1.1\r\nHost: x\r\n")
            .await
            .expect("write");
        let seen = tokio::time::timeout(
            READ_HEADER_TIMEOUT + Duration::from_secs(1),
            until_closed(&mut client),
        )
        .await
        .expect("closed at the header limit");
        assert!(seen.is_empty(), "no status: {seen:?}");
        drop(server.stop);
        server.task.await.expect("ends");
    }

    #[tokio::test(start_paused = true)]
    async fn a_body_that_is_not_finished_in_the_read_time_is_answered_400_and_closed() {
        let server = start(ListenLimits::api(false, DEFAULT_DRAIN)).await;
        let mut client = connect(server.address).await;
        client
            .write_all(b"POST /sink HTTP/1.1\r\nHost: x\r\nContent-Length: 10\r\n\r\nabc")
            .await
            .expect("write");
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
        drop(server.stop);
        server.task.await.expect("ends");
    }

    #[tokio::test(start_paused = true)]
    async fn a_response_that_is_not_written_in_the_write_time_cuts_the_connection_on_the_api_only()
    {
        let api = start(ListenLimits::api(false, DEFAULT_DRAIN)).await;
        let mut client = connect(api.address).await;
        client
            .write_all(b"GET /stuck HTTP/1.1\r\nHost: x\r\n\r\n")
            .await
            .expect("write");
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
        drop(api.stop);
        api.task.await.expect("ends");

        let ops = start(ListenLimits::ops(false, DEFAULT_DRAIN)).await;
        let mut client = connect(ops.address).await;
        client
            .write_all(b"GET /stuck HTTP/1.1\r\nHost: x\r\n\r\n")
            .await
            .expect("write");
        assert!(
            still_open(&mut client, WRITE_TIMEOUT * 5).await,
            "the ops listener has no write limit"
        );
        drop(ops.stop);
        ops.task.await.expect("ends");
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

    #[tokio::test(start_paused = true)]
    async fn a_body_that_starts_late_gets_only_what_is_left_of_the_whole_request_time() {
        let server = start(ListenLimits::api(false, DEFAULT_DRAIN)).await;
        let mut client = connect(server.address).await;
        let slow = Duration::from_secs(9);
        client
            .write_all(b"POST /sink HTTP/1.1\r\nHost: x\r\nContent-Length: 10\r\n")
            .await
            .expect("write");
        // the paused clock: the sleep moves the time of the server, it waits for nothing
        tokio::time::sleep(slow).await;
        client.write_all(b"\r\nabc").await.expect("write");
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
        drop(server.stop);
        server.task.await.expect("ends");
    }

    /// Over HTTP/2 the stream gets the 400 and the connection serves on, as the Go `http2` server.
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
        drop(server.stop);
        server.task.await.expect("ends");
    }

    fn answered_400_and_closed(seen: &[u8]) {
        let seen = String::from_utf8_lossy(seen);
        assert!(seen.starts_with("HTTP/1.1 400 "), "{seen}");
        assert!(seen.contains("\r\nconnection: close\r\n"), "{seen}");
    }

    #[tokio::test(start_paused = true)]
    async fn a_response_body_that_the_client_does_not_read_is_cut_at_the_write_time() {
        let server = start(ListenLimits::api(false, DEFAULT_DRAIN)).await;
        let mut client = connect(server.address).await;
        client
            .write_all(b"GET /big HTTP/1.1\r\nHost: x\r\n\r\n")
            .await
            .expect("write");
        // the paused clock: this moves past the write limit, it waits for nothing
        tokio::time::sleep(WRITE_TIMEOUT + Duration::from_secs(1)).await;
        let got = tokio::time::timeout(Duration::from_secs(5), drain(&mut client))
            .await
            .expect("the connection is closed");
        assert!(got < BIG, "the body was cut, got {got} of {BIG} bytes");
        drop(server.stop);
        server.task.await.expect("ends");
    }

    #[tokio::test(start_paused = true)]
    async fn a_reader_that_is_slow_but_finishes_inside_the_write_time_gets_the_whole_body() {
        let server = start(ListenLimits::api(false, DEFAULT_DRAIN)).await;
        let mut client = connect(server.address).await;
        client
            .write_all(b"GET /big HTTP/1.1\r\nHost: x\r\n\r\n")
            .await
            .expect("write");
        // the paused clock: the reader starts inside the write limit, nothing is waited for
        tokio::time::sleep(WRITE_TIMEOUT.saturating_sub(Duration::from_secs(10))).await;
        let got = tokio::time::timeout(Duration::from_secs(5), body_len(&mut client))
            .await
            .expect("read");
        assert_eq!(got, BIG, "the body is whole");
        drop(server.stop);
        server.task.await.expect("ends");
    }

    /// Real time with a short limit: the paused clock jumps over socket reads, so it cannot say when a reset arrived.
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
        drop(server.stop);
        server.task.await.expect("ends");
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

    #[tokio::test(start_paused = true)]
    async fn an_idle_h2c_connection_whose_preface_came_in_pieces_is_not_cut_at_the_header_time() {
        let server = start(ListenLimits::api(true, DEFAULT_DRAIN)).await;
        let mut client = connect(server.address).await;
        client.write_all(b"PR").await.expect("write");
        assert!(open_after(&mut client, Duration::from_secs(1)).await);
        client
            .write_all(b"I * HTTP/2.0\r\n\r\nSM\r\n\r\n")
            .await
            .expect("write");
        // an empty SETTINGS frame, then silence
        client
            .write_all(&[0, 0, 0, 4, 0, 0, 0, 0, 0])
            .await
            .expect("write");
        assert!(
            open_after(&mut client, READ_HEADER_TIMEOUT + Duration::from_secs(5)).await,
            "open past the header time"
        );
        // a PING keeps the connection in use and is answered
        client
            .write_all(&[0, 0, 8, 6, 0, 0, 0, 0, 0, 1, 2, 3, 4, 5, 6, 7, 8])
            .await
            .expect("write");
        assert!(open_after(&mut client, READ_HEADER_TIMEOUT + Duration::from_secs(5)).await);
        drop(server.stop);
        server.task.await.expect("ends");
    }

    /// `net/http` waits 2 seconds for the whole first SETTINGS frame: its header alone does not end the wait.
    #[tokio::test(start_paused = true)]
    async fn an_h2c_first_settings_frame_without_its_payload_is_closed() {
        let server = start(ListenLimits::api(true, DEFAULT_DRAIN)).await;
        let mut client = connect(server.address).await;
        client
            .write_all(b"PRI * HTTP/2.0\r\n\r\nSM\r\n\r\n")
            .await
            .expect("write");
        // a SETTINGS frame of 6 bytes, of which none comes
        client
            .write_all(&[0, 0, 6, 4, 0, 0, 0, 0, 0])
            .await
            .expect("write");
        assert!(!open_after(&mut client, Duration::from_secs(5)).await);
        drop(server.stop);
        server.task.await.expect("ends");
    }

    #[tokio::test(start_paused = true)]
    async fn a_kept_alive_connection_that_stays_silent_is_closed_after_the_idle_time() {
        let server = start(ListenLimits::api(false, DEFAULT_DRAIN)).await;
        let mut client = connect(server.address).await;
        client.write_all(HEADERS.as_bytes()).await.expect("write");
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
        drop(server.stop);
        server.task.await.expect("ends");
    }

    /// One finished keep-alive request on `client`.
    async fn one_request(client: &mut TcpStream) {
        client.write_all(HEADERS.as_bytes()).await.expect("write");
        let mut answer = [0_u8; 256];
        let count = client.read(&mut answer).await.expect("read");
        assert!(
            answer
                .get(..count)
                .is_some_and(|got| got.starts_with(b"HTTP/1.1 200"))
        );
    }

    #[tokio::test(start_paused = true)]
    async fn a_second_request_after_a_long_idle_time_is_served() {
        let server = start(ListenLimits::api(false, DEFAULT_DRAIN)).await;
        let mut client = connect(server.address).await;
        one_request(&mut client).await;
        assert!(still_open(&mut client, Duration::from_secs(100)).await);
        one_request(&mut client).await;
        drop(server.stop);
        server.task.await.expect("ends");
    }

    #[tokio::test(start_paused = true)]
    async fn a_slow_header_after_an_idle_time_is_cut_ten_seconds_after_its_first_byte() {
        let server = start(ListenLimits::api(false, DEFAULT_DRAIN)).await;
        let mut client = connect(server.address).await;
        one_request(&mut client).await;
        assert!(still_open(&mut client, Duration::from_secs(100)).await);
        client
            .write_all(b"GET /ok HTTP/1.1\r\n")
            .await
            .expect("write");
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
        drop(server.stop);
        server.task.await.expect("ends");
    }

    #[tokio::test(start_paused = true)]
    async fn a_stuck_request_does_not_hold_the_stop_past_the_drain_bound() {
        let bound = Duration::from_secs(7);
        let server = start(ListenLimits::api(false, bound)).await;
        let mut client = connect(server.address).await;
        client
            .write_all(b"GET /stuck HTTP/1.1\r\nHost: x\r\n\r\n")
            .await
            .expect("write");
        assert!(still_open(&mut client, Duration::from_secs(1)).await);
        let _ = server.stop.send(());
        tokio::time::timeout(bound + Duration::from_secs(1), server.task)
            .await
            .expect("the listener ends at the bound")
            .expect("task");
        assert_eq!(until_closed(&mut client).await, Vec::<u8>::new());
    }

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

    #[tokio::test(start_paused = true)]
    async fn an_h2_peer_that_ignores_the_goaway_does_not_hold_the_stop_past_the_drain_bound() {
        let bound = Duration::from_secs(7);
        let server = start(ListenLimits::api(true, bound)).await;
        let mut client = connect(server.address).await;
        // the preface and an empty SETTINGS frame; the peer never answers a ping and never closes
        client
            .write_all(b"PRI * HTTP/2.0\r\n\r\nSM\r\n\r\n\x00\x00\x00\x04\x00\x00\x00\x00\x00")
            .await
            .expect("write");
        // the settings of the server: it has taken the connection
        let mut first = [0_u8; 64];
        assert!(client.read(&mut first).await.expect("read") > 0);
        let _ = server.stop.send(());
        tokio::time::timeout(bound + Duration::from_secs(1), server.task)
            .await
            .expect("the listener ends at the bound")
            .expect("task");
    }

    /// `:method`, `:scheme`, `:authority`, `:path` and the `accept` of the client count too.
    #[tokio::test]
    async fn an_h2_request_with_more_than_500_header_values_is_answered_431_before_the_handler() {
        struct Case {
            name: &'static str,
            fields: usize,
            announced: usize,
            want: (u16, &'static str),
        }
        const REFUSED: &str = "<h1>HTTP Error 431</h1><p>Request Header Field(s) Too Large</p>";
        let cases = [
            Case {
                name: "500 values",
                fields: 495,
                announced: 0,
                want: (200, "ok"),
            },
            Case {
                name: "501 values",
                fields: 496,
                announced: 0,
                want: (431, REFUSED),
            },
            Case {
                name: "500 announced trailers",
                fields: 0,
                announced: 500,
                want: (200, "ok"),
            },
            Case {
                name: "501 announced trailers",
                fields: 0,
                announced: 501,
                want: (431, REFUSED),
            },
        ];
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
        let client = http_client(true);
        for case in cases {
            let mut headers = reqwest::header::HeaderMap::new();
            for _ in 0..case.fields {
                headers.append("x-a", reqwest::header::HeaderValue::from_static("1"));
            }
            if case.announced > 0 {
                let names = vec!["x-t"; case.announced].join(",");
                headers.insert(reqwest::header::TRAILER, names.parse().expect("value"));
            }
            let answer = client
                .get(format!("http://{}/ok", server.address))
                .headers(headers)
                .send()
                .await
                .expect("answer");
            let status = answer.status().as_u16();
            let body = answer.text().await.expect("body");
            assert_eq!((status, body.as_str()), case.want, "{}", case.name);
        }
        assert_eq!(reached.load(Ordering::Relaxed), 2);
        let _ = server.stop.send(());
        server.task.await.expect("ends");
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

    #[tokio::test(start_paused = true)]
    async fn an_h2_answer_that_gets_no_window_is_reset_at_the_write_time_and_frees_the_connection()
    {
        struct Case {
            name: &'static str,
            window: u32,
        }
        let cases = [
            Case {
                name: "no window at all",
                window: 0,
            },
            Case {
                name: "a window smaller than the answer",
                window: 5,
            },
        ];
        for case in cases {
            let server = start_with(words(), ListenLimits::api(true, DEFAULT_DRAIN)).await;
            let began = tokio::time::Instant::now();
            let (mut body, connection) = h2_get(server.address, case.window).await;
            let mut got = 0;
            let error = loop {
                match body.data().await {
                    Some(Ok(data)) => got += data.len(),
                    Some(Err(error)) => break error,
                    None => panic!("{}: the answer ended whole", case.name),
                }
            };
            assert_eq!(
                (error.is_reset(), error.reason()),
                (true, Some(h2::Reason::CANCEL)),
                "{}: the stream alone is reset",
                case.name
            );
            assert!(
                got <= usize::try_from(case.window).expect("small"),
                "{}",
                case.name
            );
            assert!(began.elapsed() >= WRITE_TIMEOUT, "{}", case.name);
            // no request is open any more, so the idle limit closes the connection
            connection
                .await
                .expect("task")
                .unwrap_or_else(|error| panic!("{}: {error}", case.name));
            assert!(
                began.elapsed() >= WRITE_TIMEOUT + IDLE_TIMEOUT,
                "{}",
                case.name
            );
            drop(server.stop);
            server.task.await.expect("ends");
        }
    }

    /// The handler moves the paused clock on before it waits, so the limit inside the stream cannot take its deadline
    /// from the time it is first polled: the stream task would then end it first, and `h2` would send `CANCEL`.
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
        drop(server.stop);
        server.task.await.expect("ends");
    }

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
        drop(server.stop);
        server.task.await.expect("ends");
    }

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
        client
            .write_all(b"PRI * HTTP/2.0\r\n\r\nSM\r\n\r\n\x00\x00\x00\x04\x00\x00\x00\x00\x00")
            .await
            .expect("write");
        let seen = until_closed(&mut client).await;
        let closed = began.elapsed();
        let mut rest = seen.as_slice();
        let mut kinds = Vec::new();
        while let Some(&[a, b, c, kind]) = rest.first_chunk::<4>() {
            let length = usize::try_from(u32::from_be_bytes([0, a, b, c])).expect("length");
            kinds.push(kind);
            rest = rest.get(length + 9..).unwrap_or_default();
        }
        assert!(kinds.contains(&GOAWAY), "{kinds:?}");
        assert!(closed >= idle + Duration::from_secs(1), "{closed:?}");
        // virtual time: without the forced close only the ping timeout, far later, would end it
        assert!(closed < idle + Duration::from_secs(10), "{closed:?}");
        drop(server.stop);
        server.task.await.expect("ends");
    }

    const GOAWAY: u8 = 7;
    const SETTINGS: u8 = 4;
    const PING: u8 = 6;
    const ACK: u8 = 1;

    fn frame(kind: u8, flags: u8, stream: u8, payload: &[u8]) -> Vec<u8> {
        let length = u8::try_from(payload.len()).expect("short frame");
        let mut frame = vec![0, 0, length, kind, flags, 0, 0, 0, stream];
        frame.extend_from_slice(payload);
        frame
    }

    /// How often the raw client pings.
    const CLIENT_PING: Duration = Duration::from_millis(100);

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
                    goaway.get_or_insert_with(|| began.elapsed());
                }
                seen.drain(..end);
            }
            if !reply.is_empty() && client.write_all(&reply).await.is_err() {
                return (asked, goaway);
            }
        }
    }

    /// Real time with a short limit, as the stalled h2 body above: the paused clock jumps over bytes that are still in
    /// a socket. Only lower bounds on the times.
    #[tokio::test]
    async fn an_idle_h2_connection_gets_a_goaway_and_is_closed_at_the_idle_limit_despite_pings() {
        struct Case {
            name: &'static str,
            ask_after: Option<Duration>,
        }
        let cases = [
            Case {
                name: "nothing is asked",
                ask_after: None,
            },
            Case {
                name: "a request restarts the limit",
                ask_after: Some(Duration::from_secs(1)),
            },
        ];
        let idle = Duration::from_secs(3);
        for case in cases {
            let server = start(ListenLimits {
                idle,
                ..ListenLimits::api(true, DEFAULT_DRAIN)
            })
            .await;
            let (asked, goaway) = tokio::time::timeout(
                Duration::from_secs(60),
                idle_h2(server.address, case.ask_after),
            )
            .await
            .unwrap_or_else(|_| panic!("{}: the connection stays open", case.name));
            assert_eq!(asked.is_some(), case.ask_after.is_some(), "{}", case.name);
            let goaway = goaway.unwrap_or_else(|| panic!("{}: no GOAWAY", case.name));
            let from = asked.unwrap_or_default();
            assert!(goaway >= from + idle, "{}: {goaway:?}", case.name);
            drop(server.stop);
            server.task.await.expect("ends");
        }
    }

    fn http_client(prior_knowledge: bool) -> reqwest::Client {
        let builder = reqwest::Client::builder().timeout(Duration::from_secs(20));
        if prior_knowledge {
            builder.http2_prior_knowledge().build().expect("client")
        } else {
            builder.http1_only().build().expect("client")
        }
    }

    #[tokio::test]
    async fn h2c_prior_knowledge_and_http1_are_both_answered_when_the_listener_lists_h2c() {
        let server = start(ListenLimits::api(true, DEFAULT_DRAIN)).await;
        let url = format!("http://{}/ok", server.address);
        let h2 = http_client(true).get(&url).send().await.expect("h2c");
        assert_eq!(h2.version(), reqwest::Version::HTTP_2);
        assert_eq!(h2.text().await.expect("body"), "ok");
        let h1 = http_client(false).get(&url).send().await.expect("h1");
        assert_eq!(h1.version(), reqwest::Version::HTTP_11);
        assert_eq!(h1.text().await.expect("body"), "ok");
        let _ = server.stop.send(());
        server.task.await.expect("ends");
    }

    #[tokio::test]
    async fn h2c_prior_knowledge_is_not_served_when_the_listener_does_not_list_h2c() {
        let server = start(ListenLimits::api(false, DEFAULT_DRAIN)).await;
        let url = format!("http://{}/ok", server.address);
        let h2 = http_client(true).get(&url).send().await;
        assert!(
            h2.is_err(),
            "no HTTP/2 without h2c in the protocols: {:?}",
            h2.map(|r| r.version())
        );
        let h1 = http_client(false).get(&url).send().await.expect("h1");
        assert_eq!(h1.text().await.expect("body"), "ok");
        let _ = server.stop.send(());
        server.task.await.expect("ends");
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

    /// The statuses are those semaphore answers to the same shapes (Go 1.27 `net/http`, its default limits).
    #[tokio::test]
    async fn the_header_limits_are_those_of_semaphore() {
        struct Case {
            name: &'static str,
            request: String,
            want: &'static str,
        }
        let ok = "HTTP/1.1 200 OK";
        let refused = "HTTP/1.1 431 Request Header Fields Too Large";
        let case = |name, request, want| Case {
            name,
            request,
            want,
        };
        let cases = [
            case("50 lines", head_of_lines(50), ok),
            case("101 lines", head_of_lines(101), ok),
            case("500 lines", head_of_lines(500), ok),
            case("501 lines", head_of_lines(501), refused),
            case("2000 lines", head_of_lines(2000), refused),
            case("64 KiB head", head_of_bytes(64 << 10), ok),
            case("head at the limit", head_of_bytes(HEAD_LIMIT), ok),
            case(
                "unfinished head at the limit",
                unfinished_head(HEAD_LIMIT),
                refused,
            ),
        ];
        let server = start(ListenLimits::api(false, DEFAULT_DRAIN)).await;
        for case in cases {
            let mut client = connect(server.address).await;
            client
                .write_all(case.request.as_bytes())
                .await
                .expect("write");
            let seen = until_closed(&mut client).await;
            let status = seen.split(|byte| *byte == b'\r').next().unwrap_or_default();
            assert_eq!(String::from_utf8_lossy(status), case.want, "{}", case.name);
        }
        drop(server.stop);
        server.task.await.expect("ends");
    }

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
        done.write_all(HEADERS.as_bytes()).await.expect("write");
        let mut held = Vec::new();
        for _ in 0..3 {
            let mut client = connect(server.address).await;
            client
                .write_all(b"GET /held HTTP/1.1\r\nHost: x\r\n\r\n")
                .await
                .expect("write");
            handlers.recv().await.expect("the handler runs");
            held.push(client);
        }
        drop(server.stop);
        server.task.await.expect("ends");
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
    #[tokio::test(start_paused = true)]
    async fn a_client_still_writing_a_refused_body_gets_the_answer_before_the_close() {
        let server = start_with(refusals(), ListenLimits::api(false, DEFAULT_DRAIN)).await;
        let rows = [
            ("/401", "Content-Length: 200", "401"),
            ("/401", "Content-Length: 20000000", "401"),
            ("/401", "Transfer-Encoding: chunked", "401"),
            ("/404", "Content-Length: 20000000", "404"),
            ("/413", "Content-Length: 20000000", "413"),
            // a success that left a small body unread closes too, here
            ("/200", "Content-Length: 200", "200"),
            ("/200", "Connection: close\r\nContent-Length: 200", "200"),
        ];
        for (path, framing, status) in rows {
            let mut client = TcpStream::connect(server.address).await.expect("connect");
            let head = format!("POST {path} HTTP/1.1\r\nHost: x\r\n{framing}\r\n\r\n");
            client.write_all(head.as_bytes()).await.expect("write");
            let mut answer = Vec::new();
            client.read_to_end(&mut answer).await.expect("no reset");
            let line = format!("HTTP/1.1 {status} ");
            assert!(
                answer.starts_with(line.as_bytes()),
                "{path} {framing}: {answer:?}"
            );
            for part in ["4\r\nmore\r\n", "4\r\nmore\r\n", "4\r\nmore\r\n"] {
                let sent = client.write_all(part.as_bytes()).await;
                assert!(sent.is_ok(), "{path} {framing}: {sent:?}");
                tokio::task::yield_now().await;
            }
        }
    }

    /// How long a connection stays after its answer, told by when the drain of the listener ends: the clock is paused, so
    /// it moves only when every task waits, and an end that an event causes takes no time of it.
    #[tokio::test(start_paused = true)]
    async fn a_refused_connection_ends_with_its_client_at_the_cap_or_after_the_wait() {
        const WAIT: Duration = Duration::from_millis(500);
        struct Case {
            name: &'static str,
            request: &'static str,
            /// Bytes of the body the client sends after the answer, before it closes; `None`: it sends and closes
            /// nothing.
            sends: Option<usize>,
            ends_after: Duration,
        }
        // most of the body is still to come, and the handler does not read it
        let unread = "POST /401 HTTP/1.1\r\nHost: x\r\nContent-Length: 20000000\r\n\r\n";
        let case = |name, sends, ends_after| Case {
            name,
            request: unread,
            sends,
            ends_after,
        };
        let cases = [
            case("closes at once", Some(0), Duration::ZERO),
            case("sends less than is taken", Some(200 << 10), Duration::ZERO),
            // the end of this client is behind more bytes than the relay takes, so only the timer ends the connection
            case("sends more than is taken", Some(1 << 20), WAIT),
            case("neither sends nor closes", None, WAIT),
            // a refusal given after the whole body was read leaves nothing to take
            Case {
                name: "the body was read",
                request: "POST /read HTTP/1.1\r\nHost: x\r\nConnection: close\r\n\
                          Content-Length: 2\r\n\r\nab",
                sends: None,
                ends_after: Duration::ZERO,
            },
        ];
        for case in cases {
            let server = start_with(refusals(), ListenLimits::api(false, DEFAULT_DRAIN)).await;
            let mut client = connect(server.address).await;
            let began = tokio::time::Instant::now();
            client
                .write_all(case.request.as_bytes())
                .await
                .expect("write");
            let answer = until_closed(&mut client).await;
            assert!(answer.ends_with(b"refused"), "{}: {answer:?}", case.name);
            let (held, sender) = match case.sends {
                Some(length) => (
                    None,
                    Some(tokio::spawn(async move {
                        // past the cap the relay may close before all of it is written
                        let _ = client.write_all(&vec![b'a'; length]).await;
                    })),
                ),
                None => (Some(client), None),
            };
            drop(server.stop);
            server.task.await.expect("ends");
            let after = began.elapsed();
            // the timer of the runtime counts whole milliseconds, rounded up
            assert!(
                after >= case.ends_after && after <= case.ends_after + Duration::from_millis(1),
                "{}: {after:?}",
                case.name
            );
            if let Some(sender) = sender {
                sender.await.expect("the client ends");
            }
            drop(held);
        }
    }

    /// The whole answer reaches a client that writes all of a large body before it reads.
    #[tokio::test]
    async fn a_client_that_writes_a_large_body_first_gets_the_whole_refusal() {
        let server = start_with(refusals(), ListenLimits::api(false, DEFAULT_DRAIN)).await;
        for (path, status) in [("/401", "401"), ("/413", "413")] {
            let mut client = TcpStream::connect(server.address).await.expect("connect");
            let body = vec![b'a'; 20_000_000];
            let head = format!(
                "POST {path} HTTP/1.1\r\nHost: x\r\nContent-Length: {}\r\n\r\n",
                body.len()
            );
            client.write_all(head.as_bytes()).await.expect("write");
            // semaphore too closes while such a client writes: only the answer is owed to it
            let _ = client.write_all(&body).await;
            let mut answer = Vec::new();
            let _ = client.read_to_end(&mut answer).await;
            let line = format!("HTTP/1.1 {status} ");
            assert!(answer.starts_with(line.as_bytes()), "{path}: {answer:?}");
            assert!(answer.ends_with(b"refused"), "{path}: {answer:?}");
        }
    }
}
