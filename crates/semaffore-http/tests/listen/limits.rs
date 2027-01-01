//! The time limits, the drain bound and the protocols of a plain listener.
//! Go rows: `server_lifecycle_test.go` (read header, read, write, idle timeouts; the hard stop; h2c). The clock is the
//! mock clock of the runtime (`start_paused`): a limit is crossed by waiting, never by sleeping.

#[cfg(test)]
mod rows {
    use std::future::pending;
    use std::net::SocketAddr;
    use std::sync::Arc;
    use std::sync::atomic::{AtomicUsize, Ordering};
    use std::time::Duration;

    use axum::Router;
    use axum::routing::{get, post};
    use futures_util::StreamExt;
    use rstest::rstest;
    use semaffore_http::{
        DEFAULT_DRAIN, IDLE_TIMEOUT, ListenLimits, READ_HEADER_TIMEOUT, WRITE_TIMEOUT, serve_any,
    };
    use semaffore_testhelpers::{capture_logs, within_test_timeout};
    use tokio::io::{AsyncRead, AsyncReadExt, AsyncWriteExt};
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

    const H2_HELLO: &[u8] = b"PRI * HTTP/2.0\r\n\r\nSM\r\n\r\n\0\0\0\x04\0\0\0\0\0";

    /// Whatever a connection has not done, it is closed once its `limit` is over, and not before: the first head of
    /// HTTP/1.1 has the header time, everything else the idle time.
    #[rstest]
    #[case::nothing_sent(ListenLimits::api(false, DEFAULT_DRAIN), b"", READ_HEADER_TIMEOUT)]
    #[case::nothing_sent_to_h2c(ListenLimits::api(true, DEFAULT_DRAIN), b"", IDLE_TIMEOUT)]
    #[case::nothing_sent_to_h2c_with_streams(ListenLimits::api(true, DEFAULT_DRAIN).with_streams(), b"", IDLE_TIMEOUT)]
    #[case::half_a_preface(ListenLimits::api(true, DEFAULT_DRAIN), b"PRI * HT", IDLE_TIMEOUT)]
    #[case::one_byte_to_h2c_with_streams(ListenLimits::api(true, DEFAULT_DRAIN).with_streams(), b"P", IDLE_TIMEOUT)]
    #[case::half_a_preface_to_h2c_with_streams(ListenLimits::api(true, DEFAULT_DRAIN).with_streams(), b"PRI * HT", IDLE_TIMEOUT)]
    #[case::an_h2_preface_and_settings(
        ListenLimits::api(true, DEFAULT_DRAIN),
        H2_HELLO,
        IDLE_TIMEOUT
    )]
    #[case::a_head_that_stops(
        ListenLimits::api(false, DEFAULT_DRAIN),
        b"GET /ok HTTP/1.1\r\nHost: x\r\n",
        READ_HEADER_TIMEOUT
    )]
    #[case::a_head_that_stops_with_streams(ListenLimits::api(false, DEFAULT_DRAIN).with_streams(), b"GET /ok HTTP/1.1\r\n", READ_HEADER_TIMEOUT)]
    #[tokio::test(start_paused = true)]
    async fn a_connection_that_asks_nothing_is_closed_at_its_limit(
        #[case] limits: ListenLimits,
        #[case] bytes: &[u8],
        #[case] limit: Duration,
    ) {
        let server = start(limits).await;
        let mut client = sent(server.address, bytes).await;
        assert!(
            open_after(&mut client, limit.saturating_sub(Duration::from_secs(1))).await,
            "open before the limit"
        );
        assert!(
            !open_after(&mut client, Duration::from_secs(2)).await,
            "closed at the limit"
        );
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

    /// After its first request the header time of a new connection no longer holds.
    #[rstest]
    #[case::without_streams(ListenLimits::api(false, DEFAULT_DRAIN))]
    #[case::with_streams(ListenLimits::api(false, DEFAULT_DRAIN).with_streams())]
    #[tokio::test(start_paused = true)]
    async fn a_kept_alive_connection_that_stays_silent_is_closed_after_the_idle_time(
        #[case] limits: ListenLimits,
    ) {
        let server = start(limits).await;
        let mut client = connect(server.address).await;
        send(&mut client, HEADERS.as_bytes()).await;
        let mut answer = [0_u8; 256];
        let count = client.read(&mut answer).await.expect("read");
        assert!(
            answer
                .get(..count)
                .is_some_and(|got| got.starts_with(b"HTTP/1.1 200"))
        );
        let past_the_header_time = READ_HEADER_TIMEOUT.saturating_add(Duration::from_secs(1));
        assert!(still_open(&mut client, past_the_header_time).await);
        let rest = IDLE_TIMEOUT
            .saturating_sub(past_the_header_time)
            .saturating_sub(Duration::from_secs(1));
        assert!(still_open(&mut client, rest).await);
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

    /// The head timer starts when the server starts to wait for the request, so the idle time before it counts.
    #[rstest]
    #[tokio::test(start_paused = true)]
    async fn a_slow_head_after_an_idle_time_is_cut_at_the_idle_time_of_the_wait() {
        let server = start(ListenLimits::api(false, DEFAULT_DRAIN)).await;
        let mut client = connect(server.address).await;
        one_request(&mut client).await;
        assert!(still_open(&mut client, Duration::from_secs(100)).await);
        send(&mut client, b"GET /ok HTTP/1.1\r\n").await;
        assert!(still_open(&mut client, Duration::from_secs(19)).await);
        let seen = tokio::time::timeout(Duration::from_secs(2), until_closed(&mut client))
            .await
            .expect("closed at the idle limit");
        assert!(seen.is_empty(), "no status: {seen:?}");
        server.end().await;
    }

    #[rstest]
    #[tokio::test(start_paused = true)]
    async fn the_stop_lets_a_request_in_flight_finish_and_closes_an_idle_connection() {
        let gate = Arc::new(tokio::sync::Notify::new());
        let (entered, mut handlers) = tokio::sync::mpsc::unbounded_channel();
        let router = routes().route(
            "/gate",
            get({
                let gate = Arc::clone(&gate);
                move || {
                    let _ = entered.send(());
                    let gate = Arc::clone(&gate);
                    async move {
                        gate.notified().await;
                        "done"
                    }
                }
            }),
        );
        let server = start_with(router, ListenLimits::api(false, DEFAULT_DRAIN)).await;
        let mut idle = connect(server.address).await;
        one_request(&mut idle).await;
        let mut busy = sent(server.address, b"GET /gate HTTP/1.1\r\nHost: x\r\n\r\n").await;
        handlers.recv().await.expect("the handler runs");
        let _ = server.stop.send(());
        assert_eq!(until_closed(&mut idle).await, Vec::<u8>::new());
        gate.notify_one();
        let answer = until_closed(&mut busy).await;
        assert!(answer.starts_with(b"HTTP/1.1 200 "), "{answer:?}");
        assert!(answer.ends_with(b"done"), "{answer:?}");
        server.task.await.expect("ends");
    }

    #[rstest]
    #[case::http1(false)]
    #[case::h2c(true)]
    #[tokio::test(start_paused = true)]
    async fn a_new_connection_is_answered_after_the_stop_and_closed(#[case] h2c: bool) {
        let server = start(ListenLimits::api(h2c, DEFAULT_DRAIN)).await;
        let mut late = connect(server.address).await;
        // accepts are in order: once a later connection is answered, `late` is accepted
        let mut idle = connect(server.address).await;
        one_request(&mut idle).await;
        let _ = server.stop.send(());
        assert_eq!(until_closed(&mut idle).await, Vec::<u8>::new());
        send(&mut late, b"GET /ok HTTP/1.1\r\nHost: x\r\n\r\n").await;
        let answer = String::from_utf8(until_closed(&mut late).await).expect("text");
        assert!(answer.starts_with("HTTP/1.1 200 "), "{answer:?}");
        assert!(answer.contains("\r\nconnection: close\r\n"), "{answer:?}");
        server.task.await.expect("ends");
    }

    #[rstest]
    #[case::http1(ListenLimits::api(false, DEFAULT_DRAIN), b"")]
    #[case::h2c(ListenLimits::api(true, DEFAULT_DRAIN), b"")]
    #[case::h2c_with_streams(ListenLimits::api(true, DEFAULT_DRAIN).with_streams(), b"")]
    #[case::half_a_head(ListenLimits::api(false, DEFAULT_DRAIN), b"GET /ok HTTP/1.1\r\n")]
    #[case::half_a_preface(ListenLimits::api(true, DEFAULT_DRAIN), b"PRI * HT")]
    #[case::half_a_preface_with_streams(ListenLimits::api(true, DEFAULT_DRAIN).with_streams(), b"PRI * HT")]
    #[tokio::test(start_paused = true)]
    async fn a_connection_that_never_asks_is_closed_once_it_is_no_longer_new(
        #[case] limits: ListenLimits,
        #[case] bytes: &[u8],
    ) {
        // the drain bound is past the five seconds, so only the age of the connection closes it
        let limits = ListenLimits {
            drain: Duration::from_secs(60),
            ..limits
        };
        let server = start(limits).await;
        let began = tokio::time::Instant::now();
        let mut silent = sent(server.address, bytes).await;
        let mut idle = connect(server.address).await;
        one_request(&mut idle).await;
        let _ = server.stop.send(());
        assert_eq!(until_closed(&mut silent).await, Vec::<u8>::new());
        let open = began.elapsed();
        assert!(
            (Duration::from_secs(5)..Duration::from_secs(6)).contains(&open),
            "{open:?}"
        );
        server.task.await.expect("ends");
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

    /// A PING frame.
    const PING: &[u8] = &[0, 0, 8, 6, 0, 0, 0, 0, 0, 1, 2, 3, 4, 5, 6, 7, 8];

    /// A client that never asks keeps its connection in use with PINGs: it is told to go at the idle time, and dropped
    /// when it does not answer.
    #[rstest]
    #[tokio::test(start_paused = true)]
    async fn an_h2_connection_that_only_pings_is_told_to_go_at_the_idle_time() {
        let server = start(ListenLimits::api(true, DEFAULT_DRAIN)).await;
        let began = tokio::time::Instant::now();
        let mut client = sent(server.address, H2_HELLO).await;
        // the paused clock: this moves towards the idle time, it waits for nothing
        tokio::time::sleep(Duration::from_secs(100)).await;
        send(&mut client, PING).await;
        assert_eq!(refused(&mut client).await, (GOAWAY, 0));
        let told = began.elapsed();
        assert!(
            (IDLE_TIMEOUT..IDLE_TIMEOUT.saturating_add(Duration::from_secs(1))).contains(&told),
            "{told:?}"
        );
        until_closed(&mut client).await;
        let closed = began.elapsed();
        assert!(
            closed <= IDLE_TIMEOUT.saturating_add(Duration::from_secs(2)),
            "{closed:?}"
        );
        server.end().await;
    }

    /// The ops listener has no write limit, so the request stays in flight.
    #[rstest]
    #[tokio::test(start_paused = true)]
    async fn an_h2_connection_with_a_request_in_flight_is_not_told_to_go_at_the_idle_time() {
        let server = start(ListenLimits::ops(true, Duration::ZERO)).await;
        let mut client = sent(server.address, H2_HELLO).await;
        send(&mut client, &asks(1)).await;
        tokio::time::sleep(Duration::from_secs(100)).await;
        send(&mut client, PING).await;
        let told = tokio::time::timeout(Duration::from_secs(100), refused(&mut client)).await;
        assert!(told.is_err(), "{told:?}");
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
    /// why.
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
        let line = "an HTTP/2 connection was ended with ENHANCE_YOUR_CALM, for too many reset streams or header frames";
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
        let line = "an HTTP/2 connection was ended with ENHANCE_YOUR_CALM, for too many reset streams or header frames";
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
        // the client gets nothing more to send, so the read timeout closes the connection, with no GOAWAY
        let _ = connection.await.expect("task");
        assert!(began.elapsed() >= IDLE_TIMEOUT);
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
    async fn the_hard_stop_says_how_many_connections_it_cut() {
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
        assert_eq!(logs.lines_with("connections=3"), 1, "{}", logs.text());
    }
}
