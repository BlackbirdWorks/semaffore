//! The change stream over WebSocket, through a listener and a client library: the rows of semaphore
//! `ws_guard_test.go`, `websocket_test.go`, `websocket_newest_test.go`, `websocket_join_test.go` and
//! `websocket_pool_test.go`. The frame of a change has the text recorded from the Go relay.

#[cfg(test)]
mod rows {
    use crate::common::app_state;
    use semaffore_testhelpers::snapshot_of;
    use std::fmt::Write as _;
    use std::net::SocketAddr;
    use std::num::NonZeroUsize;
    use std::sync::Arc;
    use std::time::Duration;

    use crate::common::sample_value;
    use base64::Engine as _;
    use base64::engine::general_purpose::STANDARD;
    use futures_util::future::join_all;
    use futures_util::{SinkExt as _, StreamExt as _};
    use rstest::rstest;
    use semaffore_config::ApiKey;
    use semaffore_core::InProcess;
    use semaffore_core::Monotonic;
    use semaffore_core::{Change, ChangeFeed, ConfigIdentity, Difference, Transport};
    use semaffore_core::{FlagSetState, Registry, Snapshot};
    use semaffore_http::{Broadcaster, Closed, WS_PATH, WS_QUEUE, WsSettings};
    use semaffore_http::{Connections, Counted, DEFAULT_DRAIN, ListenLimits, serve_any};
    use semaffore_http::{Settings, router};
    use semaffore_stream::limiter::{Caps, Limiter};
    use semaffore_testhelpers::{test_timeout, within_test_timeout};
    use tokio::io::{AsyncReadExt as _, AsyncWriteExt as _};
    use tokio::net::{TcpSocket, TcpStream};
    use tokio_tungstenite::WebSocketStream;
    use tokio_tungstenite::tungstenite::client::IntoClientRequest as _;
    use tokio_tungstenite::tungstenite::http::HeaderValue;
    use tokio_tungstenite::tungstenite::protocol::CloseFrame;
    use tokio_tungstenite::tungstenite::protocol::frame::coding::CloseCode;
    use tokio_tungstenite::tungstenite::{Error, Message};

    const KEY_A: &str = "a";
    const KEY_B: &str = "b";

    type Client = WebSocketStream<TcpStream>;

    /// Wait for `ready`, up to a far bound.
    async fn until(what: &str, ready: impl Fn() -> bool + Send + Sync) {
        let wait = async {
            while !ready() {
                tokio::task::yield_now().await;
            }
        };
        let waited = tokio::time::timeout(test_timeout(), wait).await;
        assert!(waited.is_ok(), "{what}");
    }

    /// A flag set with one flag for each name, all serving `value`.
    fn set(name: &str, key_name: Option<&str>, flags: &[&str], value: u8) -> FlagSetState {
        let text = flags.iter().fold(String::new(), |mut text, flag| {
            let _ = writeln!(
                text,
                "{flag}:\n  variations: {{v: {value}}}\n  defaultRule: {{variation: v}}"
            );
            text
        });
        let flags = semaffore_testhelpers::flags(&text).expect("flags");
        semaffore_testhelpers::flag_set(
            name.to_owned(),
            key_name
                .map(|name| ApiKey::from(sample_value(name)))
                .into_iter()
                .collect(),
            (flags.0, semaffore_eval::Queries::default()),
            value.to_string(),
            Arc::default(),
        )
    }

    struct Rig {
        registry: Arc<Registry>,
        broadcaster: Arc<Broadcaster>,
        limiter: Arc<Limiter>,
        address: SocketAddr,
        /// Stops the listener.
        stop: tokio::sync::oneshot::Sender<()>,
        served: tokio::task::JoinHandle<std::io::Result<()>>,
        /// What `/info` reads of the listener.
        connections: Arc<Connections>,
        _feed: Arc<ChangeFeed>,
    }

    impl Rig {
        fn new() -> Self {
            Self::with(None)
        }

        fn with(in_process: Option<Arc<InProcess>>) -> Self {
            Self::listening(in_process, 0)
        }

        /// A listener of at most `places` connections; zero is no limit.
        fn listening(in_process: Option<Arc<InProcess>>, places: usize) -> Self {
            let registry = Arc::new(Registry::default());
            let feed = Arc::new(ChangeFeed::new());
            registry.tell_changes(Arc::<ChangeFeed>::clone(&feed));
            registry.store(snapshot_of(vec![
                set("a", Some(KEY_A), &["f"], 1),
                set("b", Some(KEY_B), &["f"], 1),
            ]));
            let broadcaster = Arc::new(Broadcaster::default());
            let lane = feed.subscribe(Transport::WebSocket);
            tokio::spawn(semaffore_http::publish_changes(
                Arc::clone(&broadcaster),
                lane,
                in_process,
            ));
            let limiter = Arc::new(Limiter::new(
                Caps::default(),
                Arc::new(Monotonic::start()),
                Box::new(|| 0.0),
            ));
            let settings = Settings {
                streams: Some(Arc::clone(&limiter)),
                ws: Some(WsSettings {
                    broadcaster: Arc::clone(&broadcaster),
                    allowed_origins: vec!["https://listed.test".to_owned()],
                    debug: false,
                }),
                ..Settings::default()
            };
            let state = app_state(Arc::clone(&registry), settings);
            // a small buffer, so that a client that does not read holds a write back
            let socket = TcpSocket::new_v4().expect("socket");
            socket.set_send_buffer_size(1 << 14).expect("buffer");
            socket
                .bind("127.0.0.1:0".parse().expect("address"))
                .expect("bind");
            let listener = socket.listen(64).expect("listen");
            let address = listener.local_addr().expect("address");
            let limits = ListenLimits::api(false, DEFAULT_DRAIN).with_streams();
            let (stop, stopped) = tokio::sync::oneshot::channel::<()>();
            let connections = Arc::new(Connections::new(NonZeroUsize::new(places)));
            let listener = Counted::new(listener, Arc::clone(&connections));
            let served = tokio::spawn(serve_any(listener, router(state), None, limits, async {
                let _ = stopped.await;
            }));
            Self {
                registry,
                broadcaster,
                limiter,
                address,
                stop,
                served,
                connections,
                _feed: feed,
            }
        }

        /// The answer to the handshake: the client, or the status and body of the refusal.
        async fn connect(
            &self,
            path: &str,
            key_name: Option<&str>,
            origin: Option<&str>,
        ) -> Result<Client, (u16, String)> {
            let mut request = format!("ws://{}{path}", self.address)
                .into_client_request()
                .expect("request");
            let headers = request.headers_mut();
            let text = |value: &str| HeaderValue::from_str(value).expect("header");
            if let Some(name) = key_name {
                headers.insert("x-api-key", text(&sample_value(name)));
            }
            if let Some(origin) = origin {
                headers.insert("origin", text(origin));
            }
            let socket = TcpStream::connect(self.address).await.expect("connect");
            match tokio_tungstenite::client_async(request, socket).await {
                Ok((client, _)) => Ok(client),
                Err(Error::Http(answer)) => {
                    let body = answer.body().clone().unwrap_or_default();
                    let body = String::from_utf8_lossy(&body).into_owned();
                    Err((answer.status().as_u16(), body))
                }
                Err(other) => panic!("{other}"),
            }
        }

        async fn client(&self, key_name: &str) -> Client {
            let client = self
                .connect(WS_PATH, Some(key_name), None)
                .await
                .expect("open");
            // the registration is made by the task of the connection
            let want = usize::try_from(self.limiter.open()).expect("count");
            until("registered", || self.broadcaster.clients() >= want).await;
            client
        }

        fn store(&self, a: &[&str], a_value: u8, b_value: u8) {
            let previous = self.registry.load();
            let sets = vec![
                set("a", Some(KEY_A), a, a_value),
                set("b", Some(KEY_B), &["f"], b_value),
            ];
            self.registry.store(Snapshot::after(&previous, sets));
        }

        /// A change of flag set `a` as of the snapshot `number`, naming one added flag.
        fn notice(&self, number: Option<u64>, added: &[&str]) {
            let snapshot = self.registry.load();
            let set = snapshot.resolve(&sample_value(KEY_A)).expect("a");
            let identity: ConfigIdentity = snapshot.identity(&set);
            let other = Registry::default();
            let feed = Arc::new(ChangeFeed::new());
            other.tell_changes(Arc::<ChangeFeed>::clone(&feed));
            other.store(snapshot_of(vec![self::set("a", None, &["f"], 1)]));
            let mut lane = feed.subscribe(Transport::WebSocket);
            let both: Vec<&str> = std::iter::once("f").chain(added.iter().copied()).collect();
            other.store(snapshot_of(vec![self::set("a", None, &both, 1)]));
            let difference: Difference = futures_util::FutureExt::now_or_never(lane.next())
                .flatten()
                .expect("a change")
                .difference;
            self.broadcaster.publish(&Change {
                flag_set: "a".to_owned(),
                difference,
                identity: ConfigIdentity {
                    number: number.unwrap_or(identity.number),
                    ..identity
                },
                served: None,
                removed: false,
            });
        }

        async fn gone(&self, left: usize) {
            until("gone", || self.broadcaster.clients() <= left).await;
        }
    }

    /// How the messages of the relay ended.
    #[derive(Debug, PartialEq, Eq)]
    enum Ended {
        /// A close frame, with its code if it has one.
        Close(Option<CloseCode>),
        /// The end of the stream or a failed read, with no close frame.
        Lost,
    }

    /// The next text or how the messages ended; pings are passed over.
    async fn next(client: &mut Client) -> Result<String, Ended> {
        let read = async {
            loop {
                match client.next().await {
                    Some(Ok(Message::Text(text))) => return Ok(text.as_str().to_owned()),
                    Some(Ok(Message::Close(frame))) => {
                        return Err(Ended::Close(frame.map(|frame| frame.code)));
                    }
                    Some(Ok(_)) => {}
                    None | Some(Err(_)) => return Err(Ended::Lost),
                }
            }
        };
        let read = tokio::time::timeout(test_timeout(), read).await;
        read.expect("no message and no close")
    }

    fn added(flag: &str) -> String {
        format!("{{\"deleted\":{{}},\"added\":{{\"{flag}\":{{}}}},\"updated\":{{}}}}\n")
    }

    /// An upgraded socket keeps its place among the `maxConnections` of the listener until it ends: the next connection
    /// waits. The clock is the mock one, so the wait for no answer takes no time.
    #[rstest]
    #[case::one_place(1)]
    #[case::two_places(2)]
    #[tokio::test(start_paused = true)]
    async fn open_sockets_hold_the_places_of_the_listener(#[case] places: usize) {
        let rig = Rig::listening(None, places);
        let mut clients = Vec::new();
        for _ in 0..places {
            clients.push(rig.client(KEY_A).await);
        }
        let mut next = TcpStream::connect(rig.address).await.expect("connect");
        next.write_all(b"GET /none HTTP/1.1\r\nHost: x\r\n\r\n")
            .await
            .expect("write");
        let mut head = [0_u8; 12];
        let early = tokio::time::timeout(Duration::from_secs(1), next.peek(&mut head)).await;
        assert!(early.is_err(), "served over the limit");
        assert_eq!(rig.connections.open(), places, "sockets in `open`");
        drop(clients.pop());
        next.read_exact(&mut head)
            .await
            .expect("served once a socket has ended");
        assert_eq!(&head, b"HTTP/1.1 404");
    }

    #[rstest]
    #[tokio::test]
    async fn with_in_process_evaluation_a_message_holds_the_definitions() {
        let rig = Rig::with(Some(Arc::default()));
        let mut a = rig.client(KEY_A).await;
        rig.store(&["g"], 2, 1);
        let flag = |value| {
            format!("{{\"variations\":{{\"v\":{value}}},\"defaultRule\":{{\"variation\":\"v\"}}}}")
        };
        let want: Result<String, Ended> = Ok(format!(
            "{{\"deleted\":{{\"f\":{}}},\"added\":{{\"g\":{}}},\"updated\":{{}}}}\n",
            flag(1),
            flag(2)
        ));
        assert_eq!(next(&mut a).await, want);
        rig.store(&["g"], 3, 1);
        let want: Result<String, Ended> = Ok(format!(
            "{{\"deleted\":{{}},\"added\":{{}},\"updated\":{{\"g\":{{\"old_value\":{},\"new_value\":{}}}}}}}\n",
            flag(2),
            flag(3)
        ));
        assert_eq!(next(&mut a).await, want);
    }

    #[rstest]
    #[tokio::test]
    async fn a_stream_sends_the_names_of_the_changed_flags_of_its_own_flag_set() {
        let rig = Rig::new();
        let mut a = rig.client(KEY_A).await;
        let mut b = rig.client(KEY_B).await;
        rig.store(&["f", "g<&"], 2, 1);
        let want: Result<String, Ended> = Ok(
            "{\"deleted\":{},\"added\":{\"g\\u003c\\u0026\":{}},\"updated\":{\"f\":{}}}\n"
                .to_owned(),
        );
        assert_eq!(next(&mut a).await, want);
        rig.store(&["f", "g<&"], 2, 3);
        assert_eq!(
            next(&mut b).await,
            Ok("{\"deleted\":{},\"added\":{},\"updated\":{\"f\":{}}}\n".to_owned()),
            "nothing of the flag set a was sent to b"
        );
    }

    /// A connection to the listener that has sent `request`.
    async fn sent(rig: &Rig, request: &str) -> TcpStream {
        let mut plain = TcpStream::connect(rig.address).await.expect("connect");
        plain.write_all(request.as_bytes()).await.expect("write");
        plain
    }

    #[rstest]
    #[case::no_key(None, None, Some(401))]
    #[case::another_origin(Some(KEY_A), Some("https://other.test"), Some(403))]
    #[case::a_listed_origin(Some(KEY_A), Some("https://listed.test"), None)]
    #[tokio::test]
    async fn get_stream_v1_ws_flag_change_refused(
        #[case] key_name: Option<&str>,
        #[case] origin: Option<&str>,
        #[case] want: Option<u16>,
    ) {
        let got = Rig::new().connect(WS_PATH, key_name, origin).await;
        assert_eq!(got.err().map(|refused| refused.0), want);
    }

    #[rstest]
    #[tokio::test]
    async fn a_request_that_is_no_handshake_is_a_bad_request() {
        let request = format!(
            "GET {WS_PATH} HTTP/1.1\r\nHost: x\r\nX-API-Key: {}\r\nConnection: close\r\n\r\n",
            sample_value(KEY_A)
        );
        let rig = Rig::new();
        let mut plain = sent(&rig, &request).await;
        let mut answer = String::new();
        plain.read_to_string(&mut answer).await.expect("read");
        assert!(answer.starts_with("HTTP/1.1 400 "), "{answer}");
        assert!(answer.ends_with("\r\n\r\nBad Request\n"), "{answer}");
    }

    /// The Go relay still serves a deprecated path; this relay never did, so it is a path like any unknown one.
    #[rstest]
    #[case::no_key(None)]
    #[case::a_key(Some(KEY_A))]
    #[tokio::test]
    async fn the_deprecated_path_of_the_go_relay_is_an_unknown_path(
        #[case] key_name: Option<&str>,
    ) {
        let rig = Rig::new();
        let header = key_name.map_or_else(String::new, |name| {
            format!("X-API-Key: {}\r\n", sample_value(name))
        });
        let answer = async |path: &str| {
            let request = format!(
                "GET {path} HTTP/1.1\r\nHost: x\r\n{header}Connection: Upgrade, close\r\n\
                 Upgrade: websocket\r\nSec-WebSocket-Version: 13\r\n\
                 Sec-WebSocket-Key: {}\r\n\r\n",
                STANDARD.encode([7_u8; 16])
            );
            let mut plain = sent(&rig, &request).await;
            let mut answer = String::new();
            let read = plain.read_to_string(&mut answer);
            let read = tokio::time::timeout(test_timeout(), read).await;
            read.expect("an answer that ends").expect("read");
            // the date is the only part that differs from one answer to the next
            let lines = answer.split("\r\n");
            let lines = lines.filter(|line| !line.starts_with("date: "));
            lines.map(str::to_owned).collect::<Vec<_>>()
        };
        let unknown = answer("/nope").await;
        assert_eq!(
            unknown.first().map(String::as_str),
            Some("HTTP/1.1 404 Not Found")
        );
        assert_eq!(answer("/ws/v1/flag/change").await, unknown);
    }

    /// What waits for a connection goes out ahead of what its client sent, so a client that never stops sending does
    /// not hold back a change. The first change stalls the write, so the frames of the client and the second change
    /// both wait when the write ends.
    #[rstest]
    #[tokio::test]
    async fn a_change_that_waits_is_sent_ahead_of_what_the_client_sent() {
        let rig = Rig::new();
        let mut client = rig.client(KEY_A).await;
        let names = huge();
        rig.notice(None, &names.iter().map(String::as_str).collect::<Vec<_>>());
        let mut first = [0_u8; 1];
        let arrived = client.get_ref().peek(&mut first);
        let arrived = tokio::time::timeout(test_timeout(), arrived).await;
        assert_eq!(arrived.expect("no write").expect("peek"), 1);
        // masked frames with a zero mask: 100 text frames of one byte, then a close
        let mut frames = [0x81, 0x81, 0, 0, 0, 0, b'x'].repeat(100);
        frames.extend([0x88, 0x80, 0, 0, 0, 0]);
        client.get_ref().writable().await.expect("writable");
        assert_eq!(
            client.get_ref().try_write(&frames).expect("write"),
            frames.len()
        );
        rig.notice(None, &["second"]);
        let text = next(&mut client).await.expect("the first change");
        assert!(text.len() > 8_000_000, "{}", text.len());
        assert_eq!(next(&mut client).await, Ok(added("second")));
    }

    #[rstest]
    #[tokio::test]
    async fn a_client_gets_no_change_older_than_the_state_it_joined_at() {
        let rig = Rig::new();
        rig.store(&["f", "before"], 1, 1);
        let mut client = rig.client(KEY_A).await;
        rig.notice(Some(0), &["older"]);
        rig.notice(None, &["current"]);
        assert_eq!(next(&mut client).await, Ok(added("current")));
    }

    #[rstest]
    #[tokio::test]
    async fn a_client_is_closed_when_its_access_ends_or_the_relay_drains() {
        let rig = Rig::new();
        let mut client = rig.client(KEY_A).await;
        let previous = rig.registry.load();
        let revoked = vec![set("b", Some(KEY_B), &["f"], 1)];
        rig.registry.store(Snapshot::after(&previous, revoked));
        assert_eq!(
            next(&mut client).await,
            Err(Ended::Close(Some(CloseCode::Away))),
            "revoked"
        );
        let mut client = rig.client(KEY_B).await;
        rig.limiter.end_all();
        assert_eq!(
            next(&mut client).await,
            Err(Ended::Close(Some(CloseCode::Away))),
            "drain"
        );
    }

    /// The stop of the listener does not wait for an upgraded connection; `end_all`, as the signal task calls it, closes
    /// it.
    #[rstest]
    #[tokio::test]
    async fn the_connections_outlive_the_listener_and_end_all_closes_them_with_1001() {
        let rig = Rig::new();
        let mut client = rig.client(KEY_A).await;
        assert!(rig.stop.send(()).is_ok());
        let wait = async {
            while TcpStream::connect(rig.address).await.is_ok() {
                tokio::task::yield_now().await;
            }
        };
        let closed = tokio::time::timeout(test_timeout(), wait).await;
        assert!(closed.is_ok(), "the listener still accepts");
        // a round trip through the connection: the listener has had its turn to return
        client.send(Message::Ping("p".into())).await.expect("ping");
        let pong = async { while !matches!(client.next().await, Some(Ok(Message::Pong(_)))) {} };
        let pong = tokio::time::timeout(test_timeout(), pong).await;
        assert!(pong.is_ok(), "no pong");
        assert_eq!(rig.limiter.open(), 1, "a connection is open");
        let served = tokio::time::timeout(test_timeout(), rig.served).await;
        assert!(matches!(served, Ok(Ok(Ok(())))), "{served:?}");
        rig.limiter.end_all();
        assert_eq!(
            next(&mut client).await,
            Err(Ended::Close(Some(CloseCode::Away)))
        );
        drop(client);
        until("released", || rig.limiter.open() == 0).await;
    }

    /// A socket dropped as soon as the close frame is sent answers a later write of the client with a reset, and the
    /// write after that fails. The client here reads nothing until both of its writes are taken. The clock is paused
    /// and the runtime is never idle from the close frame to the writes, so the bound of the hold cannot pass.
    #[rstest]
    #[tokio::test]
    async fn a_client_that_answers_late_in_the_hold_has_its_writes_taken() {
        let rig = Rig::new();
        let mut client = rig.client(KEY_A).await;
        tokio::time::pause();
        rig.limiter.end_all();
        // the close frame with 1001, unread: pings may be ahead of it
        let sent = async {
            let mut head = [0_u8; 64];
            loop {
                let read = client.get_ref().peek(&mut head).await.expect("peek");
                let seen = head.get(..read).expect("read");
                if seen.windows(4).any(|bytes| bytes == [0x88, 2, 0x03, 0xe9]) {
                    return;
                }
                tokio::task::yield_now().await;
            }
        };
        within_test_timeout("the close frame", sent).await.unwrap();
        for write in ["the first", "the second"] {
            let pong = client.send(Message::Pong("p".into())).await;
            assert!(pong.is_ok(), "{write} write: {pong:?}");
        }
        assert_eq!(
            next(&mut client).await,
            Err(Ended::Close(Some(CloseCode::Away)))
        );
        tokio::time::resume();
        rig.gone(0).await;
    }

    /// gorilla's close handler sends the close back with the code of the client; without it the client sees 1006.
    #[rstest]
    #[case::with_a_code(Some(CloseCode::Normal))]
    #[case::without_one(None)]
    #[tokio::test]
    async fn get_stream_v1_ws_flag_change_close(#[case] code: Option<CloseCode>) {
        let rig = Rig::new();
        let mut client = rig.client(KEY_A).await;
        let frame = code.map(|code| CloseFrame {
            code,
            reason: "".into(),
        });
        client.close(frame).await.expect("close");
        assert_eq!(next(&mut client).await, Err(Ended::Close(code)));
        rig.gone(0).await;
    }

    /// The read of the relay fails: the client is let go, and no close of the relay is counted.
    #[rstest]
    #[tokio::test]
    async fn a_client_that_leaves_without_a_close_is_let_go() {
        let rig = Rig::new();
        drop(rig.client(KEY_A).await);
        rig.gone(0).await;
        assert_eq!(rig.broadcaster.closed(), Closed::default());
    }

    #[rstest]
    #[tokio::test]
    async fn a_message_above_the_limit_closes_with_1009() {
        let rig = Rig::new();
        let mut client = rig.client(KEY_A).await;
        client
            .send(Message::text("x".repeat(513)))
            .await
            .expect("send");
        assert_eq!(
            next(&mut client).await,
            Err(Ended::Close(Some(CloseCode::Size)))
        );
    }

    /// The publications run ahead of the task of the connection: nothing here yields between them.
    #[rstest]
    #[tokio::test]
    async fn a_client_with_a_full_queue_is_closed_and_counted() {
        let rig = Rig::new();
        let mut client = rig.client(KEY_A).await;
        for _ in 0..=WS_QUEUE {
            rig.notice(None, &["g"]);
        }
        assert_eq!(
            next(&mut client).await,
            Err(Ended::Close(Some(CloseCode::Away)))
        );
        let want = Closed {
            queue_full: 1,
            ..Closed::default()
        };
        assert_eq!(rig.broadcaster.closed(), want);
    }

    /// Flag names that together no socket buffer of the two sides holds; a YAML key has at most 1024 bytes.
    fn huge() -> Vec<String> {
        (0..8000).map(|number| format!("{number:0>1000}")).collect()
    }

    /// Publish the change that adds `huge()`, and read it on each of `clients`. The reads run at once: the write to a
    /// client that is not read waits, and the relay cuts it at its write limit while another client is still read.
    async fn flood(rig: &Rig, clients: &mut [Client]) {
        let names = huge();
        rig.notice(None, &names.iter().map(String::as_str).collect::<Vec<_>>());
        for text in join_all(clients.iter_mut().map(next)).await {
            let text = text.expect("the change");
            assert!(text.len() > 8_000_000, "{}", text.len());
        }
    }

    #[rstest]
    #[tokio::test]
    async fn one_stalled_client_is_closed_and_the_others_get_every_change() {
        let rig = Rig::new();
        let stalled = rig.client(KEY_A).await;
        let mut others = [rig.client(KEY_A).await, rig.client(KEY_A).await];
        flood(&rig, &mut others).await;
        for name in ["one", "two", "three"] {
            rig.notice(None, &[name]);
            for client in &mut others {
                assert_eq!(next(client).await, Ok(added(name)));
            }
        }
        // past the write limit, on the mock clock: nothing is waited for
        tokio::time::pause();
        tokio::time::advance(Duration::from_secs(11)).await;
        tokio::time::resume();
        rig.gone(2).await;
        let want = Closed {
            write_timeouts: 1,
            ..Closed::default()
        };
        assert_eq!(rig.broadcaster.closed(), want);
        drop(stalled);
    }

    /// The client, with the relay held in the write of a huge change and `names` waiting behind it.
    async fn behind(rig: &Rig, names: &[&str]) -> Client {
        let client = rig.client(KEY_A).await;
        let many = huge();
        rig.notice(None, &many.iter().map(String::as_str).collect::<Vec<_>>());
        // the start of a text frame, behind the pings of two bytes that may have gone: the relay is in the write,
        // which the buffers cannot hold
        let writing = async {
            let mut head = [0_u8; 64];
            loop {
                let read = client.get_ref().peek(&mut head).await.expect("peek");
                let mut frames = head.iter().take(read).step_by(2);
                if frames.find(|first| **first != 0x89) == Some(&0x81) {
                    return;
                }
                tokio::task::yield_now().await;
            }
        };
        let writing = tokio::time::timeout(test_timeout(), writing).await;
        assert!(writing.is_ok(), "no write");
        for name in names {
            rig.notice(None, &[name]);
        }
        client
    }

    /// As with the ping task of semaphore, which shares the write turn with the writers: changes that wait hold back
    /// no ping, so that a client that answers is not taken for a silent one.
    #[rstest]
    #[tokio::test]
    async fn a_ping_that_is_due_goes_ahead_of_the_changes_that_wait() {
        let rig = Rig::new();
        let mut client = behind(&rig, &["one", "two", "three"]).await;
        tokio::time::pause();
        tokio::time::advance(Duration::from_secs(2)).await;
        tokio::time::resume();
        let huge = next(&mut client).await.map(|text| text.len() > 1000);
        assert_eq!(huge, Ok(true));
        let after = client.next().await;
        assert!(matches!(after, Some(Ok(Message::Ping(_)))), "{after:?}");
        for name in ["one", "two", "three"] {
            assert_eq!(next(&mut client).await, Ok(added(name)));
        }
    }

    /// As with the read loop of semaphore, which runs beside the writers: a close is read while changes wait, and
    /// none of them follows it.
    #[rstest]
    #[tokio::test]
    async fn a_close_of_the_client_is_read_ahead_of_the_changes_that_wait() {
        let rig = Rig::new();
        let mut client = behind(&rig, &["one", "two", "three"]).await;
        client.close(None).await.expect("close");
        let first = next(&mut client).await.map(|text| text.len() > 1000);
        assert_eq!(first, Ok(true));
        assert_eq!(next(&mut client).await, Err(Ended::Close(None)));
        rig.gone(0).await;
        assert_eq!(rig.broadcaster.closed(), Closed::default());
    }

    #[rstest]
    #[tokio::test]
    async fn a_write_that_waits_is_cut_when_the_access_ends() {
        let rig = Rig::new();
        let stalled = rig.client(KEY_A).await;
        let mut healthy = [rig.client(KEY_A).await];
        flood(&rig, &mut healthy).await;
        let previous = rig.registry.load();
        let revoked = vec![set("b", Some(KEY_B), &["f"], 1)];
        rig.registry.store(Snapshot::after(&previous, revoked));
        rig.gone(0).await;
        assert_eq!(
            rig.broadcaster.closed(),
            Closed::default(),
            "not by the write limit"
        );
        drop(stalled);
    }

    /// A client that answers no ping: it reads nothing, so its library sends no pong.
    #[rstest]
    #[tokio::test]
    async fn a_client_that_answers_no_ping_is_closed() {
        let rig = Rig::new();
        let silent = rig.client(KEY_A).await;
        tokio::time::pause();
        tokio::time::advance(Duration::from_secs(61)).await;
        tokio::time::resume();
        rig.gone(0).await;
        drop(silent);
    }

    const NONE: &[&str] = &[];
    const APP: &[&str] = &["https://app.example"];
    const PORT: &[&str] = &["https://app.example:8443"];
    const PLAIN: &[&str] = &["http://app.example"];
    const STAR: &[&str] = &["*"];
    const LOOPBACK: &[&str] = &["http://127.0.0.1"];

    /// The rows of semaphore `ws_guard_test.go` `TestWSFlagChange_Handler_origin`; the entries are as the configuration
    /// reads them, without the default port and in lower case.
    #[rstest]
    #[case::no_origin("", NONE, true)]
    #[case::same_host("http://relay.test:1031", NONE, true)]
    #[case::another_host("https://evil.example", NONE, false)]
    #[case::listed("https://app.example", APP, true)]
    #[case::listed_in_upper_case("https://APP.example", APP, true)]
    #[case::not_listed("https://evil.example", APP, false)]
    #[case::listed_plain("http://app.example", PLAIN, true)]
    #[case::listed_port("https://app.example:8443", PORT, true)]
    #[case::without_the_listed_port("https://app.example", PORT, false)]
    #[case::a_port_not_listed("https://app.example:8443", APP, false)]
    #[case::the_default_port("https://app.example:443", APP, true)]
    #[case::star("https://anything.example", STAR, true)]
    #[case::no_scheme_no_host("://", NONE, false)]
    #[case::null("null", NONE, false)]
    #[case::a_tab_in_the_scheme("ht\ttp://relay.test:1031", NONE, false)]
    #[case::backslashes("http:\\\\relay.test:1031", NONE, false)]
    #[case::ws_scheme("ws://app.example", NONE, false)]
    #[case::user_info("https://user\u{40}app.example", APP, false)]
    #[case::a_path("https://app.example/path", APP, false)]
    #[case::a_query("https://app.example?q=1", APP, false)]
    #[case::a_fragment("https://app.example#frag", APP, false)]
    #[case::a_slash("https://app.example/", APP, false)]
    #[case::a_dot_segment("https://app.example/.", APP, false)]
    #[case::two_dot_segment("https://app.example/..", APP, false)]
    #[case::an_encoded_dot("https://app.example/%2e", APP, false)]
    #[case::no_slashes("https:app.example", APP, false)]
    #[case::one_slash("https:/app.example", APP, false)]
    #[case::three_slashes("https:///app.example", APP, false)]
    #[case::an_empty_user("https://\u{40}app.example", APP, false)]
    #[case::an_empty_query("https://app.example?", APP, true)]
    #[case::an_empty_fragment("https://app.example#", APP, true)]
    #[case::two_question_marks("https://app.example??", APP, false)]
    #[case::two_hashes("https://app.example##", APP, false)]
    #[case::an_empty_port("https://app.example:", APP, true)]
    #[case::a_port_with_a_zero("https://app.example:0443", APP, false)]
    #[case::upper_case_scheme_and_host("HTTPS://APP.Example:443", APP, true)]
    #[case::same_host_in_upper_case("http://RELAY.test:1031", NONE, true)]
    #[case::same_host_with_a_path("http://relay.test:1031/.", NONE, false)]
    #[case::same_host_port_with_a_zero("http://relay.test:01031", NONE, false)]
    #[case::a_short_loopback("http://127.1", LOOPBACK, false)]
    fn origin_allowed(#[case] origin: &str, #[case] allowed: &[&str], #[case] want: bool) {
        let allowed: Vec<String> = allowed.iter().map(|&entry| entry.to_owned()).collect();
        let got =
            semaffore_http::origin_allowed(Some(origin), Some("relay.test:1031"), false, &allowed);
        assert_eq!(got, want);
    }

    /// With the stream off the paths are not there, whatever the request carries.
    #[rstest]
    #[tokio::test]
    async fn with_the_stream_off_its_path_is_not_found() {
        let state = app_state(Arc::new(Registry::default()), Settings::default());
        let request = axum::extract::Request::get(WS_PATH)
            .body(axum::body::Body::empty())
            .expect("request");
        let answer = tower::ServiceExt::oneshot(router(state), request).await;
        assert_eq!(answer.expect("infallible").status(), 404);
    }

    const SWITCHED: &str = "HTTP/1.1 101 ";
    const BAD: &str = "HTTP/1.1 400 ";
    /// A nonce of 16 bytes and one of 15.
    const NONCE: [u8; 16] = [7; 16];

    fn nonce(length: usize) -> String {
        STANDARD.encode(NONCE.get(..length).unwrap_or_default())
    }

    /// The rows of gorilla `Upgrade`, which semaphore answers a handshake with.
    #[rstest]
    #[case::a_plain_one("Upgrade", "websocket", "13", nonce(16), SWITCHED)]
    #[case::a_list_of_versions("Upgrade", "websocket", "12, 13", nonce(16), SWITCHED)]
    #[case::a_list_of_protocols("Upgrade", "h2c, WebSocket", "13", nonce(16), SWITCHED)]
    #[case::no_base64("Upgrade", "websocket", "13", "x".to_owned(), BAD)]
    #[case::an_origin_that_is_no_ascii(
        "Upgrade",
        "websocket\r\nOrigin: http://\u{e9}vil.test",
        "13",
        nonce(16),
        "HTTP/1.1 403 "
    )]
    #[case::fifteen_bytes("Upgrade", "websocket", "13", nonce(15), BAD)]
    #[case::another_protocol("Upgrade", "h2c", "13", nonce(16), "HTTP/1.1 426 ")]
    #[case::two_lines_of_connection(
        "keep-alive\r\nConnection: Upgrade",
        "websocket",
        "13",
        nonce(16),
        SWITCHED
    )]
    #[case::upgrade_behind_what_is_no_token_list(
        "keep alive, Upgrade",
        "websocket",
        "13",
        nonce(16),
        BAD
    )]
    #[tokio::test]
    async fn get_stream_v1_ws_flag_change(
        #[case] connection: &str,
        #[case] upgrade: &str,
        #[case] version: &str,
        #[case] nonce: String,
        #[case] want: &str,
    ) {
        let request = include_str!("../fixtures/ws_01.txt")
            .replace('\n', "\r\n")
            .replace("@WS_PATH@", WS_PATH)
            .replacen("@_@", &(sample_value(KEY_A)), 1)
            .replace("@connection@", connection)
            .replace("@upgrade@", upgrade)
            .replace("@version@", version)
            .replace("@nonce@", &nonce.clone());
        let rig = Rig::new();
        let mut plain = sent(&rig, &request).await;
        let mut answer = Vec::new();
        while !answer.windows(4).any(|end| end == b"\r\n\r\n") {
            let read = plain.read_buf(&mut answer);
            assert_ne!(read.await.expect("read"), 0);
        }
        let answer = String::from_utf8_lossy(&answer).to_lowercase();
        assert!(answer.starts_with(&want.to_lowercase()), "{answer}");
        if want.ends_with("426 ") {
            assert!(answer.contains("\r\nupgrade: websocket\r\n"), "{answer}");
        }
    }

    #[rstest]
    #[tokio::test]
    async fn a_caller_without_a_key_is_sent_the_public_changes_alone() {
        let rig = Rig::new();
        let sets = |keyed: u8, open: u8| {
            vec![
                set("a", Some(KEY_A), &["f"], keyed),
                set("open", None, &["p"], open),
            ]
        };
        rig.registry.store(snapshot_of(sets(1, 1)));
        let mut anonymous = rig.connect(WS_PATH, None, None).await.expect("open");
        until("registered", || rig.broadcaster.clients() == 1).await;
        for (keyed, open) in [(2, 1), (2, 2)] {
            let previous = rig.registry.load();
            rig.registry
                .store(Snapshot::after(&previous, sets(keyed, open)));
        }
        assert_eq!(
            next(&mut anonymous).await,
            Ok("{\"deleted\":{},\"added\":{},\"updated\":{\"p\":{}}}\n".to_owned())
        );
    }

    /// The difference that a publication of the flags `after`, all serving `value`, makes to a set with the flag `f`.
    fn difference(after: &[&str], value: u8) -> Difference {
        let registry = Registry::default();
        let feed = Arc::new(ChangeFeed::new());
        registry.tell_changes(Arc::<ChangeFeed>::clone(&feed));
        registry.store(snapshot_of(vec![set("a", None, &["f"], 1)]));
        let mut lane = feed.subscribe(Transport::WebSocket);
        registry.store(snapshot_of(vec![set("a", None, after, value)]));
        futures_util::FutureExt::now_or_never(lane.next())
            .flatten()
            .expect("a change")
            .difference
    }

    /// The definition of a flag that serves `value`.
    fn definition(value: u8) -> String {
        format!("{{\"variations\":{{\"v\":{value}}},\"defaultRule\":{{\"variation\":\"v\"}}}}")
    }

    /// `{"key":body}`, or `{}` for no key.
    fn member(flag: Option<&str>, body: &str) -> String {
        flag.map_or_else(|| "{}".to_owned(), |flag| format!("{{\"{flag}\":{body}}}"))
    }

    #[rstest]
    #[case::an_added_flag(&["f", "g"], 1, None, Some(("g", 1)), None)]
    #[case::a_deleted_flag(&[], 1, Some(("f", 1)), None, None)]
    #[case::an_updated_flag(&["f"], 2, None, None, Some(("f", 1, 2)))]
    fn full_message(
        #[case] after: &[&str],
        #[case] value: u8,
        #[case] deleted: Option<(&str, u8)>,
        #[case] added: Option<(&str, u8)>,
        #[case] updated: Option<(&str, u8, u8)>,
    ) {
        let side = |told: Option<(&str, u8)>| {
            member(
                told.map(|(flag, _)| flag),
                &told.map_or_else(String::new, |(_, value)| definition(value)),
            )
        };
        let sides = updated.map(|(_, before, after)| {
            format!(
                "{{\"old_value\":{},\"new_value\":{}}}",
                definition(before),
                definition(after)
            )
        });
        let want = format!(
            "{{\"deleted\":{},\"added\":{},\"updated\":{}}}\n",
            side(deleted),
            side(added),
            member(updated.map(|(flag, ..)| flag), &sides.unwrap_or_default())
        );
        let got = semaffore_http::full_message(&difference(after, value), &InProcess::default());
        assert_eq!(got.expect("text"), want);
    }

    #[rstest]
    #[case::the_names_alone(
        false,
        &["f", "g"],
        "{\"deleted\":{},\"added\":{\"g\":{}},\"updated\":{}}\n"
    )]
    #[case::a_deleted_name(false, &[], "{\"deleted\":{\"f\":{}},\"added\":{},\"updated\":{}}\n")]
    #[case::the_definitions_with_in_process_evaluation(
        true,
        &["f", "g"],
        "{\"deleted\":{},\"added\":{\"g\":{\"variations\":{\"v\":1},\"defaultRule\":{\"variation\":\"v\"}}},\"updated\":{}}\n"
    )]
    #[tokio::test]
    async fn publish_changes(#[case] in_process: bool, #[case] flags: &[&str], #[case] want: &str) {
        let rig = Rig::with(in_process.then(Arc::default));
        let mut client = rig.client(KEY_A).await;
        rig.store(flags, 1, 1);
        let got = next(&mut client).await.expect("a message");
        assert_eq!(got, want);
    }
}
