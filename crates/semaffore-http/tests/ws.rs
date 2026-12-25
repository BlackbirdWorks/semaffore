//! The change stream over WebSocket, through a listener and a client library: the rows of semaphore
//! `ws_guard_test.go`, `websocket_test.go`, `websocket_newest_test.go`, `websocket_join_test.go` and
//! `websocket_pool_test.go`. The frame of a change has the text recorded from the Go relay.

#[cfg(test)]
mod rows {
    use std::fmt::Write as _;
    use std::net::SocketAddr;
    use std::sync::Arc;
    use std::time::Duration;

    use base64::Engine as _;
    use base64::engine::general_purpose::STANDARD;
    use futures_util::{SinkExt as _, StreamExt as _};
    use semaffore_config::ApiKey;
    use semaffore_core::changes::{Change, ChangeFeed, ConfigIdentity, Difference, Transport};
    use semaffore_core::inprocess::InProcess;
    use semaffore_core::ratelimit::Monotonic;
    use semaffore_core::state::{FlagSetState, Registry, Snapshot, Status};
    use semaffore_http::{AppState, Settings, router};
    use semaffore_http::{
        Broadcaster, Closed, WS_PATH, WS_QUEUE, WsSettings, origin_allowed, publish_changes,
    };
    use semaffore_http::{DEFAULT_DRAIN, ListenLimits, serve_any};
    use semaffore_stream::limiter::{Caps, Limiter};
    use semaffore_testhelpers::FixedClock;
    use tokio::net::{TcpSocket, TcpStream};
    use tokio_tungstenite::WebSocketStream;
    use tokio_tungstenite::tungstenite::client::IntoClientRequest as _;
    use tokio_tungstenite::tungstenite::http::HeaderValue;
    use tokio_tungstenite::tungstenite::protocol::frame::coding::CloseCode;
    use tokio_tungstenite::tungstenite::{Error, Message};

    const KEY_A_B64: &str = "a2V5LW9mLWE=";
    const KEY_B_B64: &str = "a2V5LW9mLWI=";

    type Client = WebSocketStream<TcpStream>;

    fn key(b64: &str) -> String {
        STANDARD
            .decode(b64)
            .ok()
            .and_then(|bytes| String::from_utf8(bytes).ok())
            .unwrap_or_default()
    }

    /// Wait for `ready`, up to a far bound.
    async fn until(what: &str, ready: impl Fn() -> bool + Send + Sync) {
        let wait = async {
            while !ready() {
                tokio::task::yield_now().await;
            }
        };
        let waited = tokio::time::timeout(Duration::from_secs(60), wait).await;
        assert!(waited.is_ok(), "{what}");
    }

    /// A flag set with one flag for each name, all serving `value`.
    fn set(name: &str, key_b64: Option<&str>, flags: &[&str], value: u8) -> FlagSetState {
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
            key_b64
                .map(|b64| ApiKey::from(key(b64)))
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
        _feed: Arc<ChangeFeed>,
    }

    impl Rig {
        fn new() -> Self {
            Self::with(None)
        }

        fn with(in_process: Option<Arc<InProcess>>) -> Self {
            let registry = Arc::new(Registry::new());
            let feed = Arc::new(ChangeFeed::new());
            registry.tell_changes(Arc::<ChangeFeed>::clone(&feed));
            registry.store(Snapshot::new(vec![
                set("a", Some(KEY_A_B64), &["f"], 1),
                set("b", Some(KEY_B_B64), &["f"], 1),
            ]));
            let broadcaster = Arc::new(Broadcaster::default());
            let lane = feed.subscribe(Transport::WebSocket);
            tokio::spawn(publish_changes(Arc::clone(&broadcaster), lane, in_process));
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
            let state = AppState {
                registry: Arc::clone(&registry),
                status: Arc::new(Status::new()),
                clock: Arc::new(FixedClock::epoch()),
                settings: Arc::new(settings),
            };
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
                _feed: feed,
            }
        }

        /// The answer to the handshake: the client, or the status and body of the refusal.
        async fn connect(
            &self,
            path: &str,
            key_b64: Option<&str>,
            origin: Option<&str>,
        ) -> Result<Client, (u16, String)> {
            let mut request = format!("ws://{}{path}", self.address)
                .into_client_request()
                .expect("request");
            let headers = request.headers_mut();
            let text = |value: &str| HeaderValue::from_str(value).expect("header");
            if let Some(b64) = key_b64 {
                headers.insert("x-api-key", text(&key(b64)));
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

        async fn client(&self, key_b64: &str) -> Client {
            let client = self
                .connect(WS_PATH, Some(key_b64), None)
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
                set("a", Some(KEY_A_B64), a, a_value),
                set("b", Some(KEY_B_B64), &["f"], b_value),
            ];
            self.registry.store(Snapshot::after(&previous, sets));
        }

        /// A change of flag set `a` as of the snapshot `number`, naming one added flag.
        fn notice(&self, number: Option<u64>, added: &[&str]) {
            let snapshot = self.registry.load();
            let set = snapshot.resolve(&key(KEY_A_B64)).expect("a");
            let identity: ConfigIdentity = snapshot.identity(&set);
            let other = Registry::new();
            let feed = Arc::new(ChangeFeed::new());
            other.tell_changes(Arc::<ChangeFeed>::clone(&feed));
            other.store(Snapshot::new(vec![self::set("a", None, &["f"], 1)]));
            let mut lane = feed.subscribe(Transport::WebSocket);
            let both: Vec<&str> = std::iter::once("f").chain(added.iter().copied()).collect();
            other.store(Snapshot::new(vec![self::set("a", None, &both, 1)]));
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

    /// The next text or the code of the close; pings are passed over.
    async fn next(client: &mut Client) -> Result<String, Option<CloseCode>> {
        let read = async {
            loop {
                match client.next().await {
                    Some(Ok(Message::Text(text))) => return Ok(text.as_str().to_owned()),
                    Some(Ok(Message::Close(frame))) => return Err(frame.map(|frame| frame.code)),
                    Some(Ok(_)) => {}
                    None | Some(Err(_)) => return Err(None),
                }
            }
        };
        let read = tokio::time::timeout(Duration::from_secs(60), read).await;
        read.expect("no message and no close")
    }

    fn added(flag: &str) -> String {
        format!("{{\"deleted\":{{}},\"added\":{{\"{flag}\":{{}}}},\"updated\":{{}}}}\n")
    }

    #[tokio::test]
    async fn with_in_process_evaluation_a_message_holds_the_definitions() {
        let rig = Rig::with(Some(Arc::default()));
        let mut a = rig.client(KEY_A_B64).await;
        rig.store(&["g"], 2, 1);
        let flag = |value| {
            format!("{{\"variations\":{{\"v\":{value}}},\"defaultRule\":{{\"variation\":\"v\"}}}}")
        };
        let want: Result<String, Option<CloseCode>> = Ok(format!(
            "{{\"deleted\":{{\"f\":{}}},\"added\":{{\"g\":{}}},\"updated\":{{}}}}\n",
            flag(1),
            flag(2)
        ));
        assert_eq!(next(&mut a).await, want);
        rig.store(&["g"], 3, 1);
        let want: Result<String, Option<CloseCode>> = Ok(format!(
            "{{\"deleted\":{{}},\"added\":{{}},\"updated\":{{\"g\":{{\"old_value\":{},\"new_value\":{}}}}}}}\n",
            flag(2),
            flag(3)
        ));
        assert_eq!(next(&mut a).await, want);
    }

    #[tokio::test]
    async fn a_stream_sends_the_names_of_the_changed_flags_of_its_own_flag_set() {
        let rig = Rig::new();
        let mut a = rig.client(KEY_A_B64).await;
        let mut b = rig.client(KEY_B_B64).await;
        rig.store(&["f", "g<&"], 2, 1);
        let want: Result<String, Option<CloseCode>> = Ok(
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

    #[tokio::test]
    async fn a_request_that_may_not_open_the_stream_is_answered_as_by_semaphore() {
        let rig = Rig::new();
        for (name, key_b64, origin, want) in [
            ("no key", None, None, Some(401)),
            (
                "another origin",
                Some(KEY_A_B64),
                Some("https://other.test"),
                Some(403),
            ),
            (
                "a listed origin",
                Some(KEY_A_B64),
                Some("https://listed.test"),
                None,
            ),
        ] {
            let got = rig.connect(WS_PATH, key_b64, origin).await;
            assert_eq!(got.err().map(|refused| refused.0), want, "{name}");
        }
        let mut plain = TcpStream::connect(rig.address).await.expect("connect");
        let request = format!(
            "GET {WS_PATH} HTTP/1.1\r\nHost: x\r\nX-API-Key: {}\r\nConnection: close\r\n\r\n",
            key(KEY_A_B64)
        );
        tokio::io::AsyncWriteExt::write_all(&mut plain, request.as_bytes())
            .await
            .expect("write");
        let mut answer = String::new();
        tokio::io::AsyncReadExt::read_to_string(&mut plain, &mut answer)
            .await
            .expect("read");
        assert!(answer.starts_with("HTTP/1.1 400 "), "{answer}");
        assert!(answer.ends_with("\r\n\r\nBad Request\n"), "{answer}");
    }

    /// The Go relay still serves a deprecated path; this relay never did, so it is a path like any unknown one.
    #[tokio::test]
    async fn the_deprecated_path_of_the_go_relay_is_an_unknown_path() {
        let rig = Rig::new();
        for (name, header) in [
            ("no key", String::new()),
            ("a key", format!("X-API-Key: {}\r\n", key(KEY_A_B64))),
        ] {
            let answer = async |path: &str| {
                let request = format!(
                    "GET {path} HTTP/1.1\r\nHost: x\r\n{header}Connection: Upgrade, close\r\n\
                     Upgrade: websocket\r\nSec-WebSocket-Version: 13\r\n\
                     Sec-WebSocket-Key: {}\r\n\r\n",
                    STANDARD.encode([7_u8; 16])
                );
                let mut plain = TcpStream::connect(rig.address).await.expect("connect");
                tokio::io::AsyncWriteExt::write_all(&mut plain, request.as_bytes())
                    .await
                    .expect("write");
                let mut answer = String::new();
                let read = tokio::io::AsyncReadExt::read_to_string(&mut plain, &mut answer);
                let read = tokio::time::timeout(Duration::from_secs(60), read).await;
                read.expect("an answer that ends").expect("read");
                // the date is the only part that differs from one answer to the next
                let lines = answer.split("\r\n");
                let lines = lines.filter(|line| !line.starts_with("date: "));
                lines.map(str::to_owned).collect::<Vec<_>>()
            };
            let unknown = answer("/nope").await;
            assert_eq!(
                unknown.first().map(String::as_str),
                Some("HTTP/1.1 404 Not Found"),
                "{name}"
            );
            assert_eq!(answer("/ws/v1/flag/change").await, unknown, "{name}");
        }
    }

    /// What waits for a connection goes out ahead of what its client sent, so a client that never stops sending does
    /// not hold back a change. The first change stalls the write, so the frames of the client and the second change
    /// both wait when the write ends.
    #[tokio::test]
    async fn a_change_that_waits_is_sent_ahead_of_what_the_client_sent() {
        let rig = Rig::new();
        let mut client = rig.client(KEY_A_B64).await;
        let names = huge();
        rig.notice(None, &names.iter().map(String::as_str).collect::<Vec<_>>());
        let mut first = [0_u8; 1];
        let arrived = client.get_ref().peek(&mut first);
        let arrived = tokio::time::timeout(Duration::from_secs(60), arrived).await;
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

    #[tokio::test]
    async fn a_client_gets_no_change_older_than_the_state_it_joined_at() {
        let rig = Rig::new();
        rig.store(&["f", "before"], 1, 1);
        let mut client = rig.client(KEY_A_B64).await;
        rig.notice(Some(0), &["older"]);
        rig.notice(None, &["current"]);
        assert_eq!(next(&mut client).await, Ok(added("current")));
    }

    #[tokio::test]
    async fn a_client_is_closed_when_its_access_ends_or_the_relay_drains() {
        let rig = Rig::new();
        let mut client = rig.client(KEY_A_B64).await;
        let previous = rig.registry.load();
        let revoked = vec![set("b", Some(KEY_B_B64), &["f"], 1)];
        rig.registry.store(Snapshot::after(&previous, revoked));
        assert_eq!(
            next(&mut client).await,
            Err(Some(CloseCode::Away)),
            "revoked"
        );
        let mut client = rig.client(KEY_B_B64).await;
        rig.limiter.end_all();
        assert_eq!(next(&mut client).await, Err(Some(CloseCode::Away)), "drain");
    }

    /// The stop of the listener holds for an upgraded connection; `end_all`, as the signal task calls it, closes it.
    #[tokio::test]
    async fn the_stop_waits_for_the_connections_and_closes_them_with_1001() {
        let rig = Rig::new();
        let mut client = rig.client(KEY_A_B64).await;
        assert!(rig.stop.send(()).is_ok());
        let wait = async {
            while TcpStream::connect(rig.address).await.is_ok() {
                tokio::task::yield_now().await;
            }
        };
        let closed = tokio::time::timeout(Duration::from_secs(60), wait).await;
        assert!(closed.is_ok(), "the listener still accepts");
        // a round trip through the connection: the listener has had its turn to return
        client.send(Message::Ping("p".into())).await.expect("ping");
        let pong = async { while !matches!(client.next().await, Some(Ok(Message::Pong(_)))) {} };
        let pong = tokio::time::timeout(Duration::from_secs(60), pong).await;
        assert!(pong.is_ok(), "no pong");
        assert!(!rig.served.is_finished(), "a connection is open");
        rig.limiter.end_all();
        assert_eq!(next(&mut client).await, Err(Some(CloseCode::Away)));
        drop(client);
        let served = tokio::time::timeout(Duration::from_secs(60), rig.served).await;
        assert!(matches!(served, Ok(Ok(Ok(())))), "{served:?}");
        until("released", || rig.limiter.open() == 0).await;
    }

    /// gorilla's close handler sends the close back; without it the client sees 1006.
    #[tokio::test]
    async fn a_close_of_the_client_is_answered() {
        let rig = Rig::new();
        let mut client = rig.client(KEY_A_B64).await;
        client.close(None).await.expect("close");
        assert!(
            matches!(
                tokio::time::timeout(Duration::from_secs(60), client.next()).await,
                Ok(Some(Ok(Message::Close(_))))
            ),
            "no close came back"
        );
        rig.gone(0).await;
    }

    #[tokio::test]
    async fn a_message_above_the_limit_closes_with_1009() {
        let rig = Rig::new();
        let mut client = rig.client(KEY_A_B64).await;
        client
            .send(Message::text("x".repeat(513)))
            .await
            .expect("send");
        assert_eq!(next(&mut client).await, Err(Some(CloseCode::Size)));
    }

    /// The publications run ahead of the task of the connection: nothing here yields between them.
    #[tokio::test]
    async fn a_client_with_a_full_queue_is_closed_and_counted() {
        let rig = Rig::new();
        let mut client = rig.client(KEY_A_B64).await;
        for _ in 0..=WS_QUEUE {
            rig.notice(None, &["g"]);
        }
        assert_eq!(next(&mut client).await, Err(None));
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

    /// Publish the change that adds `huge()`, and read it on each of `clients`.
    async fn flood(rig: &Rig, clients: &mut [Client]) {
        let names = huge();
        rig.notice(None, &names.iter().map(String::as_str).collect::<Vec<_>>());
        for client in clients {
            let text = next(client).await.expect("the change");
            assert!(text.len() > 8_000_000, "{}", text.len());
        }
    }

    #[tokio::test]
    async fn one_stalled_client_is_closed_and_the_others_get_every_change() {
        let rig = Rig::new();
        let stalled = rig.client(KEY_A_B64).await;
        let mut others = [rig.client(KEY_A_B64).await, rig.client(KEY_A_B64).await];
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
        let client = rig.client(KEY_A_B64).await;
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
        let writing = tokio::time::timeout(Duration::from_secs(60), writing).await;
        assert!(writing.is_ok(), "no write");
        for name in names {
            rig.notice(None, &[name]);
        }
        client
    }

    /// As with the ping task of semaphore, which shares the write turn with the writers: changes that wait hold back
    /// no ping, so that a client that answers is not taken for a silent one.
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
    #[tokio::test]
    async fn a_close_of_the_client_is_read_ahead_of_the_changes_that_wait() {
        let rig = Rig::new();
        let mut client = behind(&rig, &["one", "two", "three"]).await;
        client.close(None).await.expect("close");
        let first = next(&mut client).await.map(|text| text.len() > 1000);
        assert_eq!(first, Ok(true));
        assert_eq!(next(&mut client).await, Err(None));
        rig.gone(0).await;
        assert_eq!(rig.broadcaster.closed(), Closed::default());
    }

    #[tokio::test]
    async fn a_write_that_waits_is_cut_when_the_access_ends() {
        let rig = Rig::new();
        let stalled = rig.client(KEY_A_B64).await;
        let mut healthy = [rig.client(KEY_A_B64).await];
        flood(&rig, &mut healthy).await;
        let previous = rig.registry.load();
        let revoked = vec![set("b", Some(KEY_B_B64), &["f"], 1)];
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
    #[tokio::test]
    async fn a_client_that_answers_no_ping_is_closed() {
        let rig = Rig::new();
        let silent = rig.client(KEY_A_B64).await;
        tokio::time::pause();
        tokio::time::advance(Duration::from_secs(61)).await;
        tokio::time::resume();
        rig.gone(0).await;
        drop(silent);
    }

    /// The rows of semaphore `ws_guard_test.go` `TestWSFlagChange_Handler_origin`; the entries are as the configuration
    /// reads them, without the default port and in lower case.
    #[test]
    fn the_origin_rows_of_semaphore() {
        let app: &[String] = &["https://app.example".to_owned()];
        let port: &[String] = &["https://app.example:8443".to_owned()];
        let plain: &[String] = &["http://app.example".to_owned()];
        let star: &[String] = &["*".to_owned()];
        let loopback: &[String] = &["http://127.0.0.1".to_owned()];
        let user = format!("https://user{}app.example", '@');
        for (origin, allowed, want) in [
            ("", &[][..], true),
            ("http://relay.test:1031", &[], true),
            ("https://evil.example", &[], false),
            ("https://app.example", app, true),
            ("https://APP.example", app, true),
            ("https://evil.example", app, false),
            ("http://app.example", plain, true),
            ("https://app.example:8443", port, true),
            ("https://app.example", port, false),
            ("https://app.example:8443", app, false),
            ("https://app.example:443", app, true),
            ("https://anything.example", star, true),
            ("://", &[], false),
            ("null", &[], false),
            ("ht\ttp://relay.test:1031", &[], false),
            ("http:\\\\relay.test:1031", &[], false),
            ("ws://app.example", &[], false),
            (user.as_str(), app, false),
            ("https://app.example/path", app, false),
            ("https://app.example?q=1", app, false),
            ("https://app.example#frag", app, false),
            ("https://app.example/", app, false),
            ("https://app.example/.", app, false),
            ("https://app.example/..", app, false),
            ("https://app.example/%2e", app, false),
            ("https:app.example", app, false),
            ("https:/app.example", app, false),
            ("https:///app.example", app, false),
            ("https://@app.example", app, false),
            ("https://app.example?", app, true),
            ("https://app.example#", app, true),
            ("https://app.example??", app, false),
            ("https://app.example##", app, false),
            ("https://app.example:", app, true),
            ("https://app.example:0443", app, false),
            ("HTTPS://APP.Example:443", app, true),
            ("http://RELAY.test:1031", &[], true),
            ("http://relay.test:1031/.", &[], false),
            ("http://relay.test:01031", &[], false),
            ("http://127.1", loopback, false),
        ] {
            let got = origin_allowed(Some(origin), Some("relay.test:1031"), false, allowed);
            assert_eq!(got, want, "{origin:?} {allowed:?}");
        }
    }

    /// With the stream off the paths are not there, whatever the request carries.
    #[tokio::test]
    async fn with_the_stream_off_its_path_is_not_found() {
        let state = AppState {
            registry: Arc::new(Registry::new()),
            status: Arc::new(Status::new()),
            clock: Arc::new(FixedClock::epoch()),
            settings: Arc::new(Settings::default()),
        };
        let request = axum::extract::Request::get(WS_PATH)
            .body(axum::body::Body::empty())
            .expect("request");
        let answer = tower::ServiceExt::oneshot(router(state), request).await;
        assert_eq!(answer.expect("infallible").status(), 404);
    }

    /// The rows of gorilla `Upgrade`, which semaphore answers a handshake with.
    #[tokio::test]
    async fn a_handshake_is_read_as_by_the_upgrader_of_semaphore() {
        let rig = Rig::new();
        let good = STANDARD.encode([7_u8; 16]);
        let short = STANDARD.encode([7_u8; 15]);
        let switched = "HTTP/1.1 101 ";
        let bad = "HTTP/1.1 400 ";
        let two = "keep-alive\r\nConnection: Upgrade";
        for (name, connection, upgrade, version, nonce, want) in [
            (
                "a plain one",
                "Upgrade",
                "websocket",
                "13",
                good.as_str(),
                switched,
            ),
            (
                "a list of versions",
                "Upgrade",
                "websocket",
                "12, 13",
                good.as_str(),
                switched,
            ),
            (
                "a list of protocols",
                "Upgrade",
                "h2c, WebSocket",
                "13",
                good.as_str(),
                switched,
            ),
            ("no base64", "Upgrade", "websocket", "13", "x", bad),
            (
                "an origin that is no ASCII",
                "Upgrade",
                "websocket\r\nOrigin: http://\u{e9}vil.test",
                "13",
                good.as_str(),
                "HTTP/1.1 403 ",
            ),
            (
                "15 bytes",
                "Upgrade",
                "websocket",
                "13",
                short.as_str(),
                bad,
            ),
            (
                "another protocol",
                "Upgrade",
                "h2c",
                "13",
                good.as_str(),
                "HTTP/1.1 426 ",
            ),
            (
                "two lines of Connection",
                two,
                "websocket",
                "13",
                good.as_str(),
                switched,
            ),
            (
                "upgrade behind what is no token list",
                "keep alive, Upgrade",
                "websocket",
                "13",
                good.as_str(),
                bad,
            ),
        ] {
            let request = format!(
                "GET {WS_PATH} HTTP/1.1\r\nHost: x\r\nX-API-Key: {}\r\nConnection: {connection}\r\n\
                 Upgrade: {upgrade}\r\nSec-WebSocket-Version: {version}\r\n\
                 Sec-WebSocket-Key: {nonce}\r\n\r\n",
                key(KEY_A_B64)
            );
            let mut plain = TcpStream::connect(rig.address).await.expect("connect");
            tokio::io::AsyncWriteExt::write_all(&mut plain, request.as_bytes())
                .await
                .expect("write");
            let mut answer = Vec::new();
            while !answer.windows(4).any(|end| end == b"\r\n\r\n") {
                let read = tokio::io::AsyncReadExt::read_buf(&mut plain, &mut answer);
                assert_ne!(read.await.expect("read"), 0, "{name}");
            }
            let answer = String::from_utf8_lossy(&answer).to_lowercase();
            assert!(answer.starts_with(&want.to_lowercase()), "{name}: {answer}");
            if want.ends_with("426 ") {
                assert!(
                    answer.contains("\r\nupgrade: websocket\r\n"),
                    "{name}: {answer}"
                );
            }
        }
    }

    #[tokio::test]
    async fn a_caller_without_a_key_is_sent_the_public_changes_alone() {
        let rig = Rig::new();
        let sets = |keyed: u8, open: u8| {
            vec![
                set("a", Some(KEY_A_B64), &["f"], keyed),
                set("open", None, &["p"], open),
            ]
        };
        rig.registry.store(Snapshot::new(sets(1, 1)));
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
}
