//! The task of one WebSocket connection over a socket that fails, panics, stalls or serves: the rows of semaphore
//! `websocket_write_error_test.go`, `websocket_panic_test.go`, `websocket_release_test.go` and the WebSocket rows of
//! `close_bounded_test.go`.

#[cfg(test)]
mod rows {
    use std::pin::Pin;
    use std::sync::atomic::{AtomicBool, Ordering};
    use std::sync::{Arc, OnceLock};
    use std::task::{Context, Poll};
    use std::time::Duration;

    use axum::Router;
    use axum::body::Body;
    use axum::extract::Request;
    use axum::extract::ws::Message;
    use axum::routing::get;
    use base64::Engine as _;
    use base64::engine::general_purpose::STANDARD;
    use futures_util::{Sink, Stream};
    use semaffore_config::ApiKey;
    use semaffore_core::changes::{Change, ConfigIdentity, Difference};
    use semaffore_core::ratelimit::Monotonic;
    use semaffore_core::state::{FlagSetState, Registry, Snapshot, Status};
    use semaffore_http::{AppState, MainService, Settings};
    use semaffore_http::{Broadcaster, Closed, WS_PATH, serve_socket};
    use semaffore_http::{OpenStream, StreamGate};
    use semaffore_stream::limiter::{Caps, Limiter, Transport};
    use semaffore_testhelpers::FixedClock;
    use tokio::sync::mpsc;
    use tokio::task::JoinHandle;
    use tower::ServiceExt as _;

    const KEY_B64: &str = "a2V5LW9mLWE=";

    fn key() -> String {
        String::from_utf8(STANDARD.decode(KEY_B64).expect("base64")).expect("text")
    }

    /// What a socket does with a text message; pings and closes always go through unless it stalls.
    #[derive(Debug, Clone, Copy, PartialEq, Eq)]
    enum Mode {
        Healthy,
        Fails,
        Panics,
        /// Takes the message and never gets it out.
        Stalls,
        /// Never takes a close frame.
        StallsClose,
        /// Not ready for the first text at once, and the relay stops right then; ready at the next look.
        StopsMidWrite,
        /// As [`Mode::StopsMidWrite`], with the client's key taken away before the stop.
        RevokedAndStopsMidWrite,
    }

    /// A socket of a client that sends nothing.
    struct Socket {
        mode: Mode,
        stuck: bool,
        texts: mpsc::UnboundedSender<String>,
        dropped: Arc<AtomicBool>,
        /// Told to end every stream by [`Mode::StopsMidWrite`], once.
        stops: Option<Arc<Limiter>>,
        /// Where [`Mode::RevokedAndStopsMidWrite`] publishes a set without the key, ahead of the stop.
        revokes: Option<Arc<Registry>>,
        /// The code of the close frame the socket took.
        closed_with: Arc<OnceLock<u16>>,
    }

    impl Drop for Socket {
        fn drop(&mut self) {
            self.dropped.store(true, Ordering::Release);
        }
    }

    impl Stream for Socket {
        type Item = Result<Message, axum::Error>;

        fn poll_next(self: Pin<&mut Self>, _: &mut Context<'_>) -> Poll<Option<Self::Item>> {
            Poll::Pending
        }
    }

    impl Sink<Message> for Socket {
        type Error = axum::Error;

        fn poll_ready(
            mut self: Pin<&mut Self>,
            context: &mut Context<'_>,
        ) -> Poll<Result<(), Self::Error>> {
            if let Some(limiter) = self.stops.take() {
                if let Some(registry) = self.revokes.take() {
                    registry.store(Snapshot::new(vec![set(Vec::new())]));
                }
                limiter.end_all();
                context.waker().wake_by_ref();
                return Poll::Pending;
            }
            Poll::Ready(Ok(()))
        }

        fn start_send(mut self: Pin<&mut Self>, message: Message) -> Result<(), Self::Error> {
            if let Message::Close(Some(frame)) = &message {
                let _ = self.closed_with.set(frame.code);
            }
            match (message, self.mode) {
                (Message::Text(_), Mode::Fails) => {
                    return Err(axum::Error::new(std::io::Error::other("write failed")));
                }
                (Message::Text(_), Mode::Panics) => panic!("write failed"),
                (Message::Text(text), Mode::Stalls) => {
                    self.stuck = true;
                    // the write that is now held
                    let _ = self.texts.send(text.as_str().to_owned());
                }
                (Message::Close(_), Mode::StallsClose) => self.stuck = true,
                (Message::Text(text), _) => {
                    let _ = self.texts.send(text.as_str().to_owned());
                }
                _ => {}
            }
            Ok(())
        }

        fn poll_flush(self: Pin<&mut Self>, _: &mut Context<'_>) -> Poll<Result<(), Self::Error>> {
            if self.stuck {
                Poll::Pending
            } else {
                Poll::Ready(Ok(()))
            }
        }

        fn poll_close(
            self: Pin<&mut Self>,
            context: &mut Context<'_>,
        ) -> Poll<Result<(), Self::Error>> {
            self.poll_flush(context)
        }
    }

    struct Rig {
        registry: Arc<Registry>,
        broadcaster: Arc<Broadcaster>,
        limiter: Arc<Limiter>,
    }

    /// One connection task.
    struct Client {
        task: JoinHandle<()>,
        texts: mpsc::UnboundedReceiver<String>,
        dropped: Arc<AtomicBool>,
        closed_with: Arc<OnceLock<u16>>,
    }

    fn set(keys: Vec<ApiKey>) -> FlagSetState {
        FlagSetState::shared(
            "a".to_owned(),
            keys,
            Default::default(),
            "1".to_owned(),
            Arc::default(),
        )
    }

    impl Rig {
        fn new() -> Self {
            let registry = Arc::new(Registry::new());
            registry.store(Snapshot::new(vec![set(vec![ApiKey::from(key())])]));
            let limiter = Arc::new(Limiter::new(
                Caps::default(),
                Arc::new(Monotonic::start()),
                Box::new(|| 0.0),
            ));
            Self {
                registry,
                broadcaster: Arc::default(),
                limiter,
            }
        }

        /// Pass the gate of the stream and run the task of a connection over a socket of `mode`.
        async fn client(&self, mode: Mode) -> Client {
            let state = AppState {
                registry: Arc::clone(&self.registry),
                status: Arc::new(Status::new()),
                clock: Arc::new(FixedClock::epoch()),
                settings: Arc::new(Settings::default()),
            };
            let (admitted, mut streams) = mpsc::unbounded_channel();
            let routes = Router::new().route(
                WS_PATH,
                get(move |request: Request| async move {
                    let stream = request.extensions().get::<OpenStream>().cloned();
                    let _ = admitted.send(stream.expect("admitted"));
                }),
            );
            let gate = StreamGate::new(
                vec![(WS_PATH, Transport::WebSocket)],
                Arc::clone(&self.limiter),
            );
            let service = MainService::keyed(routes, &state).with_streams(&state, gate);
            let request = Request::get(WS_PATH)
                .header("x-api-key", key())
                .body(Body::empty())
                .expect("request");
            let _ = service.oneshot(request).await.expect("answered");
            let stream = streams.recv().await.expect("a stream");

            let (sender, texts) = mpsc::unbounded_channel();
            let dropped = Arc::new(AtomicBool::new(false));
            let closed_with = Arc::new(OnceLock::new());
            let socket = Socket {
                stops: matches!(mode, Mode::StopsMidWrite | Mode::RevokedAndStopsMidWrite)
                    .then(|| Arc::clone(&self.limiter)),
                revokes: (mode == Mode::RevokedAndStopsMidWrite)
                    .then(|| Arc::clone(&self.registry)),
                closed_with: Arc::clone(&closed_with),
                mode,
                stuck: false,
                texts: sender,
                dropped: Arc::clone(&dropped),
            };
            let before = self.broadcaster.clients();
            let task = tokio::spawn(serve_socket(
                socket,
                Arc::clone(&self.broadcaster),
                Arc::clone(&self.registry),
                stream,
            ));
            let subscribed = async {
                while self.broadcaster.clients() == before {
                    tokio::task::yield_now().await;
                }
            };
            let bound = Duration::from_secs(60);
            let subscribed = tokio::time::timeout(bound, subscribed).await;
            assert!(subscribed.is_ok(), "the connection subscribed");
            Client {
                task,
                texts,
                dropped,
                closed_with,
            }
        }

        fn change(&self) {
            self.broadcaster.publish(&Change {
                flag_set: "a".to_owned(),
                difference: Difference::default(),
                identity: ConfigIdentity {
                    number: self.registry.load().number(),
                    ..ConfigIdentity::default()
                },
                served: None,
                removed: false,
            });
        }
    }

    /// The task ends, on the paused clock, and its socket is let go.
    async fn ends(client: Client, name: &str) {
        let ended = tokio::time::timeout(Duration::from_secs(3600), client.task).await;
        ended.expect(name).expect("no panic leaves the task");
        assert!(client.dropped.load(Ordering::Acquire), "{name}: released");
    }

    #[tokio::test(start_paused = true)]
    async fn a_write_that_goes_wrong_ends_its_client_alone() {
        for (name, mode, closed) in [
            (
                "fails",
                Mode::Fails,
                Closed {
                    write_errors: 1,
                    ..Closed::default()
                },
            ),
            (
                "panics",
                Mode::Panics,
                Closed {
                    write_errors: 1,
                    ..Closed::default()
                },
            ),
            (
                "stalls",
                Mode::Stalls,
                Closed {
                    write_timeouts: 1,
                    ..Closed::default()
                },
            ),
        ] {
            let rig = Rig::new();
            let mut healthy = rig.client(Mode::Healthy).await;
            let broken = rig.client(mode).await;
            // the second waits behind the first
            rig.change();
            rig.change();
            ends(broken, name).await;
            for _ in 0..2 {
                assert!(healthy.texts.recv().await.is_some(), "{name}: served");
            }
            assert_eq!(rig.broadcaster.closed(), closed, "{name}");
            assert_eq!(rig.broadcaster.clients(), 1, "{name}");
            assert_eq!(rig.broadcaster.writes(), 2, "{name}");
            assert_eq!(rig.limiter.open(), 1, "{name}: the place is free");
        }
    }

    #[tokio::test(start_paused = true)]
    async fn a_revoked_client_is_let_go_even_when_it_takes_no_close() {
        for (name, mode) in [
            ("takes it", Mode::Healthy),
            ("takes none", Mode::StallsClose),
        ] {
            let rig = Rig::new();
            let client = rig.client(mode).await;
            rig.registry.store(Snapshot::new(vec![set(Vec::new())]));
            ends(client, name).await;
            assert_eq!(rig.broadcaster.flag_sets(), 0, "{name}");
            assert_eq!(rig.broadcaster.closed(), Closed::default(), "{name}");
        }
    }

    /// semaphore `TestSSEServiceCloseDuringAHeldWriteDoesNotWait`, on the WebSocket: a stop of the relay while a write
    /// is stalled ends the held connection with the idle one, without the limit of the write.
    #[tokio::test(start_paused = true)]
    async fn a_stop_during_a_stalled_write_does_not_wait_for_it() {
        let rig = Rig::new();
        let mut healthy = rig.client(Mode::Healthy).await;
        let mut held = rig.client(Mode::Stalls).await;
        rig.change();
        assert!(healthy.texts.recv().await.is_some(), "served");
        assert!(held.texts.recv().await.is_some(), "the write is held");
        rig.limiter.end_all();
        ends(held, "held").await;
        ends(healthy, "idle").await;
        // a write that had run into its limit would be counted
        assert_eq!(rig.broadcaster.closed(), Closed::default());
        assert_eq!((rig.broadcaster.clients(), rig.limiter.open()), (0, 0));
    }

    /// A stop that comes while a write is under way, one the socket can finish: the client gets the message and then
    /// the close frame, not a socket that is dropped under it.
    #[tokio::test(start_paused = true)]
    async fn a_stop_while_a_write_is_under_way_still_tells_the_client() {
        let rig = Rig::new();
        let mut client = rig.client(Mode::StopsMidWrite).await;
        let closed_with = Arc::clone(&client.closed_with);
        rig.change();
        assert!(client.texts.recv().await.is_some(), "the message");
        ends(client, "stopped").await;
        assert_eq!(closed_with.get(), Some(&1001));
        assert_eq!(rig.broadcaster.closed(), Closed::default());
    }

    /// The same write, with a publication that takes the client's key just ahead of the stop: the socket could take
    /// the message now, and the client gets nothing of it.
    #[tokio::test(start_paused = true)]
    async fn a_stop_after_a_revocation_writes_nothing_more() {
        let rig = Rig::new();
        let Client {
            task,
            mut texts,
            closed_with,
            ..
        } = rig.client(Mode::RevokedAndStopsMidWrite).await;
        rig.change();
        let ended = tokio::time::timeout(Duration::from_secs(3600), task).await;
        ended.expect("ended").expect("no panic leaves the task");
        // the socket, and with it the sender, is gone: this is all the client was ever given
        assert_eq!(texts.recv().await, None);
        assert_eq!(closed_with.get(), None);
        assert_eq!(rig.broadcaster.closed(), Closed::default());
        assert_eq!(rig.broadcaster.writes(), 0);
    }
}
