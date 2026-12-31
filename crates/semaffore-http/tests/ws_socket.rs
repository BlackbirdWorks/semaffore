//! The task of one WebSocket connection over a socket that fails, panics, stalls or serves: the rows of semaphore
//! `websocket_write_error_test.go`, `websocket_panic_test.go`, `websocket_release_test.go` and the WebSocket rows of
//! `close_bounded_test.go`.

pub mod common;

#[cfg(test)]
mod rows {
    use crate::common::app_state;
    use semaffore_testhelpers::snapshot_of;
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
    use rstest::rstest;
    use semaffore_config::ApiKey;
    use semaffore_core::Monotonic;
    use semaffore_core::{Change, ConfigIdentity, Difference};
    use semaffore_core::{FlagSetState, Registry};
    use semaffore_http::{Broadcaster, Closed, WS_PATH, serve_socket};
    use semaffore_http::{MainService, Settings};
    use semaffore_http::{OpenStream, StreamGate};
    use semaffore_stream::limiter::{Caps, Limiter, Transport};
    use semaffore_testhelpers::within_test_timeout;
    use tokio::sync::mpsc;
    use tokio::task::JoinHandle;
    use tokio_tungstenite::tungstenite;
    use tokio_tungstenite::tungstenite::error::CapacityError;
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

    /// A socket of a client that sends only what a row hands it.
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
        heard: mpsc::UnboundedReceiver<Result<Message, axum::Error>>,
    }

    impl Drop for Socket {
        fn drop(&mut self) {
            self.dropped.store(true, Ordering::Release);
        }
    }

    impl Stream for Socket {
        type Item = Result<Message, axum::Error>;

        fn poll_next(
            mut self: Pin<&mut Self>,
            context: &mut Context<'_>,
        ) -> Poll<Option<Self::Item>> {
            match self.heard.poll_recv(context) {
                Poll::Ready(Some(heard)) => Poll::Ready(Some(heard)),
                // a client that says nothing, not one that left
                Poll::Ready(None) | Poll::Pending => Poll::Pending,
            }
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
                    registry.store(snapshot_of(vec![set(Vec::new())]));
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
        says: mpsc::UnboundedSender<Result<Message, axum::Error>>,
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
            Self::with_places(8)
        }

        fn with_places(places: u64) -> Self {
            let registry = Arc::new(Registry::new());
            registry.store(snapshot_of(vec![set(vec![ApiKey::from(key())])]));
            // one place: a second stream is admitted only once the first gave it up
            let caps = Caps {
                max: Some(places),
                ..Caps::default()
            };
            let limiter = Arc::new(Limiter::new(
                caps,
                Arc::new(Monotonic::start()),
                Box::new(|| 0.0),
            ));
            Self {
                registry,
                broadcaster: Arc::default(),
                limiter,
            }
        }

        /// Pass the gate of the stream: the request is admitted and holds its place.
        async fn admitted(&self) -> OpenStream {
            let state = app_state(Arc::clone(&self.registry), Settings::default());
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
            streams.recv().await.expect("a stream")
        }

        /// Run the task of the connection of `stream` over a socket of `mode`.
        fn run(&self, mode: Mode, stream: OpenStream) -> Client {
            let (sender, texts) = mpsc::unbounded_channel();
            let dropped = Arc::new(AtomicBool::new(false));
            let closed_with = Arc::new(OnceLock::new());
            let (says, heard) = mpsc::unbounded_channel();
            let socket = Socket {
                heard,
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
            let task = tokio::spawn(serve_socket(
                socket,
                Arc::clone(&self.broadcaster),
                Arc::clone(&self.registry),
                stream,
            ));
            Client {
                task,
                texts,
                dropped,
                closed_with,
                says,
            }
        }

        /// Pass the gate of the stream and run the task of a connection over a socket of `mode`, until it subscribed.
        async fn client(&self, mode: Mode) -> Client {
            let stream = self.admitted().await;
            let before = self.broadcaster.clients();
            let client = self.run(mode, stream);
            let subscribed = async {
                while self.broadcaster.clients() == before {
                    tokio::task::yield_now().await;
                }
            };
            within_test_timeout("the connection subscribed", subscribed)
                .await
                .unwrap();
            client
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

    #[rstest]
    #[case::fails(Mode::Fails, 1, 0)]
    #[case::panics(Mode::Panics, 1, 0)]
    #[case::stalls(Mode::Stalls, 0, 1)]
    #[tokio::test(start_paused = true)]
    async fn a_write_that_goes_wrong_ends_its_client_alone(
        #[case] mode: Mode,
        #[case] write_errors: u64,
        #[case] write_timeouts: u64,
    ) {
        let want = Closed {
            write_errors,
            write_timeouts,
            ..Closed::default()
        };
        let rig = Rig::new();
        let mut healthy = rig.client(Mode::Healthy).await;
        let broken = rig.client(mode).await;
        // the second waits behind the first
        rig.change();
        rig.change();
        ends(broken, "broken").await;
        for _ in 0..2 {
            assert!(healthy.texts.recv().await.is_some(), "served");
        }
        assert_eq!(rig.broadcaster.closed(), want);
        assert_eq!(rig.broadcaster.clients(), 1);
        assert_eq!(rig.broadcaster.writes(), 2);
        assert_eq!(rig.limiter.open(), 1, "the place is free");
    }

    #[rstest]
    #[case::takes_it(Mode::Healthy)]
    #[case::takes_none(Mode::StallsClose)]
    #[tokio::test(start_paused = true)]
    async fn a_revoked_client_is_let_go_even_when_it_takes_no_close(#[case] mode: Mode) {
        let rig = Rig::new();
        let client = rig.client(mode).await;
        rig.registry.store(snapshot_of(vec![set(Vec::new())]));
        ends(client, "revoked").await;
        assert_eq!(rig.broadcaster.flag_sets(), 0);
        assert_eq!(rig.broadcaster.closed(), Closed::default());
    }

    /// semaphore `TestSSEServiceCloseDuringAHeldWriteDoesNotWait`, on the WebSocket: a stop of the relay while a write
    /// is stalled ends the held connection with the idle one, without the limit of the write.
    #[rstest]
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
    #[rstest]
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
    #[rstest]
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

    /// What ends a connection with a close frame of the relay.
    #[derive(Debug, Clone, Copy, PartialEq, Eq)]
    enum Ending {
        Stop,
        Revocation,
        /// The key is taken away between the gate and the task of the connection.
        RevokedBeforeTheTask,
        MessageTooLong,
    }

    impl Rig {
        fn revoke(&self) {
            self.registry.store(snapshot_of(vec![set(Vec::new())]));
        }

        /// A connection that `ending` ends.
        async fn ended_by(&self, ending: Ending) -> Client {
            if ending == Ending::RevokedBeforeTheTask {
                let stream = self.admitted().await;
                self.revoke();
                return self.run(Mode::Healthy, stream);
            }
            let client = self.client(Mode::Healthy).await;
            match ending {
                Ending::Stop => self.limiter.end_all(),
                Ending::Revocation => self.revoke(),
                Ending::MessageTooLong => {
                    let too_long = tungstenite::Error::Capacity(CapacityError::MessageTooLong {
                        size: 513,
                        max_size: 512,
                    });
                    let failed = Err(axum::Error::new(too_long));
                    client.says.send(failed).expect("open");
                }
                Ending::RevokedBeforeTheTask => {}
            }
            client
        }
    }

    async fn told(client: &Client) {
        let told = async {
            // a task that ended without one ends the wait too: the clock is paused, so no bound passes while this spins
            while client.closed_with.get().is_none() && !client.task.is_finished() {
                tokio::task::yield_now().await;
            }
        };
        within_test_timeout("the close frame", told).await.unwrap();
    }

    /// The close frame, then the hold: the place and the registration are given up ahead of it, as semaphore does
    /// (`WithCloseBounds` and `newConn`). A socket that is dropped with the client's pong or close still to come is
    /// reset, and the client's write then fails ahead of its read of the close frame.
    #[rstest]
    #[case::a_stop(Ending::Stop, 1001)]
    #[case::a_revocation(Ending::Revocation, 1001)]
    #[case::revoked_before_the_task(Ending::RevokedBeforeTheTask, 1001)]
    #[case::a_message_too_long(Ending::MessageTooLong, 1009)]
    #[tokio::test(start_paused = true)]
    async fn an_ended_client_is_held_with_nothing_registered(
        #[case] ending: Ending,
        #[case] code: u16,
    ) {
        let rig = Rig::with_places(1);
        let client = rig.ended_by(ending).await;
        told(&client).await;
        assert_eq!(client.closed_with.get(), Some(&code));
        assert!(!client.dropped.load(Ordering::Acquire), "told, and held");
        assert_eq!((rig.broadcaster.clients(), rig.limiter.open()), (0, 0));
        ends(client, "held").await;
    }

    /// The hold ends with the close of the client, or with its bound; after an over-long message nothing more is read,
    /// so it lasts its bound.
    #[rstest]
    #[case::answers(Ending::Stop, true, Duration::ZERO)]
    #[case::says_nothing(Ending::Stop, false, Duration::from_millis(500))]
    #[case::too_long(Ending::MessageTooLong, true, Duration::from_millis(500))]
    #[tokio::test(start_paused = true)]
    async fn a_hold_lasts_until_the_client_answers_or_its_bound(
        #[case] ending: Ending,
        #[case] answers: bool,
        #[case] held: Duration,
    ) {
        let rig = Rig::new();
        let start = tokio::time::Instant::now();
        let client = rig.ended_by(ending).await;
        told(&client).await;
        if answers {
            let pong = Message::Pong(axum::body::Bytes::new());
            client.says.send(Ok(pong)).expect("held");
            tokio::task::yield_now().await;
            assert!(!client.dropped.load(Ordering::Acquire), "no answer yet");
            client.says.send(Ok(Message::Close(None))).expect("held");
        }
        ends(client, "stopped").await;
        assert_eq!(start.elapsed(), held);
    }
}
