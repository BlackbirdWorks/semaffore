//! `maxConnections` of a listener: at the limit a new connection waits in the kernel queue until another closes. The
//! open count is the one `/info` reads. The runtime has one thread, so what a connection waits for has had its turn once
//! a later request on another connection is answered.

#[cfg(test)]
mod rows {
    use std::net::SocketAddr;
    use std::num::NonZeroUsize;
    use std::sync::Arc;
    use std::sync::atomic::{AtomicUsize, Ordering};
    use std::time::Duration;

    use axum::Router;
    use axum::routing::get;
    use rstest::rstest;
    use semaffore_http::{Connections, Counted, DEFAULT_DRAIN, ListenLimits, serve_any};
    use semaffore_testhelpers::{Bomb, wait_until};
    use tokio::io::{AsyncReadExt, AsyncWriteExt};
    use tokio::net::{TcpListener, TcpStream};
    use tokio::sync::{Notify, oneshot};

    struct Running {
        address: SocketAddr,
        connections: Arc<Connections>,
        /// Requests to `/late`.
        late: Arc<AtomicUsize>,
        /// Lets the handler of `/bomb` throw.
        throw: Arc<Notify>,
        stop: oneshot::Sender<()>,
        task: tokio::task::JoinHandle<std::io::Result<()>>,
    }

    impl Running {
        async fn start(max: usize) -> Self {
            let listener = TcpListener::bind("127.0.0.1:0").await.expect("bind");
            let address = listener.local_addr().expect("address");
            let connections = Arc::new(Connections::new(NonZeroUsize::new(max)));
            let late = Arc::new(AtomicUsize::new(0));
            let counter = Arc::clone(&late);
            let throw = Arc::new(Notify::new());
            let thrown = Arc::clone(&throw);
            // no panic catch of its own: the panic ends the connection task
            let router = Router::new()
                .route("/ok", get(|| async { "ok" }))
                .route(
                    "/late",
                    get(move || {
                        counter.fetch_add(1, Ordering::SeqCst);
                        async { "ok" }
                    }),
                )
                .route(
                    "/bomb",
                    get(move || async move {
                        thrown.notified().await;
                        throws()
                    }),
                );
            let (stop, stopped) = oneshot::channel::<()>();
            let task = tokio::spawn(serve_any(
                Counted::new(listener, Arc::clone(&connections)),
                router,
                None,
                ListenLimits::api(false, DEFAULT_DRAIN),
                async {
                    let _ = stopped.await;
                },
            ));
            Self {
                address,
                connections,
                late,
                throw,
                stop,
                task,
            }
        }

        async fn connect(&self) -> TcpStream {
            TcpStream::connect(self.address).await.expect("connect")
        }

        async fn becomes_open(&self, want: usize) -> bool {
            wait_until(Duration::from_millis(1), async || {
                self.connections.open() == want
            })
            .await
        }

        async fn end(self) {
            drop(self.stop);
            self.task.await.expect("joined").expect("served");
            assert_eq!(self.connections.open(), 0, "after the stop");
        }
    }

    fn throws() -> &'static str {
        std::panic::resume_unwind(Box::new(Bomb))
    }

    async fn ask(stream: &mut TcpStream, path: &str) {
        let request = format!("GET {path} HTTP/1.1\r\nHost: x\r\n\r\n");
        stream.write_all(request.as_bytes()).await.expect("write");
    }

    async fn answered(stream: &mut TcpStream) {
        let mut seen = Vec::new();
        while !seen.ends_with(b"\r\n\r\nok") {
            let read = stream.read_buf(&mut seen).await.expect("read");
            assert!(read > 0, "closed after {}", String::from_utf8_lossy(&seen));
        }
        assert!(seen.starts_with(b"HTTP/1.1 200 OK\r\n"));
    }

    /// `want_open`: the open connections while three clients are connected; `want_served`: whether the third is served
    /// while the other two are open.
    #[rstest]
    #[case::a_limit_of_two(2, 2, 0)]
    #[case::a_limit_that_is_not_reached(3, 3, 1)]
    #[case::no_limit(0, 3, 1)]
    #[tokio::test]
    async fn a_connection_over_the_limit_is_served_once_another_closes(
        #[case] max: usize,
        #[case] want_open: usize,
        #[case] want_served: usize,
    ) {
        let server = Running::start(max).await;
        let (mut first, mut second) = (server.connect().await, server.connect().await);
        for stream in [&mut first, &mut second] {
            ask(stream, "/ok").await;
            answered(stream).await;
        }
        assert_eq!(server.connections.open(), 2);
        let mut third = server.connect().await;
        ask(&mut third, "/late").await;
        for _ in 0..50 {
            ask(&mut second, "/ok").await;
            answered(&mut second).await;
        }
        assert_eq!(server.connections.open(), want_open);
        let answers = server.late.load(Ordering::SeqCst);
        assert_eq!(answers, want_served);
        drop(first);
        answered(&mut third).await;
        assert!(server.becomes_open(2).await, "the first is gone");
        drop((second, third));
        assert!(server.becomes_open(0).await, "all are gone");
        server.end().await;
    }

    /// A server with `max` as its limit and `clients` connections, each of which has been served once unless the limit
    /// keeps it waiting.
    async fn with_clients(max: usize, clients: usize) -> (Running, Vec<TcpStream>) {
        let server = Running::start(max).await;
        let mut streams = Vec::new();
        for n in 0..clients {
            let mut stream = server.connect().await;
            ask(&mut stream, "/ok").await;
            if max == 0 || n < max {
                answered(&mut stream).await;
            }
            streams.push(stream);
        }
        (server, streams)
    }

    #[rstest]
    #[case::one_client(0, 1, 1)]
    #[case::three_clients(0, 3, 3)]
    #[case::three_clients_under_a_limit_of_two(2, 3, 2)]
    #[tokio::test]
    async fn open(#[case] max: usize, #[case] clients: usize, #[case] want: usize) {
        let (server, streams) = with_clients(max, clients).await;
        assert_eq!(server.connections.open(), want);
        drop(streams);
        assert!(server.becomes_open(0).await, "all are gone");
        server.end().await;
    }

    #[rstest]
    #[case::a_limit_of_two(2, NonZeroUsize::new(2))]
    #[case::a_limit_of_seven(7, NonZeroUsize::new(7))]
    #[case::no_limit(0, None)]
    #[tokio::test]
    async fn max(#[case] limit: usize, #[case] want: Option<NonZeroUsize>) {
        let (server, streams) = with_clients(limit, 1).await;
        assert_eq!(server.connections.max(), want);
        drop(streams);
        server.end().await;
    }

    /// Every accepted connection counts, and keeps counting once it is closed.
    #[rstest]
    #[case::one_client(1)]
    #[case::three_clients(3)]
    #[tokio::test]
    async fn accepted_without_delay(#[case] clients: usize) {
        let (server, streams) = with_clients(0, clients).await;
        assert_eq!(server.connections.accepted_without_delay(), clients);
        drop(streams);
        assert!(server.becomes_open(0).await, "all are gone");
        assert_eq!(server.connections.accepted_without_delay(), clients);
        server.end().await;
    }

    /// Every accepted connection counts, and keeps counting once it is closed.
    #[rstest]
    #[case::one_client(1)]
    #[case::three_clients(3)]
    #[tokio::test]
    async fn accepted_with_keep_alive(#[case] clients: usize) {
        let (server, streams) = with_clients(0, clients).await;
        assert_eq!(server.connections.accepted_with_keep_alive(), clients);
        drop(streams);
        assert!(server.becomes_open(0).await, "all are gone");
        assert_eq!(server.connections.accepted_with_keep_alive(), clients);
        server.end().await;
    }

    /// The payload of a connection task that panicked is dropped where its panicking `Drop` is caught: while the
    /// listener serves, and while it drains.
    #[rstest]
    #[case::while_it_serves(false)]
    #[case::while_it_drains(true)]
    #[tokio::test]
    async fn a_connection_that_throws_a_bomb(#[case] draining: bool) {
        let server = Running::start(0).await;
        let mut client = server.connect().await;
        ask(&mut client, "/bomb").await;
        assert!(server.becomes_open(1).await, "accepted");
        if draining {
            drop(server.stop);
            server.throw.notify_one();
        } else {
            server.throw.notify_one();
            assert!(server.becomes_open(0).await, "gone");
            drop(server.stop);
        }
        server.task.await.expect("joined").expect("served");
        assert_eq!(server.connections.open(), 0, "after the stop");
    }
}
