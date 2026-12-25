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
    use semaffore_http::{Connections, Counted, DEFAULT_DRAIN, ListenLimits, serve_any};
    use semaffore_testhelpers::wait_until;
    use tokio::io::{AsyncReadExt, AsyncWriteExt};
    use tokio::net::{TcpListener, TcpStream};
    use tokio::sync::oneshot;

    struct Running {
        address: SocketAddr,
        connections: Arc<Connections>,
        /// Requests to `/late`.
        late: Arc<AtomicUsize>,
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
            let router = Router::new().route("/ok", get(|| async { "ok" })).route(
                "/late",
                get(move || {
                    counter.fetch_add(1, Ordering::SeqCst);
                    async { "ok" }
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
                stop,
                task,
            }
        }

        async fn connect(&self) -> TcpStream {
            TcpStream::connect(self.address).await.expect("connect")
        }

        async fn becomes_open(&self, want: usize) -> bool {
            wait_until(
                Duration::from_millis(1),
                Duration::from_secs(20),
                async || self.connections.open() == want,
            )
            .await
        }

        async fn end(self) {
            drop(self.stop);
            self.task.await.expect("joined").expect("served");
            assert_eq!(self.connections.open(), 0, "after the stop");
        }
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

    #[tokio::test]
    async fn a_connection_over_the_limit_is_served_once_another_closes() {
        struct Case {
            name: &'static str,
            max: usize,
            /// The open connections while three clients are connected.
            want_open: usize,
            /// Whether the third is served while the other two are open.
            want_served: usize,
        }
        let cases = [
            Case {
                name: "a limit of two",
                max: 2,
                want_open: 2,
                want_served: 0,
            },
            Case {
                name: "a limit that is not reached",
                max: 3,
                want_open: 3,
                want_served: 1,
            },
            Case {
                name: "no limit",
                max: 0,
                want_open: 3,
                want_served: 1,
            },
        ];
        for case in cases {
            let name = case.name;
            let server = Running::start(case.max).await;
            let (mut first, mut second) = (server.connect().await, server.connect().await);
            for stream in [&mut first, &mut second] {
                ask(stream, "/ok").await;
                answered(stream).await;
            }
            assert_eq!(server.connections.open(), 2, "{name}");
            let mut third = server.connect().await;
            ask(&mut third, "/late").await;
            for _ in 0..50 {
                ask(&mut second, "/ok").await;
                answered(&mut second).await;
            }
            assert_eq!(server.connections.open(), case.want_open, "{name}");
            let answers = server.late.load(Ordering::SeqCst);
            assert_eq!(answers, case.want_served, "{name}");
            drop(first);
            answered(&mut third).await;
            assert!(server.becomes_open(2).await, "{name}: the first is gone");
            drop((second, third));
            assert!(server.becomes_open(0).await, "{name}: all are gone");
            server.end().await;
        }
    }
}
