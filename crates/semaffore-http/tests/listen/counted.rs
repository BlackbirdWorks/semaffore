//! `Counted`: a listener whose connections are counted where the caller can read them.

use std::sync::Arc;
use std::time::Duration;

use axum::Router;
use rstest::rstest;
use semaffore_http::{Connections, Counted, DEFAULT_DRAIN, ListenLimits, serve_any};
use semaffore_testhelpers::wait_until;
use tokio::net::{TcpListener, TcpStream};
use tokio::sync::oneshot;

#[rstest]
#[case::none(0)]
#[case::one(1)]
#[case::each_of_them(3)]
#[tokio::test]
async fn counted_new(#[case] clients: usize) {
    let listener = TcpListener::bind("127.0.0.1:0").await.expect("bind");
    let address = listener.local_addr().expect("address");
    let connections = Arc::<Connections>::default();
    let (stop, stopped) = oneshot::channel::<()>();
    let task = tokio::spawn(serve_any(
        Counted::new(listener, Arc::clone(&connections)),
        Router::new(),
        None,
        ListenLimits::api(false, DEFAULT_DRAIN),
        async {
            let _ = stopped.await;
        },
    ));
    let mut held = Vec::new();
    for _ in 0..clients {
        held.push(TcpStream::connect(address).await.expect("connect"));
    }
    let counted = wait_until(Duration::from_millis(1), async || {
        connections.open() == clients
    });
    assert!(counted.await, "{} open", connections.open());
    drop((held, stop));
    task.await.expect("joined").expect("served");
}
