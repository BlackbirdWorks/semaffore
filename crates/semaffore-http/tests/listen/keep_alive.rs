//! TCP keep-alive as Go sets it on an accepted connection (`net/tcpsock.go` `newTCPConn`, defaults of `net/dial.go`).

#[cfg(test)]
mod rows {
    use std::time::Duration;

    use rstest::rstest;
    use semaffore_http::{KeepAlive, keep_alive};
    use semaffore_testhelpers::within_test_timeout;
    use socket2::SockRef;
    use tokio::net::{TcpListener, TcpStream};

    const GO: KeepAlive = KeepAlive {
        idle: Duration::from_secs(15),
        interval: Duration::from_secs(15),
        retries: 9,
    };

    /// `earlier`: how often the socket was set up before.
    #[rstest]
    #[case::a_new_connection(0)]
    #[case::a_connection_set_up_before(1)]
    #[tokio::test]
    async fn keep_alive_of(#[case] earlier: usize) {
        let listener = TcpListener::bind("127.0.0.1:0").await.expect("bind");
        let address = listener.local_addr().expect("address");
        let (client, accepted) = within_test_timeout("the connection", async {
            tokio::join!(TcpStream::connect(address), listener.accept())
        })
        .await
        .expect("in time");
        let _client = client.expect("connect");
        let (stream, _) = accepted.expect("accept");
        for _ in 0..earlier {
            keep_alive(&stream).expect("set");
        }

        let got = keep_alive(&stream).expect("set");

        let socket = SockRef::from(&stream);
        let read = KeepAlive {
            idle: socket.tcp_keepalive_time().expect("idle"),
            interval: socket.tcp_keepalive_interval().expect("interval"),
            retries: socket.tcp_keepalive_retries().expect("retries"),
        };
        assert_eq!((got, read), (GO, GO));
        assert!(socket.keepalive().expect("on"));
    }
}
