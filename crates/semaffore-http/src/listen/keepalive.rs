//! TCP keep-alive of an accepted connection.

use std::time::Duration;

use socket2::{SockRef, TcpKeepalive};
use tokio::net::TcpStream;

/// `defaultTCPKeepAliveIdle`, `defaultTCPKeepAliveInterval` and `defaultTCPKeepAliveCount` of Go `net`, which a
/// `net.ListenConfig` without keep-alive settings, as semaphore's, gives every connection it accepts.
const IDLE: Duration = Duration::from_secs(15);
const INTERVAL: Duration = Duration::from_secs(15);
const RETRIES: u32 = 9;

/// The keep-alive values that a socket reports.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct KeepAlive {
    /// Silence before the first probe.
    pub idle: Duration,
    /// Time between two probes.
    pub interval: Duration,
    /// Probes without an answer after which the connection is dropped.
    pub retries: u32,
}

/// Set TCP keep-alive on `stream` as Go does on an accepted connection.
///
/// A probe after 15 seconds of silence, then one every 15 seconds, 9 in all. A listener calls it for every connection.
/// What the socket then reports is returned.
///
/// # Errors
/// The I/O error of setting or reading a socket option.
///
/// # Examples
///
/// ```
/// use std::time::Duration;
///
/// use semaffore_http::keep_alive;
/// use tokio::net::{TcpListener, TcpStream};
///
/// # #[tokio::main(flavor = "current_thread")]
/// # async fn main() -> std::io::Result<()> {
/// let listener = TcpListener::bind("127.0.0.1:0").await?;
/// let stream = TcpStream::connect(listener.local_addr()?).await?;
/// let applied = keep_alive(&stream)?;
/// assert_eq!(applied.idle, Duration::from_secs(15));
/// # Ok(())
/// # }
/// ```
pub fn keep_alive(stream: &TcpStream) -> std::io::Result<KeepAlive> {
    let socket = SockRef::from(stream);
    let wanted = TcpKeepalive::new()
        .with_time(IDLE)
        .with_interval(INTERVAL)
        .with_retries(RETRIES);
    socket.set_tcp_keepalive(&wanted)?;
    Ok(KeepAlive {
        idle: socket.tcp_keepalive_time()?,
        interval: socket.tcp_keepalive_interval()?,
        retries: socket.tcp_keepalive_retries()?,
    })
}
