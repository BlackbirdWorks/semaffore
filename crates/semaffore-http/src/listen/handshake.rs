//! The TLS handshake of a connection.

use std::pin::Pin;
use std::sync::Arc;
use std::sync::atomic::{AtomicU64, Ordering};
use std::time::Duration;

use tokio::net::TcpStream;
use tokio_io_timeout::TimeoutStream;
use tokio_rustls::TlsAcceptor;

/// How one accepted connection starts.
pub(super) struct Entry {
    pub(super) acceptor: TlsAcceptor,
    pub(super) timeout: Duration,
    pub(super) failures: Arc<AtomicU64>,
}

/// The socket of one connection, under its write timeout.
pub(super) type Wire = Pin<Box<TimeoutStream<TcpStream>>>;

pub(super) type Secured = tokio_rustls::server::TlsStream<Wire>;

impl Entry {
    pub(super) async fn accept(&self, stream: Wire) -> Option<Box<Secured>> {
        let handshake = tokio::time::timeout(self.timeout, self.acceptor.accept(stream));
        if let Ok(Ok(tls)) = handshake.await {
            return Some(Box::new(tls));
        }
        self.failures.fetch_add(1, Ordering::Relaxed);
        // nothing of the peer: not its address, not its bytes
        tracing::debug!("a tls handshake did not complete");
        None
    }
}
