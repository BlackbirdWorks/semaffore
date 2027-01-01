//! The TLS handshake of a connection, and what a stop of the listener waits for.

use std::pin::Pin;
use std::sync::Arc;
use std::sync::atomic::{AtomicU64, Ordering};
use std::time::Duration;

use rustls::server::Acceptor;
use tokio::net::TcpStream;
use tokio::sync::watch;
use tokio_io_timeout::TimeoutStream;
use tokio_rustls::LazyConfigAcceptor;

use super::body::Requests;
use crate::tls::Negotiation;

/// How one accepted connection starts.
pub(super) struct Entry {
    pub(super) negotiation: Negotiation,
    pub(super) timeout: Duration,
    pub(super) failures: Arc<AtomicU64>,
}

/// The socket of one connection, under its write timeout.
pub(super) type Wire = Pin<Box<TimeoutStream<TcpStream>>>;

pub(super) type Secured = tokio_rustls::server::TlsStream<Wire>;

/// The age, from its accept, at which a connection that has sent no request no longer holds a stop: `net/http`
/// `Shutdown` closes such a connection as idle (`closeIdleConns`, Go issue 22682), a silent one and one in its
/// handshake alike.
const UNASKED_AT_STOP: Duration = Duration::from_secs(5);

/// Resolves once the connection accepted at `since` is [`UNASKED_AT_STOP`] old.
async fn unasked_too_long(since: tokio::time::Instant) {
    if let Some(due) = since.checked_add(UNASKED_AT_STOP) {
        tokio::time::sleep_until(due).await;
    }
}

/// Resolves once the listener stops; one that is gone has stopped too.
pub(super) async fn stopped(drained: &mut watch::Receiver<bool>) {
    let _ = drained.wait_for(|done| *done).await;
}

/// Resolves at once for a connection that is closed as soon as the listener stops (`since` is `None`), and for one that
/// speaks HTTP/2, which is told with a GOAWAY. Else it waits for the first request of the connection, or until it has had
/// [`UNASKED_AT_STOP`] to send one.
pub(super) async fn may_close(requests: &Requests, since: Option<tokio::time::Instant>) {
    let Some(since) = since else {
        return;
    };
    let asked = async {
        loop {
            let changed = requests.changed.notified();
            if requests.begun.load(Ordering::Acquire) > 0 || requests.h2.load(Ordering::Acquire) {
                return;
            }
            changed.await;
        }
    };
    tokio::select! {
        () = asked => {}
        () = unasked_too_long(since) => {}
    }
}

/// The handshake, with the configuration that the `ClientHello` picks.
async fn secure(negotiation: &Negotiation, io: Wire) -> std::io::Result<Secured> {
    let hello = LazyConfigAcceptor::new(Acceptor::default(), io).await?;
    let config = negotiation.config(&hello.client_hello());
    hello.into_stream(config).await
}

pub(super) enum Handshake {
    Done(Box<Secured>),
    Failed,
}

impl Entry {
    pub(super) async fn accept(
        &self,
        stream: Wire,
        (mut drained, since): (watch::Receiver<bool>, tokio::time::Instant),
    ) -> Handshake {
        let handshake = tokio::time::timeout(self.timeout, secure(&self.negotiation, stream));
        let outcome = tokio::select! {
            biased;
            outcome = handshake => outcome,
            // nothing failed: the relay stops
            () = async {
                stopped(&mut drained).await;
                unasked_too_long(since).await;
            } => return Handshake::Failed,
        };
        if let Ok(Ok(tls)) = outcome {
            return Handshake::Done(Box::new(tls));
        }
        self.failures.fetch_add(1, Ordering::Relaxed);
        // nothing of the peer: not its address, not its bytes
        tracing::debug!("a tls handshake did not complete");
        Handshake::Failed
    }
}
