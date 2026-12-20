//! The accept loop of a listener: HTTP/1.1 in cleartext, or TLS with HTTP/1.1 and, when `h2` is on, HTTP/2 by ALPN.
//!
//! Go to Rust map: `Server.serve` / `Server.ServeTLS` of `net/http` as `internal/relay/api` `serve` sets them up.

use std::convert::Infallible;
use std::future::Future;
use std::net::SocketAddr;
use std::pin::pin;
use std::sync::Arc;
use std::sync::atomic::{AtomicU64, Ordering};
use std::time::Duration;

use axum::extract::{ConnectInfo, Request};
use axum::response::Response;
use hyper::body::Incoming;
use hyper::service::service_fn;
use hyper_util::rt::{TokioExecutor, TokioIo};
use hyper_util::server::conn::auto::Builder;
use semaffore_core::poll::Waiter;
use tokio::io::AsyncWriteExt;
use tokio::net::{TcpListener, TcpStream};
use tokio::sync::watch;
use tokio::task::JoinSet;
use tokio_rustls::TlsAcceptor;
use tower_service::Service;

use crate::tls::{DEFAULT_INTERVAL, Identity, TlsError};

/// How long a client has to finish the TLS handshake: `ReadHeaderTimeout` of the Go server, 10 seconds.
pub const DEFAULT_HANDSHAKE_TIMEOUT: Duration = Duration::from_secs(10);

/// What `net/http` writes to a client that speaks HTTP to a TLS listener.
const PLAIN_HTTP_ANSWER: &[u8] =
    b"HTTP/1.0 400 Bad Request\r\n\r\nClient sent an HTTP request to an HTTPS server.\n";

/// The first five bytes of an HTTP request (`tlsRecordHeaderLooksLikeHTTP`).
const HTTP_PREFIXES: [&[u8; 5]; 5] = [b"GET /", b"HEAD ", b"POST ", b"PUT /", b"OPTIO"];

/// A listener that serves TLS.
pub struct TlsListener {
    identity: Identity,
    waiter: Arc<dyn Waiter>,
    interval: Duration,
    handshake_timeout: Duration,
    failures: Arc<AtomicU64>,
}

impl TlsListener {
    /// A listener that looks at the certificate files every [`DEFAULT_INTERVAL`] on `waiter`.
    #[must_use]
    pub fn new(identity: Identity, waiter: Arc<dyn Waiter>) -> Self {
        Self {
            identity,
            waiter,
            interval: DEFAULT_INTERVAL,
            handshake_timeout: DEFAULT_HANDSHAKE_TIMEOUT,
            failures: Arc::new(AtomicU64::new(0)),
        }
    }

    /// The time a client has to finish the handshake.
    #[must_use]
    pub const fn with_handshake_timeout(mut self, timeout: Duration) -> Self {
        self.handshake_timeout = timeout;
        self
    }

    /// How many handshakes did not complete (a client that is not TLS, that is too slow, or that the configuration
    /// refuses). The counter is shared: read it while the listener runs.
    #[must_use]
    pub fn failures(&self) -> Arc<AtomicU64> {
        Arc::clone(&self.failures)
    }
}

/// How one accepted connection starts.
struct Entry {
    acceptor: TlsAcceptor,
    timeout: Duration,
    failures: Arc<AtomicU64>,
}

enum Handshake {
    Done(Box<tokio_rustls::server::TlsStream<TcpStream>>),
    Failed,
}

impl Entry {
    async fn accept(&self, mut stream: TcpStream) -> Handshake {
        let outcome = tokio::time::timeout(self.timeout, async {
            match speaks_http(&stream).await {
                Ok(true) => {
                    let _ = stream.write_all(PLAIN_HTTP_ANSWER).await;
                    let _ = stream.shutdown().await;
                    return Handshake::Failed;
                }
                Ok(false) => {}
                Err(_) => return Handshake::Failed,
            }
            self.acceptor
                .accept(stream)
                .await
                .map_or(Handshake::Failed, |tls| Handshake::Done(Box::new(tls)))
        })
        .await;
        match outcome {
            Ok(Handshake::Done(tls)) => Handshake::Done(tls),
            Ok(Handshake::Failed) | Err(_) => {
                self.failures.fetch_add(1, Ordering::Relaxed);
                // nothing of the peer: not its address, not its bytes
                tracing::debug!("a tls handshake did not complete");
                Handshake::Failed
            }
        }
    }
}

/// Whether the first bytes of the connection are those of an HTTP request, without reading them.
async fn speaks_http(stream: &TcpStream) -> std::io::Result<bool> {
    let mut seen = [0_u8; 5];
    loop {
        stream.readable().await?;
        let count = stream.peek(&mut seen).await?;
        let Some(head) = seen.get(..count).filter(|head| !head.is_empty()) else {
            return Ok(false);
        };
        if !HTTP_PREFIXES.iter().any(|known| known.starts_with(head)) {
            return Ok(false);
        }
        if head.len() == seen.len() {
            return Ok(true);
        }
        // a part of a method: the rest is on its way
        tokio::time::sleep(Duration::from_millis(1)).await;
    }
}

/// Serve `service` on `listener` until `shutdown` resolves, then finish the requests in flight.
///
/// # Errors
/// The I/O error of the listener.
pub async fn serve<S>(
    listener: TcpListener,
    service: S,
    shutdown: impl Future<Output = ()> + Send + 'static,
) -> std::io::Result<()>
where
    S: Service<Request, Response = Response, Error = Infallible> + Clone + Send + 'static,
    S::Future: Send,
{
    accept_loop(listener, service, None, shutdown).await
}

/// Serve `service` in cleartext, or over TLS when `tls` is set, until `shutdown` resolves.
///
/// # Errors
/// The I/O error of the listener; a configuration that cannot be built is an [`std::io::ErrorKind::Other`] error.
pub async fn serve_any<S>(
    listener: TcpListener,
    service: S,
    tls: Option<TlsListener>,
    shutdown: impl Future<Output = ()> + Send + 'static,
) -> std::io::Result<()>
where
    S: Service<Request, Response = Response, Error = Infallible> + Clone + Send + 'static,
    S::Future: Send,
{
    let Some(tls) = tls else {
        return serve(listener, service, shutdown).await;
    };
    serve_tls(listener, service, tls, shutdown)
        .await
        .map_err(|error| match error {
            ServeError::Io(io) => io,
            ServeError::Tls(other) => std::io::Error::other(other),
        })
}

/// Serve `service` over TLS on `listener` until `shutdown` resolves, then finish the requests in flight. The certificate
/// files are looked at again while it runs.
///
/// # Errors
/// [`TlsError`] when the configuration of the listener cannot be built; the I/O error of the listener otherwise.
pub async fn serve_tls<S>(
    listener: TcpListener,
    service: S,
    tls: TlsListener,
    shutdown: impl Future<Output = ()> + Send + 'static,
) -> Result<(), ServeError>
where
    S: Service<Request, Response = Response, Error = Infallible> + Clone + Send + 'static,
    S::Future: Send,
{
    let config = tls.identity.server_config()?;
    let entry = Arc::new(Entry {
        acceptor: TlsAcceptor::from(config),
        timeout: tls.handshake_timeout,
        failures: Arc::clone(&tls.failures),
    });
    let serving = accept_loop(listener, service, Some(entry), shutdown);
    let fresh = tls.identity.keep_fresh(tls.waiter.as_ref(), tls.interval);
    tokio::select! {
        served = serving => Ok(served?),
        never = fresh => match never {},
    }
}

/// Why a TLS listener stopped.
#[derive(Debug, thiserror::Error)]
pub enum ServeError {
    /// The TLS configuration could not be built.
    #[error(transparent)]
    Tls(#[from] TlsError),
    /// The listener failed.
    #[error("{0}")]
    Io(#[from] std::io::Error),
}

async fn accept_loop<S>(
    listener: TcpListener,
    service: S,
    entry: Option<Arc<Entry>>,
    shutdown: impl Future<Output = ()> + Send + 'static,
) -> std::io::Result<()>
where
    S: Service<Request, Response = Response, Error = Infallible> + Clone + Send + 'static,
    S::Future: Send,
{
    let (drain, drained) = watch::channel(false);
    let mut connections = JoinSet::new();
    let mut shutdown = pin!(shutdown);
    loop {
        tokio::select! {
            () = &mut shutdown => break,
            accepted = listener.accept() => match accepted {
                Ok((stream, peer)) => {
                    connections.spawn(connection(
                        stream,
                        peer,
                        service.clone(),
                        entry.clone(),
                        drained.clone(),
                    ));
                }
                Err(error) => {
                    // a client that gave up before the accept is not the listener's failure; anything else (no
                    // descriptor left) is waited out
                    if !matches!(
                        error.kind(),
                        std::io::ErrorKind::ConnectionAborted
                            | std::io::ErrorKind::ConnectionReset
                            | std::io::ErrorKind::Interrupted
                    ) {
                        tracing::warn!(error = %error, "accepting a connection failed");
                        tokio::time::sleep(Duration::from_secs(1)).await;
                    }
                }
            },
            Some(_) = connections.join_next() => {}
        }
    }
    drop(listener);
    let _ = drain.send(true);
    while connections.join_next().await.is_some() {}
    Ok(())
}

async fn connection<S>(
    stream: TcpStream,
    peer: SocketAddr,
    service: S,
    entry: Option<Arc<Entry>>,
    drained: watch::Receiver<bool>,
) where
    S: Service<Request, Response = Response, Error = Infallible> + Clone + Send + 'static,
    S::Future: Send,
{
    match entry {
        None => {
            let builder = Builder::new(TokioExecutor::new()).http1_only();
            run(builder, TokioIo::new(stream), peer, service, drained).await;
        }
        Some(entry) => {
            let Handshake::Done(tls) = entry.accept(stream).await else {
                return;
            };
            let h2 = tls.get_ref().1.alpn_protocol() == Some(b"h2".as_slice());
            let builder = Builder::new(TokioExecutor::new());
            let builder = if h2 {
                builder.http2_only()
            } else {
                builder.http1_only()
            };
            run(builder, TokioIo::new(*tls), peer, service, drained).await;
        }
    }
}

async fn run<I, S>(
    builder: Builder<TokioExecutor>,
    io: TokioIo<I>,
    peer: SocketAddr,
    service: S,
    mut drained: watch::Receiver<bool>,
) where
    I: tokio::io::AsyncRead + tokio::io::AsyncWrite + Unpin + Send + 'static,
    S: Service<Request, Response = Response, Error = Infallible> + Clone + Send + 'static,
    S::Future: Send,
{
    let hyper_service = service_fn(move |request: hyper::Request<Incoming>| {
        let mut service = service.clone();
        async move {
            let mut request = request.map(axum::body::Body::new);
            request.extensions_mut().insert(ConnectInfo(peer));
            std::future::poll_fn(|cx| service.poll_ready(cx))
                .await
                .map_err(|never| match never {})?;
            service.call(request).await
        }
    });
    let connection = builder.serve_connection_with_upgrades(io, hyper_service);
    let mut connection = pin!(connection);
    tokio::select! {
        ended = connection.as_mut() => {
            if let Err(error) = ended {
                tracing::debug!(error = %error, "a connection ended with an error");
            }
        }
        () = async { let _ = drained.wait_for(|done| *done).await; } => {
            connection.as_mut().graceful_shutdown();
            if let Err(error) = connection.as_mut().await {
                tracing::debug!(error = %error, "a connection ended with an error");
            }
        }
    }
}
