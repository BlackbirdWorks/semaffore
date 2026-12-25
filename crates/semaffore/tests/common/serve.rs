//! A cleartext listener for a router, for the tests that send real requests.

use std::convert::Infallible;

use axum::extract::Request;
use axum::response::Response;
use semaffore_http::{DEFAULT_DRAIN, ListenLimits, serve_any};
use tokio::net::TcpListener;
use tower::Service;

/// The service in cleartext HTTP/1.1 with the limits the relay gives a main listener that sets none.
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
    let limits = ListenLimits::api(false, DEFAULT_DRAIN);
    serve_any(listener, service, None, limits, shutdown).await
}
