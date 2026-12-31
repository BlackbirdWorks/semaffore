//! The listeners: the bind of the addresses and the servers on them.

use semaffore_core::TimerWaiter;
use semaffore_http::Identity;
use semaffore_http::Traced;
use semaffore_http::{AppState, Settings, ops_router, router};
use semaffore_http::{Counted, ListenLimits, TlsListener, serve_any};
use socket2::{Domain, Protocol, Socket, Type};
use std::future::Future;
use std::io;
use std::net::{IpAddr, Ipv4Addr, Ipv6Addr, SocketAddr};
use std::sync::Arc;
use std::time::Duration;
use tokio::net::TcpListener;
use tokio::sync::watch;

use super::RunError;
use super::Telemetry;
use crate::wire::lone_cap_warning;

/// The limits of the main and the ops listener; `h2c` is in the same order.
pub(super) const fn limits(
    settings: &Settings,
    h2c: (bool, bool),
    bound: Duration,
) -> (ListenLimits, ListenLimits) {
    let main = ListenLimits::api(h2c.0, bound);
    let main = if settings.streams.is_some() {
        main.with_streams()
    } else {
        main
    };
    (main, ListenLimits::ops(h2c.1, bound))
}

/// Bind a listener; the error names the role and the address.
async fn bind(role: &'static str, address: &str, queue: i32) -> Result<TcpListener, RunError> {
    listen(address, queue)
        .await
        .map_err(|source| RunError::Listen {
            role,
            address: address.to_owned(),
            source,
        })
}

/// Listen on `address`: the one place every listener is made. An address with no host (`:1031`, the form of Go's
/// documentation and of semaphore's default) or with the host `[::]` or `0.0.0.0` takes every address of both families,
/// as Go's `net.Listen` does; any other goes to the standard resolver, and the first address that binds is taken.
async fn listen(address: &str, queue: i32) -> io::Result<TcpListener> {
    if let Some(port) = port_of_every_host(address) {
        return listen_everywhere(port, queue);
    }
    let mut failed = io::Error::new(
        io::ErrorKind::InvalidInput,
        "could not resolve to any address",
    );
    for resolved in tokio::net::lookup_host(address).await? {
        let socket = stream(Domain::for_address(resolved));
        match socket.and_then(|socket| listen_on(socket, resolved, queue)) {
            Ok(listener) => return Ok(listener),
            Err(error) => failed = error,
        }
    }
    Err(failed)
}

/// The last colon ends the host in every form that the bootstrap check accepts (an IPv6 host is in brackets).
fn port_of_every_host(address: &str) -> Option<u16> {
    match address.rsplit_once(':')? {
        ("" | "[::]" | "0.0.0.0", port) => port.parse().ok(),
        _ => None,
    }
}

fn stream(domain: Domain) -> io::Result<Socket> {
    Socket::new(domain, Type::STREAM, Some(Protocol::TCP))
}

/// One socket on `[::]` that takes IPv4 too, or `0.0.0.0` where the host has no IPv6.
fn listen_everywhere(port: u16, queue: i32) -> io::Result<TcpListener> {
    let both = stream(Domain::IPV6).and_then(|socket| socket.set_only_v6(false).map(|()| socket));
    let (socket, host) = match both {
        Ok(socket) => (socket, IpAddr::V6(Ipv6Addr::UNSPECIFIED)),
        Err(_) => (stream(Domain::IPV4)?, IpAddr::V4(Ipv4Addr::UNSPECIFIED)),
    };
    listen_on(socket, SocketAddr::new(host, port), queue)
}

/// Bind `socket` to `address` and listen with `queue` places for connections that wait to be accepted.
fn listen_on(socket: Socket, address: SocketAddr, queue: i32) -> io::Result<TcpListener> {
    // what `TcpListener::bind` sets: a restart is not held up by the connections of the process before
    socket.set_reuse_address(true)?;
    socket.set_nonblocking(true)?;
    socket.bind(&address.into())?;
    socket.listen(queue)?;
    TcpListener::from_std(socket.into())
}

/// Go's `syscall.SOMAXCONN` on Linux, its answer where the file says nothing.
const SOMAXCONN: i32 = 128;

/// Go's `dtoi` refuses a number from here on.
const GO_TOO_LARGE: i32 = 0x00FF_FFFF;

/// The connections that may wait to be accepted, as Go's `net` asks for them.
///
/// Go's `maxListenerBacklog` (`sock_linux.go`) takes the system's `somaxconn`, not the 128 that `TcpListener::bind`
/// passes. The argument is the text of that file, `None` when it cannot be read.
#[must_use]
pub fn listen_queue(somaxconn: Option<&str>) -> i32 {
    somaxconn
        .and_then(|text| text.split_whitespace().next()?.parse::<i32>().ok())
        .filter(|most| (1..GO_TOO_LARGE).contains(most))
        .unwrap_or(SOMAXCONN)
}

/// What a start line says of a listener: TLS on or off, and the protocols it speaks.
const fn protocols_of(tls: Option<&Identity>, h2c: bool) -> (bool, &'static str) {
    match tls {
        None if h2c => (false, "h2c,http1"),
        None => (false, "http1"),
        Some(identity) if identity.http2() => (true, "h2,http1"),
        Some(_) => (true, "http1"),
    }
}

/// Bind the main listener and, when the file defines one, the ops listener; each keeps its certificate.
pub(super) async fn bind_all(
    address: &str,
    ops_address: Option<&str>,
    (main_tls, ops_tls): (Option<Identity>, Option<Identity>),
    (main_limits, ops_limits): (ListenLimits, ListenLimits),
) -> Result<Listeners, RunError> {
    // read once, for every listener
    let somaxconn = tokio::fs::read_to_string("/proc/sys/net/core/somaxconn").await;
    let queue = listen_queue(somaxconn.ok().as_deref());
    let listener = bind("main", address, queue).await?;
    let (tls, protocols) = protocols_of(main_tls.as_ref(), main_limits.h2c);
    tracing::info!(address = %address, tls, protocols, "listening");
    let ops = bind_ops(ops_address, ops_tls.as_ref(), ops_limits.h2c, queue).await?;
    Ok(Listeners {
        main: (listener, address.to_owned(), main_tls, main_limits),
        ops: ops
            .zip(ops_address)
            .map(|(listener, address)| (listener, address.to_owned(), ops_tls, ops_limits)),
    })
}

/// Bind the ops listener when the bootstrap file defines one.
async fn bind_ops(
    address: Option<&str>,
    identity: Option<&Identity>,
    h2c: bool,
    queue: i32,
) -> Result<Option<TcpListener>, RunError> {
    let Some(address) = address else {
        return Ok(None);
    };
    let bound = bind("ops", address, queue).await?;
    let (tls, protocols) = protocols_of(identity, h2c);
    tracing::info!(address = %address, tls, protocols, "ops listening");
    Ok(Some(bound))
}

/// The bound listeners with their addresses, for the error text.
pub(super) struct Listeners {
    main: (TcpListener, String, Option<Identity>, ListenLimits),
    ops: Option<(TcpListener, String, Option<Identity>, ListenLimits)>,
}

/// Serve the main listener and, when there is one, the ops listener; both drain on the one signal. When either fails,
/// the relay stops with that error: the other listener is drained first.
pub(super) async fn serve_listeners(
    listeners: Listeners,
    state: AppState,
    drain: watch::Receiver<bool>,
    telemetry: &Telemetry,
) -> Result<(), RunError> {
    let (halt, halted) = watch::channel(false);
    let stop_on = |mut drain: watch::Receiver<bool>, mut halted: watch::Receiver<bool>| async move {
        tokio::select! {
            _ = drain.wait_for(|done| *done) => {}
            _ = halted.wait_for(|stop| *stop) => {}
        }
    };
    let (main_listener, main_address, main_tls, main_limits) = listeners.main;
    let connections = state.settings.connections.clone();
    if let Some(warning) = lone_cap_warning(listeners.ops.is_some(), connections.api.max()) {
        tracing::warn!("{warning}");
    }
    if listeners.ops.is_none() {
        // Go `logOpsListener`
        tracing::info!(
            notServed = "/info",
            "The ops listener is not configured: the main listener serves the client APIs, the health and the probes only, the other ops endpoints are not served (define a listener with the role ops to serve them)"
        );
    }
    let main_tls = main_tls.map(tls_listener);
    let ops = listeners
        .ops
        .map(|(listener, address, tls, limits)| (listener, address, tls.map(tls_listener), limits));
    telemetry.report_listeners(
        &connections,
        [
            main_tls.as_ref().map(TlsListener::failures),
            ops.as_ref()
                .and_then(|(_, _, tls, _)| tls.as_ref().map(TlsListener::failures)),
        ],
    );
    let tracer = telemetry.tracer();
    let main_listener = Counted::new(main_listener, connections.api);
    let server = Box::pin(async {
        // no tracer: the bare service is served, with no wrapper and no span
        let result = match tracer {
            Some(tracer) => {
                serve_any(
                    main_listener,
                    Traced::new(router(state.clone()), tracer)
                        .in_process(state.settings.in_process.is_some())
                        .streams(state.settings.sse.is_some(), state.settings.ws.is_some()),
                    main_tls,
                    main_limits,
                    stop_on(drain.clone(), halted.clone()),
                )
                .await
            }
            None => {
                serve_any(
                    main_listener,
                    router(state.clone()),
                    main_tls,
                    main_limits,
                    stop_on(drain.clone(), halted.clone()),
                )
                .await
            }
        };
        result.map_err(|source| RunError::Listen {
            role: "main",
            address: main_address.clone(),
            source,
        })
    });
    let Some((ops_listener, ops_address, ops_tls, ops_limits)) = ops else {
        return server.await;
    };
    let ops = Box::pin(async {
        serve_any(
            Counted::new(ops_listener, connections.ops),
            ops_router(state.clone()),
            ops_tls,
            ops_limits,
            stop_on(drain.clone(), halted.clone()),
        )
        .await
        .map_err(|source| RunError::Listen {
            role: "ops",
            address: ops_address.clone(),
            source,
        })
    });
    join_listeners(server, ops, &halt).await
}

/// The listener that serves TLS: the certificate files are looked at again every 30 seconds, on a timer.
fn tls_listener(identity: Identity) -> TlsListener {
    TlsListener::new(identity, Arc::new(TimerWaiter))
}

/// Run two listener futures to the end; the seam of `serve_listeners`, so a test can pass one that fails.
///
/// When one ends first, `halt` is sent so the other drains, and both are awaited; the relay stops with the first error.
/// A second error is not dropped: it is logged at error level, with the listener name and address its error carries.
///
/// # Errors
/// The [`RunError`] of the listener that failed first, or of the other one when only it failed.
pub async fn join_listeners(
    server: impl Future<Output = Result<(), RunError>>,
    ops: impl Future<Output = Result<(), RunError>>,
    halt: &watch::Sender<bool>,
) -> Result<(), RunError> {
    let mut server = std::pin::pin!(server);
    let mut ops = std::pin::pin!(ops);
    let (first, other) = tokio::select! {
        done = &mut server => {
            let _ = halt.send(true);
            (done, ops.await)
        }
        done = &mut ops => {
            let _ = halt.send(true);
            (done, server.await)
        }
    };
    match (first, other) {
        (Err(first), Err(second)) => {
            tracing::error!(error = %second, "a second listener failed while the relay was stopping");
            Err(first)
        }
        (Err(failed), Ok(())) | (Ok(()), Err(failed)) => Err(failed),
        (Ok(()), Ok(())) => Ok(()),
    }
}
