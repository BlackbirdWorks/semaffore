//! The socket of a listener, from the address as written.

use std::io;
use std::net::{IpAddr, Ipv4Addr, Ipv6Addr, SocketAddr};

use socket2::{Domain, Protocol, Socket, Type};
use tokio::net::TcpListener;

/// The connections that wait to be accepted, as `TcpListener::bind` asks for.
const BACKLOG: i32 = 1024;

/// Listen on `address`. An address with no host (`:1031`, the form of Go's documentation and of semaphore's default) or
/// with the host `[::]` takes every address of both families, as Go's `net.Listen` does; any other goes to the
/// standard resolver.
pub(crate) async fn listen(address: &str) -> io::Result<TcpListener> {
    match port_of_every_host(address) {
        Some(port) => listen_everywhere(port),
        None => TcpListener::bind(address).await,
    }
}

/// The last colon ends the host in every form that the bootstrap check accepts (an IPv6 host is in brackets).
fn port_of_every_host(address: &str) -> Option<u16> {
    match address.rsplit_once(':')? {
        ("" | "[::]", port) => port.parse().ok(),
        _ => None,
    }
}

/// One socket on `[::]` that takes IPv4 too, or `0.0.0.0` where the host has no IPv6.
fn listen_everywhere(port: u16) -> io::Result<TcpListener> {
    let stream = |domain| Socket::new(domain, Type::STREAM, Some(Protocol::TCP));
    let both = stream(Domain::IPV6).and_then(|socket| socket.set_only_v6(false).map(|()| socket));
    let (socket, host) = match both {
        Ok(socket) => (socket, IpAddr::V6(Ipv6Addr::UNSPECIFIED)),
        Err(_) => (stream(Domain::IPV4)?, IpAddr::V4(Ipv4Addr::UNSPECIFIED)),
    };
    // what `TcpListener::bind` sets: a restart is not held up by the connections of the process before
    socket.set_reuse_address(true)?;
    socket.set_nonblocking(true)?;
    socket.bind(&SocketAddr::new(host, port).into())?;
    socket.listen(BACKLOG)?;
    TcpListener::from_std(socket.into())
}
