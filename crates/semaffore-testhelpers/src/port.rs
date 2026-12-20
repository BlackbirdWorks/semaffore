//! A port for a server that another process binds (a container on the host network): it cannot take a bound socket,
//! so the port is chosen first. Port 0 would give a port of the range that the system hands out to outgoing
//! connections, which a connection of the test itself can take before the server binds it; this one is chosen below
//! that range, spread by process, and checked free at the moment.

use std::net::TcpListener;
use std::sync::atomic::{AtomicU32, Ordering};

const FIRST: u32 = 20_000;
const SPAN: u32 = 10_000;

static NEXT: AtomicU32 = AtomicU32::new(0);

/// A port below the range of outgoing connections that nothing listens on now; a later call gives another.
#[must_use]
pub fn free_port() -> u16 {
    let start = std::process::id().wrapping_mul(97) % SPAN;
    loop {
        let offset = start.wrapping_add(NEXT.fetch_add(1, Ordering::Relaxed)) % SPAN;
        if let Ok(port) = u16::try_from(FIRST.saturating_add(offset))
            && TcpListener::bind(("127.0.0.1", port)).is_ok()
        {
            return port;
        }
    }
}
