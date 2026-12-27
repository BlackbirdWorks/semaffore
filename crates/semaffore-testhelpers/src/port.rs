//! A port for a server that another process binds (the relay under test, a `valkey-server`, a container on the host
//! network): it cannot take a bound socket, so the port is chosen first. Port 0 would give a port of the range that
//! the system hands out to outgoing connections, which a connection of the test itself can take before the server
//! binds it; this one is chosen below that range.
//!
//! Test binaries run side by side, so a port is claimed with a UDP socket on the same number, held until the process
//! ends: UDP and TCP ports do not block each other, so the server still binds the port over TCP, and no other test
//! process can claim it.

use std::net::{TcpListener, UdpSocket};
use std::sync::Mutex;
use std::sync::atomic::{AtomicU32, Ordering};

const FIRST: u32 = 20_000;
const SPAN: u32 = 10_000;

static NEXT: AtomicU32 = AtomicU32::new(0);

/// The claims of this process.
static CLAIMS: Mutex<Vec<UdpSocket>> = Mutex::new(Vec::new());

/// A port below the range of outgoing connections that nothing listens on now and that no other test process holds;
/// a later call gives another.
///
/// # Panics
///
/// When no port of the range can be claimed: each is held, or the process has no file descriptor left.
#[must_use]
pub fn free_port() -> u16 {
    let start = std::process::id().wrapping_mul(97) % SPAN;
    let mut tries = 0..SPAN;
    loop {
        assert!(
            tries.next().is_some(),
            "free_port: no port can be claimed: each is held, or no file descriptor is left"
        );
        let offset = start.wrapping_add(NEXT.fetch_add(1, Ordering::Relaxed)) % SPAN;
        if let Ok(port) = u16::try_from(FIRST.saturating_add(offset))
            && let Ok(claim) = UdpSocket::bind(("127.0.0.1", port))
            && TcpListener::bind(("127.0.0.1", port)).is_ok()
        {
            CLAIMS
                .lock()
                .unwrap_or_else(std::sync::PoisonError::into_inner)
                .push(claim);
            return port;
        }
    }
}
