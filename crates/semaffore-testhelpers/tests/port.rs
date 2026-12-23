//! `free_port` across test processes: a port belongs to one process until it ends.

#![cfg(test)]

use std::net::UdpSocket;

use semaffore_testhelpers::free_port;

#[test]
fn a_port_claimed_by_another_process_is_not_given() {
    let first = free_port();
    assert!(
        UdpSocket::bind(("127.0.0.1", first)).is_err(),
        "the port is not claimed for this process"
    );
    // what another test process does for the port this one would be given next
    let theirs = UdpSocket::bind(("127.0.0.1", first + 1));
    assert_ne!(free_port(), first + 1, "{theirs:?}");
}
