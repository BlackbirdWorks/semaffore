//! `free_port` across test processes: a port belongs to one process until it ends.

#![cfg(test)]

use std::net::UdpSocket;
use std::process::Command;

use rstest::rstest;
use semaffore_testhelpers::free_port;

#[rstest]
fn a_port_claimed_by_another_process_is_not_given() {
    let first = free_port();
    assert!(
        UdpSocket::bind(("127.0.0.1", first)).is_err(),
        "the port is not claimed for this process"
    );
    // what another test process does for the port this one would be given next
    let theirs = UdpSocket::bind(("127.0.0.1", first.saturating_add(1)));
    assert_ne!(free_port(), first.saturating_add(1), "{theirs:?}");
}

/// Set for the child process of the row below, which takes ports until it cannot.
const EXHAUST: &str = "SEMAFFORE_TEST_EXHAUST_PORTS";

#[rstest]
fn a_process_that_can_bind_nothing_is_told_so() {
    if std::env::var_os(EXHAUST).is_some() {
        // each claim holds a file descriptor, so the limit of the shell below ends this
        (0..1_000).for_each(|_| {
            let _ = free_port();
        });
        return;
    }
    // the CPU limit kills a child that looks for a port for ever
    let child = Command::new("sh")
        .args(["-c", "ulimit -n 64; ulimit -t 30; exec \"$@\"", "sh"])
        .arg(std::env::current_exe().unwrap())
        .args([
            "--exact",
            "a_process_that_can_bind_nothing_is_told_so",
            "--nocapture",
        ])
        .env(EXHAUST, "1")
        .output()
        .unwrap();
    let stderr = String::from_utf8_lossy(&child.stderr);
    assert!(
        stderr.contains("free_port: no port can be claimed"),
        "{}: {stderr}",
        child.status
    );
}
