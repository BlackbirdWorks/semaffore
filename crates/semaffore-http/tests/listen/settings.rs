//! `ListenLimits` and `Connections`: what a listener is configured with and counts.

use std::num::NonZeroUsize;
use std::time::Duration;

use rstest::rstest;
use semaffore_http::{
    Connections, IDLE_TIMEOUT, ListenLimits, READ_HEADER_TIMEOUT, READ_TIMEOUT,
    STREAM_WRITE_TIMEOUT, WRITE_TIMEOUT,
};

const DRAIN: Duration = Duration::from_secs(7);

#[rstest]
#[case::h2c(true)]
#[case::without_h2c(false)]
fn listen_limits_api(#[case] h2c: bool) {
    let got = ListenLimits::api(h2c, DRAIN);
    assert_eq!((got.h2c, got.drain), (h2c, DRAIN));
    assert_eq!(
        (got.read_header, got.read, got.idle),
        (READ_HEADER_TIMEOUT, READ_TIMEOUT, IDLE_TIMEOUT)
    );
    assert_eq!((got.write, got.stream_write), (Some(WRITE_TIMEOUT), None));
}

#[rstest]
#[case::h2c(true)]
#[case::without_h2c(false)]
fn listen_limits_ops(#[case] h2c: bool) {
    let got = ListenLimits::ops(h2c, DRAIN);
    assert_eq!((got.h2c, got.drain), (h2c, DRAIN));
    assert_eq!(
        (got.read_header, got.read, got.idle),
        (READ_HEADER_TIMEOUT, READ_TIMEOUT, IDLE_TIMEOUT)
    );
    assert_eq!((got.write, got.stream_write), (None, None));
}

/// net/http `tlsHandshakeTimeout`: the smallest positive of the header, read and write timeouts.
#[rstest]
#[case::of_semaphore((10, 30, Some(60)), Some(10))]
#[case::without_a_write_timeout((10, 30, None), Some(10))]
#[case::the_read_is_the_shortest((10, 5, Some(60)), Some(5))]
#[case::the_write_is_the_shortest((10, 30, Some(3)), Some(3))]
#[case::a_zero_is_no_timeout((0, 30, Some(0)), Some(30))]
#[case::none_at_all((0, 0, None), None)]
fn tls_handshake_timeout(
    #[case] (read_header, read, write): (u64, u64, Option<u64>),
    #[case] want: Option<u64>,
) {
    let limits = ListenLimits {
        read_header: Duration::from_secs(read_header),
        read: Duration::from_secs(read),
        write: write.map(Duration::from_secs),
        ..ListenLimits::api(false, DRAIN)
    };
    assert_eq!(
        limits.tls_handshake_timeout(),
        want.map(Duration::from_secs)
    );
}

#[rstest]
#[case::of_the_api(ListenLimits::api(true, DRAIN), Some(WRITE_TIMEOUT))]
#[case::of_the_ops_port(ListenLimits::ops(true, DRAIN), None)]
fn listen_limits_with_streams(#[case] limits: ListenLimits, #[case] write: Option<Duration>) {
    let got = limits.with_streams();
    assert_eq!(
        (got.stream_write, got.write),
        (Some(STREAM_WRITE_TIMEOUT), write)
    );
}

#[rstest]
#[case::no_cap(None)]
#[case::a_cap_of_one(NonZeroUsize::new(1))]
#[case::a_large_cap(NonZeroUsize::new(usize::MAX))]
fn connections_new(#[case] max: Option<NonZeroUsize>) {
    let got = Connections::new(max);
    assert_eq!(got.max(), max);
    assert_eq!((got.open(), got.accepted_without_delay()), (0, 0));
}
