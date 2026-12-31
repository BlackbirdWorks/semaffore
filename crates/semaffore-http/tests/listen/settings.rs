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
