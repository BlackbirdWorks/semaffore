//! The wait that S3 asks for with `Retry-After`, on clocks that the test holds.

use std::sync::Arc;
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::mpsc::Receiver;
use std::time::Duration;

use crate::common::{answer, connection, file_credentials, request_of, source_of};
use jiff::Timestamp;
use rstest::rstest;
use semaffore_core::{Asked, Awaited, Check, Class, Elapsed, Source, SourceError};
use semaffore_s3::S3Source;
use tokio::io::AsyncWriteExt;
use tokio::net::{TcpListener, TcpStream};
use tokio::sync::Notify;

/// Sat, 05 Jan 2030 00:00:00 GMT.
const NOW: i64 = 1_893_801_600;
const NOW_AND_A_MINUTE: i64 = 1_893_801_660;

#[derive(Default)]
struct Clock(AtomicU64);

impl Elapsed for Clock {
    fn elapsed(&self) -> Duration {
        Duration::from_millis(self.0.load(Ordering::Acquire))
    }
}

fn at(second: i64) -> Timestamp {
    Timestamp::from_second(second).unwrap()
}

async fn held(answers: &[(u16, &str, &str)]) -> (S3Source, Arc<Clock>, Receiver<String>) {
    // one answer for each attempt of the SDK
    let steps = answers
        .iter()
        .flat_map(|(status, header, code)| {
            let body = format!("<Error><Code>{code}</Code></Error>");
            vec![answer(*status, header, &body); 3]
        })
        .collect();
    let (endpoint, requests) = crate::common::server(steps).await;
    let clock = Arc::new(Clock::default());
    let source = source_of(&connection(&endpoint, &file_credentials())).await;
    let wall = Arc::<Clock>::clone(&clock);
    let source = source.with_clocks(
        Arc::<Clock>::clone(&clock),
        Arc::new(move || {
            let passed = i64::try_from(wall.elapsed().as_millis()).unwrap();
            Timestamp::from_millisecond(NOW.saturating_mul(1000).saturating_add(passed)).unwrap()
        }),
    );
    (source, clock, requests)
}

#[rstest]
#[case::seconds(503, "Retry-After: 120\r\n", "SlowDown", 0, Some((120_000, 120)))]
#[case::too_many_requests(429, "Retry-After: 7\r\n", "Other", 0, Some((7_000, 7)))]
#[case::a_throttle_code(400, "Retry-After: 7\r\n", "ThrottlingException", 0, Some((7_000, 7)))]
#[case::an_http_date(
    503,
    "Retry-After: Sat, 05 Jan 2030 00:01:00 GMT\r\n",
    "SlowDown",
    0,
    Some((60_000, 60))
)]
#[case::no_upper_limit(
    503,
    "Retry-After: 864000\r\n",
    "SlowDown",
    0,
    Some((864_000_000, 864_000))
)]
#[case::a_date_in_the_past(
    503,
    "Retry-After: Fri, 04 Jan 2030 00:00:00 GMT\r\n",
    "SlowDown",
    0,
    None
)]
#[case::zero(503, "Retry-After: 0\r\n", "SlowDown", 0, None)]
#[case::no_number(503, "Retry-After: soon\r\n", "SlowDown", 0, None)]
#[case::no_header(503, "", "SlowDown", 0, None)]
#[case::a_request_timeout(408, "Retry-After: 60\r\n", "RequestTimeout", 0, None)]
#[case::an_internal_error(500, "Retry-After: 60\r\n", "InternalError", 0, None)]
#[case::a_bad_gateway(502, "Retry-After: 60\r\n", "Other", 0, None)]
#[case::a_gateway_timeout(504, "Retry-After: 60\r\n", "Other", 0, None)]
// the wall clock stands within a second: the end is cut once, not each of its two parts
#[case::an_http_date_within_a_second(
    503,
    "Retry-After: Sat, 05 Jan 2030 00:01:00 GMT\r\n",
    "SlowDown",
    500,
    Some((59_500, 60))
)]
#[case::seconds_within_a_second(503, "Retry-After: 59\r\n", "SlowDown", 500, Some((59_000, 59)))]
#[tokio::test]
async fn asked_wait(
    #[case] status: u16,
    #[case] header: &str,
    #[case] code: &str,
    #[case] answered_at_ms: u64,
    #[case] want: Option<(u64, i64)>,
) {
    let (source, clock, _) = held(&[(status, header, code)]).await;
    clock.0.store(answered_at_ms, Ordering::Release);
    // the request that was throttled was sent, so it failed; only the next one, which the wait stops, waits
    let failed = source.list("p/").await.unwrap_err();
    let next = want.map(|_| source.list("p/"));
    let stopped = match next {
        Some(next) => next.await.err(),
        None => None,
    };
    let wait = want.map(|(left_ms, end)| Asked {
        left: Duration::from_millis(left_ms),
        until: at(NOW.saturating_add(end)),
    });
    let waiting = wait.map(|asked| SourceError::Waiting { until: asked.until });
    assert_eq!(
        (failed, stopped, source.asked_wait()),
        (SourceError::failed("service"), waiting, wait)
    );
}

/// The end that is told is that of the answer: a later look, when both clocks have moved by a part of a second, gives
/// the same second, so one wait is warned of once.
#[rstest]
#[case::at_once(0)]
#[case::half_a_second_later(500)]
#[case::just_before_the_end(59_999)]
#[tokio::test]
async fn one_wait_has_one_end(#[case] later_ms: u64) {
    let (source, clock, _) = held(&[(503, "Retry-After: 60\r\n", "SlowDown")]).await;
    drop(source.list("p/").await);
    clock.0.store(later_ms, Ordering::Release);
    let until = source.asked_wait().map(|asked| asked.until);
    assert_eq!(until, Some(at(NOW_AND_A_MINUTE)));
}

/// While the wait runs nothing is sent; at its end the store is asked again.
#[rstest]
#[tokio::test]
async fn a_held_connection_sends_nothing_until_the_wait_ends() {
    // spare answers keep the server listening, so a request sent during the wait would be recorded
    let (source, clock, requests) =
        held(&[(503, "Retry-After: 60\r\n", "SlowDown"), (200, "", "")]).await;
    drop(source.list("p/").await);
    // the requests of the first answer are read off; none may follow
    assert!(requests.try_iter().count() > 0);
    let waiting = SourceError::Waiting {
        until: at(NOW_AND_A_MINUTE),
    };
    assert_eq!(
        (
            source.list("p/").await.err(),
            source.read("k").await.err(),
            source.head("k").await.0.err(),
            source.list_folder("p/", None).await.err(),
            source.check().await,
            requests.try_iter().count(),
        ),
        (
            Some(waiting.clone()),
            Some(waiting.clone()),
            Some(waiting.clone()),
            Some(waiting),
            Check::Failed(Class::Waiting(at(NOW_AND_A_MINUTE)), ""),
            0,
        )
    );
    clock.0.store(60_000, Ordering::Release);
    assert_eq!(source.asked_wait(), None);
}

/// Two requests are under way when S3 throttles both: the later end is kept, whichever answer came last.
#[rstest]
#[case::the_longer_wait_first("120", "60")]
#[case::the_shorter_wait_first("60", "120")]
#[tokio::test]
async fn a_wait_is_extended_and_never_shortened(#[case] first: &str, #[case] second: &str) {
    let steps = [first, second]
        .map(|seconds| answer(503, &format!("Retry-After: {seconds}\r\n"), ""))
        .to_vec();
    let endpoint = crate::common::server(steps).await.0;
    let once = format!("{}    retry: {{maxAttempts: 1}}\n", file_credentials());
    let source = source_of(&connection(&endpoint, &once)).await;
    let source = source.with_clocks(Arc::new(Clock::default()), Arc::new(|| at(NOW)));
    let _both = tokio::join!(source.list("a/"), source.list("b/"));
    let left = source.asked_wait().map(|asked| asked.left);
    assert_eq!(left, Some(Duration::from_secs(120)));
}

/// A throttled `HeadObject`, or the listing that confirms a missing key, is a failure of the pass and not a key that
/// the store did not describe, which would be read next.
#[rstest]
#[case::the_head(&[503, 503, 503])]
#[case::the_listing_after_a_missing_key(&[404, 503, 503, 503])]
#[tokio::test]
async fn head(#[case] statuses: &[u16]) {
    let steps = statuses
        .iter()
        .map(|status| answer(*status, "Retry-After: 60\r\n", ""))
        .collect();
    let endpoint = crate::common::server(steps).await.0;
    let source = source_of(&connection(&endpoint, &file_credentials())).await;
    let source = source.with_clocks(Arc::new(Clock::default()), Arc::new(|| at(NOW)));
    let first = source.head("k").await.0.err();
    let next = source.head("k").await.0.err();
    let waiting = SourceError::Waiting {
        until: at(NOW_AND_A_MINUTE),
    };
    assert_eq!(
        (first, next),
        (Some(SourceError::failed("service")), Some(waiting))
    );
}

/// Where the answer to the confirming listing of the key `first` stands.
#[derive(Default)]
struct Gate {
    asked: Notify,
    open: Notify,
}

/// `first` is missing and its listing is refused, once the gate opens; `second` is throttled.
async fn answer_by_key(mut stream: TcpStream, gate: Arc<Gate>) {
    let request = request_of(&mut stream).await;
    let line = request.lines().next().unwrap();
    let reply = if line.contains("prefix=first") {
        gate.asked.notify_one();
        gate.open.notified().await;
        answer(403, "", "<Error><Code>AccessDenied</Code></Error>")
    } else if line.contains("/second") {
        answer(503, "Retry-After: 60\r\n", "")
    } else {
        answer(404, "", "")
    };
    stream.write_all(&reply).await.unwrap();
    stream.shutdown().await.unwrap();
}

/// The wait that the answer for another key started leaves a refused confirming listing as it is: the key is not seen,
/// and is read next.
#[rstest]
#[tokio::test]
async fn a_wait_of_another_request_is_not_that_of_a_refused_listing() {
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let endpoint = format!("http://{}", listener.local_addr().unwrap());
    let gate = Arc::new(Gate::default());
    let served = Arc::clone(&gate);
    let server = tokio::spawn(async move {
        loop {
            let (stream, _) = listener.accept().await.unwrap();
            tokio::spawn(answer_by_key(stream, Arc::clone(&served)));
        }
    });
    let once = format!("{}    retry: {{maxAttempts: 1}}\n", file_credentials());
    let source = source_of(&connection(&endpoint, &once)).await;
    let source = source.with_clocks(Arc::new(Clock::default()), Arc::new(|| at(NOW)));
    let throttled = async {
        gate.asked.notified().await;
        let second = source.head("second").await.0;
        gate.open.notify_one();
        second
    };
    let (first, second) = tokio::join!(source.head("first"), throttled);
    server.abort();
    assert_eq!(
        (first.0, second),
        (
            Err(SourceError::Unseen { down: true }),
            Err(SourceError::failed("service"))
        )
    );
}
