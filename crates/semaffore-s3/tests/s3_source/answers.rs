//! What the S3 source makes of the answers of a scripted server.

use std::sync::Arc;
use std::time::{Duration, UNIX_EPOCH};

use crate::common::{STATIC, answer, connection, server, source, source_of};
use rstest::rstest;
use semaffore_core::{
    CallTimer, Limit, MAX_OBJECT_BYTES, Monotonic, ObjectInfo, PassTrace, Source, SourceError,
    TimedCall, Version,
};

/// An object of `length` bytes with an `ETag`, its length in the header or ended by the close of the connection.
fn object(length: u64, declared: Option<u64>) -> Vec<u8> {
    let header = declared.map_or_else(String::new, |n| format!("Content-Length: {n}\r\n"));
    let mut answer =
        format!("HTTP/1.1 200 X\r\nETag: \"e\"\r\n{header}Connection: close\r\n\r\n").into_bytes();
    answer.resize(
        answer
            .len()
            .saturating_add(usize::try_from(length).unwrap()),
        b'x',
    );
    answer
}

// Go `storekit.ReadBody`: the bound holds by the declared length and by the bytes that come.
#[rstest]
#[case::the_header_names_the_limit(
    object(MAX_OBJECT_BYTES, Some(MAX_OBJECT_BYTES)),
    Ok(MAX_OBJECT_BYTES)
)]
#[case::the_header_names_one_byte_more_and_no_body_follows(
    object(0, Some(MAX_OBJECT_BYTES + 1)), Err(SourceError::TooLarge)
)]
#[case::no_header_a_body_of_the_limit(object(MAX_OBJECT_BYTES, None), Ok(MAX_OBJECT_BYTES))]
#[case::no_header_a_body_of_one_byte_more(object(MAX_OBJECT_BYTES + 1, None), Err(SourceError::TooLarge))]
#[case::the_body_ends_before_its_declared_length(
    object(3, Some(10)),
    Err(SourceError::failed("body"))
)]
// an S3 store always sends one; semaphore takes the object without it
#[case::no_etag(answer(200, "", "{}"), Ok(2))]
#[tokio::test]
async fn an_object_is_read_up_to_the_size_limit_and_no_further(
    #[case] answer: Vec<u8>,
    #[case] want: Result<u64, SourceError>,
) {
    let (endpoint, _requests) = server(vec![answer]).await;
    let got = source(&endpoint, "").await.read("f.json").await;
    assert_eq!(got.map(|o| u64::try_from(o.body.len()).unwrap()), want);
}

// Go `s3store`: the marker is `ETag/size`, the same for a listing and a read, with or without an `ETag`.
#[rstest]
#[tokio::test]
async fn without_an_etag_a_listing_and_a_read_of_the_same_bytes_have_the_same_version() {
    let listing =
        "<ListBucketResult><Contents><Key>f.json</Key><Size>2</Size></Contents></ListBucketResult>";
    let steps = vec![answer(200, "", listing), answer(200, "", "{}")];
    let (endpoint, _requests) = server(steps).await;
    let source = source(&endpoint, "").await;
    let listed = source.list("f.json").await.unwrap();
    let read = source.read("f.json").await.unwrap();
    assert_eq!(
        (listed[0].version.as_str(), read.version.as_str()),
        ("/2", "/2")
    );
}

#[rstest]
#[case::a_first_page_with_a_next_one(
    None,
    "<NextContinuationToken>2</NextContinuationToken>",
    Some("2")
)]
#[case::the_last_page(Some("2"), "", None)]
// or the listing would never end
#[case::a_page_that_names_its_own_token_again(
    Some("2"),
    "<NextContinuationToken>2</NextContinuationToken>",
    None
)]
#[tokio::test]
async fn a_folder_page_gives_its_objects_and_the_token_of_the_next_page(
    #[case] asked: Option<&str>,
    #[case] next: &str,
    #[case] want: Option<&str>,
) {
    let body = format!(
        "<ListBucketResult><Contents><Key>p/a</Key><ETag>\"e\"</ETag><Size>7</Size>\
         <LastModified>2030-01-02T03:04:05.900Z</LastModified></Contents>{next}</ListBucketResult>"
    );
    let (endpoint, _requests) = server(vec![answer(200, "", &body)]).await;
    let store = source(&endpoint, "").await;
    assert!(store.lists_folders());
    let page = store.list_folder("p/", asked).await.unwrap();
    let entry = ObjectInfo {
        key: "p/a".to_owned(),
        version: Version::new("e"),
        size: Some(7),
        // whole seconds (Go `storekit.WholeSecond`)
        modified: UNIX_EPOCH.checked_add(Duration::from_secs(1_893_553_445)),
    };
    assert_eq!((page.entries, page.next.as_deref()), (vec![entry], want));
}

#[rstest]
#[case::refused_at_the_first_page(403, false)]
#[case::refused_at_the_second_page(200, true)]
#[tokio::test]
async fn a_paged_listing_says_whether_a_page_was_answered(
    #[case] first: u16,
    #[case] answered: bool,
) {
    const PAGE: &str = "<ListBucketResult><IsTruncated>true</IsTruncated>\
        <NextContinuationToken>1</NextContinuationToken></ListBucketResult>";
    let steps = vec![answer(first, "", PAGE), answer(403, "", "")];
    let (endpoint, _requests) = server(steps).await;
    let (found, paged) = source(&endpoint, "").await.list_paged("p/").await;
    let refused = SourceError::ListingDenied {
        answer: "status 403".to_owned(),
    };
    assert_eq!((found, paged), (Err(refused), answered));
}

/// `None`: the connection opens and no answer ever comes, within the request timeout.
#[rstest]
#[case::an_answer_that_is_not_a_listing(Some("not a listing"), "service")]
#[case::no_answer_within_the_request_timeout(None, "timeout")]
#[tokio::test]
async fn a_request_without_a_usable_answer_is_a_failure_of_its_kind(
    #[case] body: Option<&str>,
    #[case] want: &'static str,
) {
    let silent = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let (endpoint, settings) = match body {
        Some(body) => (server(vec![answer(200, "", body)]).await.0, ""),
        None => (
            format!("http://{}", silent.local_addr().unwrap()),
            "    timeouts: {request: 200ms}\n    retry: {maxAttempts: 1}\n",
        ),
    };
    let got = source(&endpoint, settings).await.list("p/").await;
    assert_eq!(got, Err(SourceError::failed(want)));
}

// want: gets, requests, retries
#[rstest]
#[case::answered_at_once("", 0, (1, 1, 0))]
#[case::answered_at_the_second_attempt("", 1, (1, 2, 1))]
#[case::the_adaptive_mode_timeouts_and_backoff_of_the_connection(
    "    client: {retryMode: adaptive}\n    requestChecksumCalculation: whenRequired\n    \
     timeouts: {connect: 100s, request: 100s}\n    retry: {maxAttempts: 2, maxBackoff: 1ms}\n",
    1,
    (1, 2, 1)
)]
#[tokio::test]
async fn the_counters_tell_the_retries_of_an_operation_apart(
    #[case] settings: &str,
    #[case] failures: usize,
    #[case] want: (u64, u64, u64),
) {
    let mut steps = vec![answer(500, "", ""); failures];
    steps.push(answer(200, "ETag: \"e\"\r\n", "{}"));
    let (endpoint, _requests) = server(steps).await;
    let store = source(&endpoint, settings).await;
    store.read("f.json").await.unwrap();
    let stats = store.stats();
    assert_eq!((stats.gets(), stats.requests(), stats.retries()), want);
}

#[rstest]
#[case::throttled_with_a_wait("Retry-After: 30\r\n", 1)]
#[case::throttled_without_one("", 0)]
#[case::a_wait_of_zero("Retry-After: 0\r\n", 0)]
#[case::a_date_in_the_past("Retry-After: Fri, 04 Jan 1980 00:00:00 GMT\r\n", 0)]
#[case::an_unreadable_value("Retry-After: soon\r\n", 0)]
#[tokio::test]
async fn the_counters_tell_the_waits_that_were_asked_for(#[case] header: &str, #[case] want: u64) {
    let (endpoint, _requests) = server(vec![answer(503, header, SLOW_DOWN)]).await;
    let store = source(&endpoint, "    retry: {maxAttempts: 1}\n").await;
    assert!(store.read("f.json").await.is_err());
    assert_eq!(store.stats().holds(), want);
}

/// An operation is counted before its first attempt starts, so one that has sent nothing yet must take nothing from the
/// retries: here a read of an empty key, which the SDK refuses before any attempt.
#[tokio::test]
async fn an_operation_with_no_attempt_takes_nothing_from_the_retries() {
    let steps = vec![answer(500, "", ""), answer(200, "ETag: \"e\"\r\n", "{}")];
    let (endpoint, _requests) = server(steps).await;
    let store = source(&endpoint, "").await;
    store.read("f.json").await.unwrap();
    assert!(store.read("").await.is_err());
    let stats = store.stats();
    assert_eq!((stats.gets(), stats.requests(), stats.retries()), (2, 2, 1));
}

const SLOW_DOWN: &str = "<Error><Code>SlowDown</Code></Error>";
const DENIED: &str = "<Error><Code>AccessDenied</Code></Error>";
const NOTHING: &str = "<ListBucketResult><IsTruncated>false</IsTruncated></ListBucketResult>";

/// Whether a request of the pass had succeeded before the look.
#[derive(Clone, Copy)]
enum Pass {
    Unanswered,
    Reached,
}

/// A 404 of a `HeadObject` is followed by a listing of the key, which names a missing bucket, only while no request of
/// the pass has succeeded (semaphore `confirmAbsent`). A key the store does not describe is told as such, so that it is
/// read and counts as no success; a refused listing of a missing key says that the store is to be asked for no more keys
/// (semaphore `probe`).
// calls: heads, lists
#[rstest]
#[case::nothing_answered_yet(&[(404, ""), (200, NOTHING)], Pass::Unanswered, Ok(Vec::new()), (1, 1))]
#[case::a_request_of_the_pass_succeeded(
    &[(404, ""), (200, NOTHING)], Pass::Reached, Ok(Vec::new()), (1, 0)
)]
#[case::a_refused_head_object(
    &[(403, "")], Pass::Unanswered, Err(SourceError::Unseen { down: false }), (1, 0)
)]
#[case::a_missing_key_and_a_refused_listing(
    &[(404, ""), (403, DENIED)], Pass::Unanswered, Err(SourceError::Unseen { down: true }), (1, 1)
)]
#[tokio::test]
async fn a_head_of_a_key_that_is_not_described(
    #[case] steps: &[(u16, &str)],
    #[case] pass: Pass,
    #[case] want: Result<Vec<ObjectInfo>, SourceError>,
    #[case] calls: (u64, u64),
) {
    let steps = steps
        .iter()
        .map(|(status, body)| answer(*status, "", body))
        .collect();
    let (endpoint, _requests) = server(steps).await;
    let store = source(&endpoint, "").await;
    let (found, _) = match pass {
        Pass::Reached => store.head_in_reached("f.yaml").await,
        Pass::Unanswered => store.head("f.yaml").await,
    };
    let stats = store.stats();
    assert_eq!((found, (stats.heads(), stats.lists())), (want, calls));
}

#[rstest]
#[case::no_limit(None)]
#[case::five_a_second(Some(5))]
#[tokio::test]
async fn a_source_names_its_bucket_and_its_request_limit_only(#[case] limit: Option<u32>) {
    let mut store = source("http://127.0.0.1:1", "").await;
    if let Some(limit) = limit {
        store = store.with_limit(Arc::new(Limit::new(limit, Arc::new(Monotonic::start()))));
    }
    assert_eq!(
        (store.request_limit(), format!("{store:?}")),
        (limit, "S3Source { bucket: \"b\", .. }".to_owned()),
    );
}

// the client is built with the library's serialisation of the endpoint, never with the text of the file
#[rstest]
#[case::a_block_scalar_with_its_line_end("127.0.0.1", |at: &str| format!("|\n      http://{at}"))]
#[case::spaces_around_it("127.0.0.1", |at: &str| format!("\" http://{at} \""))]
#[case::one_slash_after_the_scheme("127.0.0.1", |at: &str| format!("http:/{at}"))]
#[case::upper_case_scheme_and_host("localhost", |at: &str| format!("HTTP://{}", at.to_ascii_uppercase()))]
#[tokio::test]
async fn an_endpoint_reaches_the_client_as_the_url_library_read_it(
    #[case] host: &str,
    #[case] written: impl Fn(&str) -> String,
) {
    let (endpoint, requests) = server(vec![answer(200, "ETag: \"e\"\r\n", "{}")]).await;
    let address = endpoint
        .trim_start_matches("http://")
        .replace("127.0.0.1", host);
    let got = source(&written(&address), "").await.read("f.json").await;
    assert!(got.is_ok(), "{got:?}");
    let request = requests.try_recv().unwrap().to_ascii_lowercase();
    assert!(request.starts_with("get /b/f.json"), "{request}");
    assert!(
        request.contains(&format!("\r\nhost: {address}\r\n")),
        "{request}"
    );
}

/// The calls told to the relay's timer, without their durations; its clock moves 5 ms each time it is read.
#[derive(Debug, Default)]
struct Told(
    std::sync::Mutex<Vec<String>>,
    std::sync::Mutex<Vec<Duration>>,
    std::sync::atomic::AtomicU32,
);

impl CallTimer for Told {
    fn now(&self) -> Duration {
        Duration::from_millis(5)
            .saturating_mul(self.2.fetch_add(1, std::sync::atomic::Ordering::SeqCst))
    }

    fn ran(&self, call: &TimedCall<'_>, took: Duration) {
        self.0.lock().unwrap().push(format!("{call:?}"));
        self.1.lock().unwrap().push(took);
    }
}

/// A timer, and the pass that tells it its calls.
fn timed() -> (Arc<Told>, PassTrace) {
    let told = Arc::new(Told::default());
    let pass = PassTrace::default();
    pass.calls().set(Arc::<Told>::clone(&told));
    (told, pass)
}

/// The label of one exchange that the timer is told.
fn exchange(status: Option<u16>, port: impl std::fmt::Display) -> String {
    format!(
        "Http {{ method: \"GET\", status: {status:?}, scheme: \"http\", host: \"127.0.0.1\", port: Some({port}) }}"
    )
}

/// A server that takes the connection and never answers: the exchange that the request timeout ends is timed, with no
/// status.
#[rstest]
#[tokio::test]
async fn an_exchange_that_is_never_answered_is_timed() {
    let silent = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let port = silent.local_addr().unwrap().port();
    let (told, pass) = timed();
    let settings = "    timeouts: {request: 200ms}\n    retry: {maxAttempts: 1}\n";
    let source = source(&format!("http://127.0.0.1:{port}"), settings)
        .await
        .with_pass_trace(pass);
    assert_eq!(
        source.read("f.json").await.err(),
        Some(SourceError::failed("timeout"))
    );
    assert_eq!(*told.0.lock().unwrap(), [exchange(None, port)]);
}

/// Go `otelhttp` on the transport of the S3 client: each HTTP exchange is timed, a retried one too.
#[rstest]
#[tokio::test]
async fn each_http_exchange_is_timed() {
    let steps = vec![answer(500, "", ""), answer(200, "", "{}")];
    let (endpoint, _requests) = server(steps).await;
    let (told, pass) = timed();
    let source = source(&endpoint, "").await.with_pass_trace(pass);
    source.read("f.json").await.unwrap();
    let port = endpoint.rsplit(':').next().unwrap().trim_end_matches('/');
    let want = [500, 200].map(|status| exchange(Some(status), port));
    assert_eq!(*told.0.lock().unwrap(), want);
    // the timer's clock measures, not the clock of the machine
    assert_eq!(*told.1.lock().unwrap(), [Duration::from_millis(5); 2]);
}

/// The labels are those of the request as sent (Go `otelhttp`), not those the settings suggest: with virtual-host
/// addressing the host has the bucket in it.
#[rstest]
#[tokio::test]
async fn the_host_of_a_timed_exchange_is_the_one_of_its_request() {
    let (endpoint, _requests) = server(vec![answer(200, "", "{}")]).await;
    let endpoint = endpoint.replace("127.0.0.1", "localhost");
    let mut settings = connection(&endpoint, STATIC);
    settings.path_style = false;
    // a bucket name of under three characters is always sent in the path
    settings.bucket = Some("flags".to_owned());
    let (told, pass) = timed();
    let source = source_of(&settings).await.with_pass_trace(pass);
    // whether the name of the bucket resolves is of this machine; the exchange is timed either way
    drop(source.read("f.json").await);
    let told = told.0.lock().unwrap().clone();
    assert!(
        !told.is_empty()
            && told
                .iter()
                .all(|call| call.contains("host: \"flags.localhost\"")),
        "{told:?}"
    );
}

/// A read that its caller gives up on (the start bound) is timed too, with no status.
#[rstest]
#[tokio::test]
async fn an_exchange_that_is_given_up_is_timed() {
    let silent = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let port = silent.local_addr().unwrap().port();
    let (told, pass) = timed();
    let source = source(&format!("http://127.0.0.1:{port}"), "")
        .await
        .with_pass_trace(pass);
    // the read is dropped once the server has the request in front of it
    let asked = async {
        let (mut stream, _) = silent.accept().await.unwrap();
        let mut request = Vec::new();
        let mut chunk = [0; 1024];
        while !request.windows(4).any(|w| w == b"\r\n\r\n") {
            let read = tokio::io::AsyncReadExt::read(&mut stream, &mut chunk)
                .await
                .unwrap();
            assert!(read > 0, "the request ended early");
            request.extend_from_slice(&chunk[..read]);
        }
        stream
    };
    tokio::select! {
        answered = source.read("f.json") => panic!("the server answered nothing: {answered:?}"),
        _stream = asked => {}
    }
    assert_eq!(*told.0.lock().unwrap(), [exchange(None, port)]);
}
