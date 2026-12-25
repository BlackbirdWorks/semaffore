//! What the S3 source makes of the answers of a scripted server.
#![cfg(test)]

pub mod common;

use std::sync::Arc;
use std::time::{Duration, UNIX_EPOCH};

use common::{answer, connection, server};
use semaffore_core::calls::{Call, CallTimer};
use semaffore_core::ratelimit::{Limit, Monotonic};
use semaffore_core::source::{MAX_OBJECT_BYTES, ObjectInfo, Source, SourceError, Version};
use semaffore_core::trace::PassTrace;
use semaffore_s3::S3Source;

/// The variable that the static credentials of these rows name; any value: the server checks no signature.
const STATIC: &str = "    credentials:\n      type: static\n      accessKeyId: {fromEnv: ANY}\n      \
    secretAccessKey: {fromEnv: ANY}\n";

async fn source(endpoint: &str, settings: &str) -> S3Source {
    let settings = format!("{settings}{STATIC}");
    let var = |_: &str| Some("any".to_owned());
    S3Source::connect("store", &connection(endpoint, &settings), &var)
        .await
        .unwrap()
}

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
#[tokio::test]
async fn an_object_is_read_up_to_the_size_limit_and_no_further() {
    struct Case {
        name: &'static str,
        answer: Vec<u8>,
        want: Result<u64, SourceError>,
    }
    let over = MAX_OBJECT_BYTES + 1;
    let cases = [
        Case {
            name: "the header names the limit",
            answer: object(MAX_OBJECT_BYTES, Some(MAX_OBJECT_BYTES)),
            want: Ok(MAX_OBJECT_BYTES),
        },
        Case {
            name: "the header names one byte more, and no body follows",
            answer: object(0, Some(over)),
            want: Err(SourceError::TooLarge),
        },
        Case {
            name: "no header, a body of the limit",
            answer: object(MAX_OBJECT_BYTES, None),
            want: Ok(MAX_OBJECT_BYTES),
        },
        Case {
            name: "no header, a body of one byte more",
            answer: object(over, None),
            want: Err(SourceError::TooLarge),
        },
        Case {
            name: "the body ends before its declared length",
            answer: object(3, Some(10)),
            want: Err(SourceError::failed("body")),
        },
        Case {
            // an S3 store always sends one; semaphore takes the object without it
            name: "no ETag",
            answer: answer(200, "", "{}"),
            want: Ok(2),
        },
    ];
    for case in cases {
        let (endpoint, _requests) = server(vec![case.answer]).await;
        let got = source(&endpoint, "").await.read("f.json").await;
        let got = got.map(|o| u64::try_from(o.body.len()).unwrap());
        assert_eq!(got, case.want, "{}", case.name);
    }
}

// Go `s3store`: the marker is `ETag/size`, the same for a listing and a read, with or without an `ETag`.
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

#[tokio::test]
async fn a_folder_page_gives_its_objects_and_the_token_of_the_next_page() {
    struct Case {
        name: &'static str,
        asked: Option<&'static str>,
        next: &'static str,
        want: Option<&'static str>,
    }
    let cases = [
        Case {
            name: "a first page with a next one",
            asked: None,
            next: "<NextContinuationToken>2</NextContinuationToken>",
            want: Some("2"),
        },
        Case {
            name: "the last page",
            asked: Some("2"),
            next: "",
            want: None,
        },
        Case {
            // or the listing would never end
            name: "a page that names its own token again",
            asked: Some("2"),
            next: "<NextContinuationToken>2</NextContinuationToken>",
            want: None,
        },
    ];
    for case in cases {
        let body = format!(
            "<ListBucketResult><Contents><Key>p/a</Key><ETag>\"e\"</ETag><Size>7</Size>\
             <LastModified>2030-01-02T03:04:05.900Z</LastModified></Contents>{}</ListBucketResult>",
            case.next
        );
        let (endpoint, _requests) = server(vec![answer(200, "", &body)]).await;
        let store = source(&endpoint, "").await;
        assert!(store.lists_folders(), "{}", case.name);
        let page = store.list_folder("p/", case.asked).await.unwrap();
        let entry = ObjectInfo {
            key: "p/a".to_owned(),
            version: Version::new("e"),
            size: Some(7),
            // whole seconds (Go `storekit.WholeSecond`)
            modified: Some(UNIX_EPOCH + Duration::from_secs(1_893_553_445)),
        };
        assert_eq!(
            (page.entries, page.next.as_deref()),
            (vec![entry], case.want),
            "{}",
            case.name
        );
    }
}

#[tokio::test]
async fn a_paged_listing_says_whether_a_page_was_answered() {
    struct Case {
        name: &'static str,
        first: u16,
        want: (Result<usize, SourceError>, bool),
    }
    const PAGE: &str = "<ListBucketResult><IsTruncated>true</IsTruncated>\
        <NextContinuationToken>1</NextContinuationToken></ListBucketResult>";
    let cases = [
        Case {
            name: "refused at the first page",
            first: 403,
            want: (Err(SourceError::Denied), false),
        },
        Case {
            name: "refused at the second page",
            first: 200,
            want: (Err(SourceError::Denied), true),
        },
    ];
    for case in cases {
        let steps = vec![answer(case.first, "", PAGE), answer(403, "", "")];
        let (endpoint, _requests) = server(steps).await;
        let (found, paged) = source(&endpoint, "").await.list_paged("p/").await;
        assert_eq!((found.map(|f| f.len()), paged), case.want, "{}", case.name);
    }
}

#[tokio::test]
async fn a_request_without_a_usable_answer_is_a_failure_of_its_kind() {
    struct Case {
        name: &'static str,
        answers: Vec<Vec<u8>>,
        want: SourceError,
    }
    let cases = [
        Case {
            name: "an answer that is not a listing",
            answers: vec![answer(200, "", "not a listing")],
            want: SourceError::failed("service"),
        },
        Case {
            // the input of the row: the connection opens and no answer ever comes
            name: "no answer within the request timeout",
            answers: Vec::new(),
            want: SourceError::failed("timeout"),
        },
    ];
    let silent = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    for case in cases {
        let (endpoint, settings) = if case.answers.is_empty() {
            (
                format!("http://{}", silent.local_addr().unwrap()),
                "    timeouts: {request: 200ms}\n    retry: {maxAttempts: 1}\n",
            )
        } else {
            (server(case.answers).await.0, "")
        };
        let got = source(&endpoint, settings).await.list("p/").await.err();
        assert_eq!(got, Some(case.want), "{}", case.name);
    }
}

#[tokio::test]
async fn the_counters_tell_the_retries_of_an_operation_apart() {
    struct Case {
        name: &'static str,
        settings: &'static str,
        failures: usize,
        // gets, requests, retries
        want: (u64, u64, u64),
    }
    let cases = [
        Case {
            name: "answered at once",
            settings: "",
            failures: 0,
            want: (1, 1, 0),
        },
        Case {
            name: "answered at the second attempt",
            settings: "",
            failures: 1,
            want: (1, 2, 1),
        },
        Case {
            name: "the adaptive mode, timeouts and backoff of the connection",
            settings: "    client: {retryMode: adaptive}\n    requestChecksumCalculation: whenRequired\n    \
                timeouts: {connect: 100s, request: 100s}\n    retry: {maxAttempts: 2, maxBackoff: 1ms}\n",
            failures: 1,
            want: (1, 2, 1),
        },
    ];
    for case in cases {
        let mut steps = vec![answer(500, "", ""); case.failures];
        steps.push(answer(200, "ETag: \"e\"\r\n", "{}"));
        let (endpoint, _requests) = server(steps).await;
        let store = source(&endpoint, case.settings).await;
        store.read("f.json").await.unwrap();
        let stats = store.stats();
        assert_eq!(
            (stats.gets(), stats.requests(), stats.retries()),
            case.want,
            "{}",
            case.name
        );
    }
}

/// A 404 of a `HeadObject` is followed by a listing of the key, which names a missing bucket, only while no request of
/// the pass has succeeded (semaphore `confirmAbsent`).
#[tokio::test]
async fn a_missing_key_is_listed_only_before_the_pass_has_an_answer() {
    struct Case {
        name: &'static str,
        reached: bool,
        // heads, lists
        want: (u64, u64),
    }
    let cases = [
        Case {
            name: "nothing answered yet",
            reached: false,
            want: (1, 1),
        },
        Case {
            name: "a request of the pass succeeded",
            reached: true,
            want: (1, 0),
        },
    ];
    for case in cases {
        let listing = "<ListBucketResult><IsTruncated>false</IsTruncated></ListBucketResult>";
        let steps = vec![answer(404, "", ""), answer(200, "", listing)];
        let (endpoint, _requests) = server(steps).await;
        let store = source(&endpoint, "").await;
        let (found, _) = if case.reached {
            store.head_in_reached("f.yaml").await
        } else {
            store.head("f.yaml").await
        };
        assert_eq!(found, Ok(Vec::new()), "{}", case.name);
        let stats = store.stats();
        assert_eq!((stats.heads(), stats.lists()), case.want, "{}", case.name);
    }
}

/// A key the store does not describe is told as such, so that it is read and counts as no success; a refused listing of
/// a missing key says that the store is to be asked for no more keys (semaphore `probe`, `confirmAbsent`).
#[tokio::test]
async fn a_key_the_store_does_not_describe_is_told_as_unseen() {
    struct Case {
        name: &'static str,
        steps: Vec<(u16, &'static str)>,
        want: SourceError,
    }
    const DENIED: &str = "<Error><Code>AccessDenied</Code></Error>";
    let cases = [
        Case {
            name: "a refused HeadObject",
            steps: vec![(403, "")],
            want: SourceError::Unseen { down: false },
        },
        Case {
            name: "a missing key and a refused listing",
            steps: vec![(404, ""), (403, DENIED)],
            want: SourceError::Unseen { down: true },
        },
    ];
    for case in cases {
        let steps = case
            .steps
            .into_iter()
            .map(|(status, body)| answer(status, "", body))
            .collect();
        let (endpoint, _requests) = server(steps).await;
        let store = source(&endpoint, "").await;
        let (found, _) = store.head("f.yaml").await;
        assert_eq!(found, Err(case.want), "{}", case.name);
    }
}

#[tokio::test]
async fn a_source_names_its_bucket_and_its_request_limit_only() {
    struct Case {
        name: &'static str,
        limit: Option<u32>,
    }
    let cases = [
        Case {
            name: "no limit",
            limit: None,
        },
        Case {
            name: "five a second",
            limit: Some(5),
        },
    ];
    for case in cases {
        let mut store = source("http://127.0.0.1:1", "").await;
        if let Some(limit) = case.limit {
            store = store.with_limit(Arc::new(Limit::new(limit, Arc::new(Monotonic::start()))));
        }
        assert_eq!(
            (store.request_limit(), format!("{store:?}")),
            (case.limit, "S3Source { bucket: \"b\", .. }".to_owned()),
            "{}",
            case.name
        );
    }
}

// the client is built with the library's serialisation of the endpoint, never with the text of the file
#[tokio::test]
async fn an_endpoint_reaches_the_client_as_the_url_library_read_it() {
    type Written = fn(&str) -> String;
    let cases: [(&str, &str, Written); 4] = [
        ("a block scalar with its line end", "127.0.0.1", |at| {
            format!("|\n      http://{at}")
        }),
        ("spaces around it", "127.0.0.1", |at| {
            format!("\" http://{at} \"")
        }),
        ("one slash after the scheme", "127.0.0.1", |at| {
            format!("http:/{at}")
        }),
        ("upper case scheme and host", "localhost", |at| {
            format!("HTTP://{}", at.to_ascii_uppercase())
        }),
    ];
    for (name, host, written) in cases {
        let (endpoint, requests) = server(vec![answer(200, "ETag: \"e\"\r\n", "{}")]).await;
        let address = endpoint
            .trim_start_matches("http://")
            .replace("127.0.0.1", host);
        let got = source(&written(&address), "").await.read("f.json").await;
        assert!(got.is_ok(), "{name}: {got:?}");
        let request = requests.try_recv().unwrap().to_ascii_lowercase();
        assert!(request.starts_with("get /b/f.json"), "{name}: {request}");
        assert!(
            request.contains(&format!("\r\nhost: {address}\r\n")),
            "{name}: {request}"
        );
    }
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

    fn ran(&self, call: &Call<'_>, took: Duration) {
        self.0.lock().unwrap().push(format!("{call:?}"));
        self.1.lock().unwrap().push(took);
    }
}

/// A server that takes the connection and never answers: the exchange that the request timeout ends is timed, with no
/// status.
#[tokio::test]
async fn an_exchange_that_is_never_answered_is_timed() {
    let silent = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let port = silent.local_addr().unwrap().port();
    let told = Arc::new(Told::default());
    let pass = PassTrace::default();
    pass.calls().set(Arc::<Told>::clone(&told));
    let settings = "    timeouts: {request: 200ms}\n    retry: {maxAttempts: 1}\n";
    let source = source(&format!("http://127.0.0.1:{port}"), settings)
        .await
        .with_pass_trace(pass);
    assert_eq!(
        source.read("f.json").await.err(),
        Some(SourceError::failed("timeout"))
    );
    assert_eq!(
        *told.0.lock().unwrap(),
        [format!(
            "Http {{ method: \"GET\", status: None, scheme: \"http\", host: \"127.0.0.1\", port: Some({port}) }}"
        )]
    );
}

/// Go `otelhttp` on the transport of the S3 client: each HTTP exchange is timed, a retried one too.
#[tokio::test]
async fn each_http_exchange_is_timed() {
    let steps = vec![answer(500, "", ""), answer(200, "", "{}")];
    let (endpoint, _requests) = server(steps).await;
    let told = Arc::new(Told::default());
    let pass = PassTrace::default();
    pass.calls().set(Arc::<Told>::clone(&told));
    let source = source(&endpoint, "").await.with_pass_trace(pass);
    source.read("f.json").await.unwrap();
    let port = endpoint.rsplit(':').next().unwrap().trim_end_matches('/');
    let want = [500, 200].map(|status| {
        format!(
            "Http {{ method: \"GET\", status: Some({status}), scheme: \"http\", host: \"127.0.0.1\", port: Some({port}) }}"
        )
    });
    assert_eq!(*told.0.lock().unwrap(), want);
    // the timer's clock measures, not the clock of the machine
    assert_eq!(*told.1.lock().unwrap(), [Duration::from_millis(5); 2]);
}

/// The labels are those of the request as sent (Go `otelhttp`), not those the settings suggest: with virtual-host
/// addressing the host has the bucket in it.
#[tokio::test]
async fn the_host_of_a_timed_exchange_is_the_one_of_its_request() {
    let (endpoint, _requests) = server(vec![answer(200, "", "{}")]).await;
    let endpoint = endpoint.replace("127.0.0.1", "localhost");
    let mut settings = connection(&endpoint, STATIC);
    settings.path_style = false;
    // a bucket name of under three characters is always sent in the path
    settings.bucket = Some("flags".to_owned());
    let var = |_: &str| Some("any".to_owned());
    let told = Arc::new(Told::default());
    let pass = PassTrace::default();
    pass.calls().set(Arc::<Told>::clone(&told));
    let source = S3Source::connect("store", &settings, &var)
        .await
        .unwrap()
        .with_pass_trace(pass);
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
#[tokio::test]
async fn an_exchange_that_is_given_up_is_timed() {
    let silent = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let port = silent.local_addr().unwrap().port();
    let told = Arc::new(Told::default());
    let pass = PassTrace::default();
    pass.calls().set(Arc::<Told>::clone(&told));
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
    assert_eq!(
        *told.0.lock().unwrap(),
        [format!(
            "Http {{ method: \"GET\", status: None, scheme: \"http\", host: \"127.0.0.1\", port: Some({port}) }}"
        )]
    );
}
