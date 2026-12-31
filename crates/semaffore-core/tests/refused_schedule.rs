//! What one object or prefix that the store refuses, or that the relay cannot use, does to the schedule of its place:
//! nothing. The next pass comes after the interval, so the other flag sets of the place follow their changes.

#![cfg(test)]

use std::collections::BTreeMap;
use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering};
use std::sync::{Arc, Mutex, PoisonError};
use std::time::Duration;

use rstest::rstest;
use semaffore_core::{
    Asked, Attr, BoxFuture, CallBound, Component, ConnStates, Elapsed, Loader, LoaderConfig,
    Normalize, Object, ObjectInfo, Places, PollSettings, Polling, Readiness, RefreshError,
    Registry, SegmentSetup, ServerStart, SetSource, Source, SourceError, Span, SpanEnd, Spread,
    Status, SystemTicker, Trace, Tracer, Version, Waiter, run_refreshable,
};
use semaffore_testhelpers::{ManualTicker, ManualWaiter};
use tokio::sync::watch;

const FLAG: &str = "f:\n  variations: {a: 1}\n  defaultRule: {variation: a}\n";
const BEFORE: &str = "name: a\napiKeys: [before]\nflags: [{key: good.yaml}]\n";
const AFTER: &str = "name: a\napiKeys: [after]\nflags: [{key: good.yaml}]\n";
const WITH_FILE: &str = "name: s\npublic: true\nflags: [{key: good.yaml}, {key: bad/f.yaml}]\n";
const WITH_PREFIX: &str = "name: s\npublic: true\nflags: [{key: good.yaml}, {prefix: bad/}]\n";
const WITH_SEGMENTS: &str =
    "name: s\npublic: true\nflags: [{key: good.yaml}]\nsegments: [{key: segs/s.yaml}]\n";
const WITH_SEGMENT_PREFIX: &str =
    "name: s\npublic: true\nflags: [{key: good.yaml}]\nsegments: [{prefix: segs/}]\n";

const WITH_FILE_AND_SEGMENTS: &str = "name: s\npublic: true\nflags: [{key: good.yaml}, {key: bad/f.yaml}]\nsegments: [{key: segs/s.yaml}]\n";
const WITH_PREFIX_AND_SEGMENTS: &str = "name: s\npublic: true\nflags: [{key: good.yaml}, {prefix: bad/}]\nsegments: [{key: segs/s.yaml}]\n";

/// The wait that the throttled read asks for: longer than any backoff of the first pass.
const ASKED: u64 = 600;

fn refused_listing() -> SourceError {
    SourceError::ListingDenied {
        answer: "AccessDenied: Access Denied".to_owned(),
    }
}

fn held_until() -> SourceError {
    SourceError::Waiting {
        until: jiff::Timestamp::UNIX_EPOCH,
    }
}

const AT_THE_INTERVAL: [u64; 4] = [60, 60, 60, 60];
const BACKED_OFF: [u64; 4] = [120, 240, 300, 300];
fn failed() -> SourceError {
    SourceError::failed("service")
}

/// Whether each poll span that ended was an error, in order.
#[derive(Default)]
struct Statuses(Arc<Mutex<Vec<bool>>>);

struct Recorded {
    into: Option<Arc<Mutex<Vec<bool>>>>,
    failed: bool,
}

impl Tracer for Statuses {
    fn trusted_caller(&self) -> bool {
        false
    }

    fn skips(&self, _: &str) -> bool {
        false
    }

    fn server(&self, _: &ServerStart<'_>) -> Box<dyn Span> {
        self.background(Component::FlagSource, "server")
    }

    fn background(&self, _: Component, operation: &str) -> Box<dyn Span> {
        Box::new(Recorded {
            into: (operation == "poll").then(|| Arc::clone(&self.0)),
            failed: false,
        })
    }
}

impl Span for Recorded {
    fn finish(&mut self, _: SpanEnd) {}

    fn trace(&self) -> Trace {
        Trace::off()
    }

    fn set(&mut self, _: &'static str, _: Attr) {}

    fn fail(&mut self, _: &str) {
        self.failed = true;
    }

    fn ok(&mut self) {}
}

impl Drop for Recorded {
    fn drop(&mut self) {
        if let Some(into) = &self.into {
            into.lock()
                .unwrap_or_else(PoisonError::into_inner)
                .push(self.failed);
        }
    }
}

/// What is wrong with one place of the store.
#[derive(Clone)]
enum Broken {
    Read(&'static str, SourceError),
    Text(&'static str, &'static str),
    Listing(&'static str, SourceError),
    /// The first read of this key is throttled with `Retry-After`: the source holds until the lane has waited.
    Throttled(&'static str),
    /// These, in every pass.
    Always(Vec<Self>),
    /// These, from the second pass on: the first loads all.
    Later(Vec<Self>),
}

impl Broken {
    /// What is wrong now.
    fn now(&self, changed: bool) -> &[Self] {
        match self {
            Self::Later(faults) if changed => faults,
            Self::Later(_) => &[],
            Self::Always(faults) => faults,
            one => std::slice::from_ref(one),
        }
    }
}

struct Store {
    broken: Broken,
    of_s: &'static str,
    changed: AtomicBool,
    held: AtomicBool,
    throttled_reads: AtomicUsize,
}

impl Source for Store {
    fn asked_wait(&self) -> Option<Asked> {
        self.held.load(Ordering::SeqCst).then_some(Asked {
            left: Duration::from_secs(ASKED),
            until: jiff::Timestamp::UNIX_EPOCH,
        })
    }

    fn list<'a>(&'a self, prefix: &'a str) -> BoxFuture<'a, Result<Vec<ObjectInfo>, SourceError>> {
        Box::pin(async move {
            let now = self.broken.now(self.changed.load(Ordering::SeqCst));
            for fault in now {
                if let Broken::Listing(at, error) = fault
                    && *at == prefix
                {
                    return Err(error.clone());
                }
            }
            let keys = [
                "sets/a.yaml",
                "sets/s.yaml",
                "good.yaml",
                "bad/f.yaml",
                "segs/s.yaml",
            ];
            let changed = self.changed.load(Ordering::SeqCst);
            let listed = keys.into_iter().filter(|key| key.starts_with(prefix));
            Ok(listed
                .map(|key| ObjectInfo {
                    key: key.to_owned(),
                    version: Version::new(if changed && key == "sets/a.yaml" {
                        "2"
                    } else {
                        "1"
                    }),
                    size: None,
                    modified: None,
                })
                .collect())
        })
    }

    fn read<'a>(&'a self, key: &'a str) -> BoxFuture<'a, Result<Object, SourceError>> {
        Box::pin(async move {
            let changed = self.changed.load(Ordering::SeqCst);
            let mut body = match key {
                "sets/a.yaml" if changed => AFTER,
                "sets/a.yaml" => BEFORE,
                "sets/s.yaml" => self.of_s,
                "segs/s.yaml" => {
                    "apiVersion: semaphore/v1\nkind: Segments\nsegments:\n  - {name: beta, members: [alice]}\n"
                }
                _ => FLAG,
            };
            for fault in self.broken.now(changed) {
                match fault {
                    Broken::Read(at, error) if *at == key => return Err(error.clone()),
                    Broken::Text(at, text) if *at == key => body = text,
                    Broken::Throttled(at)
                        if *at == key
                            && self.throttled_reads.fetch_add(1, Ordering::SeqCst) == 0 =>
                    {
                        self.held.store(true, Ordering::SeqCst);
                        return Err(held_until());
                    }
                    _ => {}
                }
            }
            Ok(Object {
                key: key.to_owned(),
                version: Version::new(if changed && key == "sets/a.yaml" {
                    "2"
                } else {
                    "1"
                }),
                body: body.as_bytes().to_vec(),
                modified: None,
            })
        })
    }
}

/// Keeps the waits the lane asks for. At the first one the key of the healthy flag set is replaced, at the second one
/// it says what the relay answers, and at the fourth it stops the loop.
struct Waits {
    store: Arc<Store>,
    registry: Arc<Registry>,
    status: Arc<Status>,
    seen: Mutex<Seen>,
    stop: watch::Sender<bool>,
}

impl Waiter for Waits {
    fn wait(&self, delay: Duration) -> BoxFuture<'_, ()> {
        let mut seen = self.seen.lock().unwrap_or_else(PoisonError::into_inner);
        seen.0.push(delay.as_secs());
        let at = seen.0.len();
        if at == 1 {
            self.store.changed.store(true, Ordering::SeqCst);
        }
        if at == 2 {
            let now = self.registry.load();
            seen.1 = Some((
                now.resolve("before").is_some(),
                now.resolve("after").is_some(),
                self.status.readiness(),
            ));
        }
        drop(seen);
        // the wait is over when the lane has waited it
        self.store.held.store(false, Ordering::SeqCst);
        Box::pin(async move {
            if at >= 4 {
                self.stop.send_replace(true);
                std::future::pending::<()>().await;
            }
        })
    }
}

/// The waits of the lane, and after one interval: whether the removed key and the new one answer, and the readiness.
type Seen = (Vec<u64>, Option<(bool, bool, Readiness)>);

async fn polled(of_s: &'static str, broken: Broken) -> Seen {
    let statuses = Statuses::default();
    polled_asked(of_s, broken, &statuses, None).await.0
}

/// [`polled`], with the status of each poll span told and, of `places`, a check asked before the first pass.
async fn polled_asked(
    of_s: &'static str,
    broken: Broken,
    statuses: &Statuses,
    places: Option<Arc<Places>>,
) -> (Seen, Result<(), RefreshError>) {
    let (waits, checked) = run(of_s, broken, statuses, places).await;
    let seen = waits.seen.lock().unwrap_or_else(PoisonError::into_inner);
    (seen.clone(), checked)
}

/// The lane until it stops, and what it left.
async fn run(
    of_s: &'static str,
    broken: Broken,
    statuses: &Statuses,
    places: Option<Arc<Places>>,
) -> (Arc<Waits>, Result<(), RefreshError>) {
    let config = LoaderConfig {
        unusable: BTreeMap::default(),
        set_sources: vec![SetSource {
            connection: "flags".to_owned(),
            prefix: "sets/".to_owned(),
        }],
        default_set: None,
    };
    let store = Arc::new(Store {
        broken,
        of_s,
        changed: AtomicBool::new(false),
        held: AtomicBool::new(false),
        throttled_reads: AtomicUsize::new(0),
    });
    let source: Arc<dyn Source> = Arc::<Store>::clone(&store);
    let registry = Arc::new(Registry::default());
    let status = Arc::new(Status::new());
    let loader = Loader::new(
        config,
        BTreeMap::from([("flags".to_owned(), source)]),
        Arc::clone(&registry),
        Arc::clone(&status),
    )
    .with_segments(SegmentSetup {
        states: ConnStates::default(),
        call: CallBound::default(),
        stores: BTreeMap::new(),
        prefixes: BTreeMap::new(),
        clock: Arc::new(SystemTicker::start()),
        lru: None,
        max_id: 0,
        normalize: Normalize::None,
    })
    .with_tracer(Arc::new(Statuses(Arc::clone(&statuses.0))));
    let (stop, stopped) = watch::channel(false);
    let waits = Arc::new(Waits {
        store,
        registry,
        status,
        seen: Mutex::default(),
        stop,
    });
    let waiter: Arc<dyn Waiter> = Arc::<Waits>::clone(&waits);
    let polling = Polling {
        loader,
        settings: PollSettings {
            jitter: 0.0,
            ..PollSettings::default()
        },
        waiter,
        spread: Spread::new(1),
        stop: stopped,
    };
    let lane = Box::pin(run_refreshable(polling, places.clone()));
    let ask = async {
        match &places {
            Some(places) => places.refresh_for(&[], None).await,
            None => Ok(()),
        }
    };
    let (checked, ()) = tokio::join!(biased; ask, lane);
    (waits, checked)
}

#[rstest]
#[case::refused_flag_file(WITH_FILE, Broken::Read("bad/f.yaml", SourceError::Denied))]
#[case::oversized_flag_file(WITH_FILE, Broken::Read("bad/f.yaml", SourceError::TooLarge))]
#[case::flag_file_key_not_allowed(WITH_FILE, Broken::Read("bad/f.yaml", SourceError::BadKey))]
#[case::invalid_flag_file(WITH_FILE, Broken::Text("bad/f.yaml", "["))]
#[case::refused_set_file(WITH_FILE, Broken::Read("sets/s.yaml", SourceError::Denied))]
#[case::oversized_set_file(WITH_FILE, Broken::Read("sets/s.yaml", SourceError::TooLarge))]
#[case::set_file_key_not_allowed(WITH_FILE, Broken::Read("sets/s.yaml", SourceError::BadKey))]
#[case::invalid_set_file(WITH_FILE, Broken::Text("sets/s.yaml", "["))]
#[case::refused_segments_file(WITH_SEGMENTS, Broken::Read("segs/s.yaml", SourceError::Denied))]
#[case::oversized_segments_file(WITH_SEGMENTS, Broken::Read("segs/s.yaml", SourceError::TooLarge))]
#[case::invalid_segments_file(WITH_SEGMENTS, Broken::Text("segs/s.yaml", "["))]
#[case::refused_flag_prefix(WITH_PREFIX, Broken::Listing("bad/", SourceError::Denied))]
#[case::refused_flag_key_listing(WITH_FILE, Broken::Listing("bad/f.yaml", SourceError::Denied))]
#[case::refused_segments_prefix(WITH_SEGMENT_PREFIX, Broken::Listing("segs/", SourceError::Denied))]
#[case::refused_segments_key_listing(
    WITH_SEGMENTS,
    Broken::Listing("segs/s.yaml", SourceError::Denied)
)]
#[case::refused_flag_prefix_with_words(WITH_PREFIX, Broken::Listing("bad/", refused_listing()))]
#[case::refused_flag_key_listing_with_words(
    WITH_FILE,
    Broken::Listing("bad/f.yaml", refused_listing())
)]
#[case::refused_segments_prefix_with_words(
    WITH_SEGMENT_PREFIX,
    Broken::Listing("segs/", refused_listing())
)]
#[case::refused_segments_key_listing_with_words(
    WITH_SEGMENTS,
    Broken::Listing("segs/s.yaml", refused_listing())
)]
#[tokio::test]
async fn the_other_flag_sets_follow_at_the_interval(
    #[case] of_s: &'static str,
    #[case] broken: Broken,
) {
    let (waits, keys) = polled(of_s, broken).await;
    assert_eq!(
        (waits.as_slice(), keys),
        (
            &AT_THE_INTERVAL[..],
            Some((false, true, Readiness::Ready("degraded")))
        )
    );
}

#[rstest]
#[case::failing_flag_file(WITH_FILE, Broken::Read("bad/f.yaml", SourceError::failed("service")))]
#[case::failing_flag_prefix(WITH_PREFIX, Broken::Listing("bad/", SourceError::failed("service")))]
#[case::refused_source_listing(WITH_FILE, Broken::Listing("sets/", SourceError::Denied))]
#[tokio::test]
async fn a_store_that_fails_is_polled_less_often(
    #[case] of_s: &'static str,
    #[case] broken: Broken,
) {
    let (waits, _) = polled(of_s, broken).await;
    assert_eq!(waits.as_slice(), &BACKED_OFF[..]);
}

/// A read that fails in a pass that also has a refusal delays the next pass: each refusal is taken off once.
#[rstest]
#[case::a_refused_object(
    WITH_FILE,
    vec![Broken::Read("bad/f.yaml", SourceError::Denied), Broken::Read("sets/a.yaml", failed())]
)]
#[case::a_cut_listing_of_a_key_that_reads(
    WITH_FILE,
    vec![Broken::Listing("bad/f.yaml", SourceError::Throttled), Broken::Read("sets/a.yaml", failed())]
)]
#[case::a_cut_listing_of_a_segments_key_that_reads(
    WITH_SEGMENTS,
    vec![Broken::Listing("segs/s.yaml", SourceError::Throttled), Broken::Read("sets/a.yaml", failed())]
)]
#[case::a_refused_listing_of_a_key_that_fails(
    WITH_FILE,
    vec![Broken::Listing("bad/f.yaml", SourceError::Denied), Broken::Read("bad/f.yaml", failed())]
)]
#[case::a_refused_listing_of_a_segments_key_that_fails(
    WITH_SEGMENTS,
    vec![Broken::Listing("segs/s.yaml", SourceError::Denied), Broken::Read("segs/s.yaml", failed())]
)]
#[case::a_refused_listing_of_a_key_that_is_held(
    WITH_FILE,
    vec![Broken::Listing("bad/f.yaml", refused_listing()), Broken::Read("bad/f.yaml", held_until())]
)]
#[tokio::test]
async fn a_failed_read_beside_a_refusal_delays_the_next_pass(
    #[case] of_s: &'static str,
    #[case] faults: Vec<Broken>,
) {
    let (waits, _) = polled(of_s, Broken::Later(faults)).await;
    assert_eq!(waits.as_slice(), &[60, 120, 240, 300]);
}

/// A refused or invalid file is a problem of its flag set and not of the pass (semaphore `troubleOf`): the poll span
/// ends without an error and a check that was asked for succeeds. A store that fails does neither.
#[rstest]
#[case::refused_file(Broken::Read("bad/f.yaml", SourceError::Denied), false)]
#[case::invalid_file(Broken::Text("bad/f.yaml", "["), false)]
#[case::failing_read(Broken::Read("bad/f.yaml", failed()), true)]
#[tokio::test]
async fn a_refused_file_fails_neither_the_poll_span_nor_a_check(
    #[case] broken: Broken,
    #[case] fails: bool,
) {
    let statuses = Statuses::default();
    let clock: Arc<dyn Elapsed> = Arc::new(ManualTicker::default());
    let idle: Arc<dyn Waiter> = Arc::new(ManualWaiter::new());
    let places = Arc::new(Places::new(1, Duration::ZERO, &clock, &idle));
    let (_, checked) = polled_asked(WITH_FILE, broken, &statuses, Some(places)).await;
    let spans = statuses
        .0
        .lock()
        .unwrap_or_else(PoisonError::into_inner)
        .clone();
    assert_eq!((spans.first(), checked.is_err()), (Some(&fails), fails));
}

/// One pass holds a refused object, a read that the store throttles with `Retry-After`, and a healthy file: the next
/// pass comes at the end of the asked wait, serves the change of the healthy file and reads the throttled one again.
/// The refusal delays no pass after that.
#[rstest]
#[case::a_refused_object(
    WITH_FILE_AND_SEGMENTS,
    Broken::Read("bad/f.yaml", SourceError::Denied),
    false
)]
#[case::a_refused_listing(
    WITH_PREFIX_AND_SEGMENTS,
    Broken::Listing("bad/", refused_listing()),
    true
)]
#[tokio::test]
async fn a_refusal_and_an_asked_wait_in_one_pass(
    #[case] of_s: &'static str,
    #[case] refused: Broken,
    #[case] tells_the_code: bool,
) {
    let faults = Broken::Always(vec![refused, Broken::Throttled("segs/s.yaml")]);
    let (lane, _) = run(of_s, faults, &Statuses::default(), None).await;
    let (waits, keys) = lane
        .seen
        .lock()
        .unwrap_or_else(PoisonError::into_inner)
        .clone();
    let told = lane
        .status
        .report()
        .sources
        .first()
        .and_then(|source| source.last_error.clone())
        .is_some_and(|error| error.contains("AccessDenied: Access Denied"));
    assert_eq!(
        (
            waits.as_slice(),
            keys,
            lane.store.throttled_reads.load(Ordering::SeqCst),
            told
        ),
        (
            &[ASKED, 60, 60, 60][..],
            Some((false, true, Readiness::Ready("degraded"))),
            2,
            tells_the_code
        )
    );
}
