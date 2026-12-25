//! A bulk over several keyless flag sets with segments of their own waits for their stores at once, and the failure of
//! one store is that set's alone.

use std::collections::{BTreeMap, BTreeSet, HashSet};
use std::sync::Arc;
use std::sync::atomic::{AtomicU64, AtomicUsize, Ordering};
use std::time::Duration;

use semaffore_config::{Layout, MissingKey, SegmentOnError};
use semaffore_core::evaluation::{evaluate_many_in, evaluate_one_in};
use semaffore_core::poll::Waiter;
use semaffore_core::segments::{
    BreakerTuning, CallBound, Command, ConnStates, FileId, LookupSpec, Normalize, Reply,
    SegmentSetup, Segments, Store, StoreError, Ticker, default_key,
};
use semaffore_core::source::BoxFuture;
use semaffore_core::state::{FlagSetState, SegmentsHandle, Snapshot};
use semaffore_core::trace::Child;
use semaffore_eval::{Clock, Context, Queries};
use semaffore_testhelpers::{ManualTicker, ManualWaiter, MemoryStore};
use tokio::sync::{Barrier, Semaphore};

const SETS: [&str; 3] = ["a", "b", "c"];

struct Fixed;

impl Clock for Fixed {
    fn now(&self) -> jiff::Timestamp {
        jiff::Timestamp::UNIX_EPOCH
    }
}

/// A store that answers only once every store of the bulk has been asked, and then may fail.
struct Meet {
    members: MemoryStore,
    all: Arc<Barrier>,
    fails: bool,
}

impl Store for Meet {
    fn round_trip<'a>(
        &'a self,
        commands: &'a [Command],
    ) -> BoxFuture<'a, Result<Vec<Result<Reply, StoreError>>, StoreError>> {
        Box::pin(async move {
            self.all.wait().await;
            if self.fails {
                return Err(StoreError::Unavailable);
            }
            self.members.round_trip(commands).await
        })
    }

    fn members<'a>(
        &'a self,
        key: &'a str,
    ) -> BoxFuture<'a, Result<Option<HashSet<String>>, StoreError>> {
        self.members.members(key)
    }

    fn version<'a>(&'a self, key: &'a str) -> BoxFuture<'a, Result<Option<String>, StoreError>> {
        self.members.version(key)
    }
}

/// A keyless flag set whose flag `f-<name>` asks its own segment, of which `alice` is a member.
fn set(name: &str, all: &Arc<Barrier>, fails: bool) -> FlagSetState {
    let store = Meet {
        members: MemoryStore::new(),
        all: Arc::clone(all),
        fails,
    };
    let key = default_key("", &format!("s-{name}"), Layout::Set);
    store.members.put_set(&key, &["alice"]);
    set_over(name, Arc::new(store), CallBound::default())
}

/// The flag set `name` whose segment `s-<name>` is looked up in `store`.
fn set_over(name: &str, store: Arc<dyn Store>, call: CallBound) -> FlagSetState {
    let segment = format!("s-{name}");
    let key = default_key("", &segment, Layout::Set);
    let mut segments = Segments::new(Arc::new(ManualTicker::default()), 0);
    segments.set_call_bound(call);
    segments.add_store("v", store);
    segments.add_lookup(
        &segment,
        LookupSpec {
            connection: "v".to_owned(),
            layout: Layout::Set,
            key,
            missing: MissingKey::NotMember,
            on_error: SegmentOnError::NotMember,
            normalize: Normalize::None,
            ttl: Duration::from_secs(30),
            negative_ttl: Duration::from_secs(5),
            max_entries: 10,
            shards: 1,
            hold: false,
            meta_key: None,
            version_key: None,
            interval: semaffore_core::segments::DEFAULT_VERSION_INTERVAL,
        },
    );
    asking(
        name,
        &format!("targetingKey in segment(\"{segment}\")"),
        segments,
    )
}

/// A keyless flag set whose flag `f-<name>` is on for `query`.
fn asking(name: &str, query: &str, segments: Segments) -> FlagSetState {
    let yaml = format!(
        "f-{name}:\n  variations: {{on: true, off: false}}\n  targeting:\n    - {{query: '{query}', variation: on}}\n  defaultRule: {{variation: off}}"
    );
    let flags = semaffore_testhelpers::flags(&yaml).map_or_default(|flags| flags.0);
    let queries = Queries::for_flags(flags.values());
    let terms: BTreeMap<_, _> = flags
        .iter()
        .map(|(key, flag)| (key.clone(), queries.segment_terms(flag)))
        .collect();
    semaffore_testhelpers::flag_set(
        name.to_owned(),
        Vec::new(),
        (flags, queries),
        "1".to_owned(),
        Arc::new(AtomicU64::new(0)),
    )
    .with_segments(terms, Some(SegmentsHandle(Arc::new(segments))))
}

#[tokio::test(start_paused = true)]
async fn the_lookups_of_several_keyless_sets_are_waited_for_at_once() {
    struct Case {
        name: &'static str,
        failing: &'static str,
        wanted: &'static [&'static str],
        want: &'static str,
    }
    let cases = [
        Case {
            name: "every flag",
            failing: "",
            wanted: &[],
            want: "f-a=on f-b=on f-c=on",
        },
        Case {
            name: "a flag list",
            failing: "",
            wanted: &["f-a", "f-b", "f-c"],
            want: "f-a=on f-b=on f-c=on",
        },
        Case {
            name: "one store fails",
            failing: "b",
            wanted: &[],
            want: "f-a=on f-b=off f-c=on",
        },
    ];
    for case in cases {
        let all = Arc::new(Barrier::new(SETS.len()));
        let sets = SETS.map(|name| set(name, &all, name == case.failing));
        let public = Snapshot::new(sets.into()).public().unwrap();
        let wanted: BTreeSet<String> = case.wanted.iter().map(|&key| key.to_owned()).collect();
        let context = Context {
            key: "alice".to_owned(),
            ..Context::default()
        };
        let mut span = Child::default();
        let answers = evaluate_many_in(&public, &wanted, &context, &Fixed, &mut span).await;
        let got: Vec<String> = answers
            .iter()
            .map(|(flag, outcome)| format!("{flag}={}", outcome.variation))
            .collect();
        assert_eq!(got.join(" "), case.want, "{}", case.name);
    }
}

/// The public set of one keyless set shares its flags, that of several has one entry for each flag: either way the flag
/// is answered from the segments of the set it comes from, alone and in a bulk.
#[tokio::test]
async fn a_flag_of_the_public_set_asks_the_segments_of_its_own_set() {
    for names in [&SETS[..1], &SETS[..]] {
        let sets: Vec<FlagSetState> = names
            .iter()
            .map(|name| {
                let store = MemoryStore::new();
                let key = default_key("", &format!("s-{name}"), Layout::Set);
                store.put_set(&key, &["alice"]);
                set_over(name, Arc::new(store), CallBound::default())
            })
            .collect();
        let public = Snapshot::new(sets).public().unwrap();
        let context = Context {
            key: "alice".to_owned(),
            ..Context::default()
        };
        let mut span = Child::default();
        for name in names {
            let flag = format!("f-{name}");
            let one = evaluate_one_in(&public, &flag, &context, &Fixed, &mut span).await;
            assert_eq!(one.unwrap().variation, "on", "{flag} of {}", names.len());
            assert!(public.segments_of(&flag).is_some(), "{flag}");
        }
        let all = evaluate_many_in(&public, &BTreeSet::new(), &context, &Fixed, &mut span).await;
        assert_eq!(all.len(), names.len());
        assert!(all.iter().all(|(_, outcome)| outcome.variation == "on"));
    }
}

/// A store whose answer to each call waits until the test lets it go; a call it has taken is told on `asked`.
struct Gate {
    members: MemoryStore,
    asked: Arc<Semaphore>,
    release: Arc<Semaphore>,
}

impl Store for Gate {
    fn round_trip<'a>(
        &'a self,
        commands: &'a [Command],
    ) -> BoxFuture<'a, Result<Vec<Result<Reply, StoreError>>, StoreError>> {
        Box::pin(async move {
            self.asked.add_permits(1);
            let _go = self.release.acquire().await;
            self.members.round_trip(commands).await
        })
    }

    fn members<'a>(
        &'a self,
        key: &'a str,
    ) -> BoxFuture<'a, Result<Option<HashSet<String>>, StoreError>> {
        self.members.members(key)
    }

    fn version<'a>(&'a self, key: &'a str) -> BoxFuture<'a, Result<Option<String>, StoreError>> {
        self.members.version(key)
    }
}

/// The bulk answers once the slow store does or the call bound passes (then by its `onError`, `notMember`), and the
/// other sets, whose stores are asked while it waits, answer as they would alone.
#[tokio::test(start_paused = true)]
async fn a_slow_store_of_one_set_leaves_the_answers_of_the_others() {
    struct Case {
        name: &'static str,
        released: bool,
        want: &'static str,
    }
    let cases = [
        Case {
            name: "the slow store answers",
            released: true,
            want: "f-a=on f-b=on f-c=on",
        },
        Case {
            name: "the call bound passes first",
            released: false,
            want: "f-a=on f-b=off f-c=on",
        },
    ];
    for case in cases {
        let asked = Arc::new(Semaphore::new(0));
        let release = Arc::new(Semaphore::new(0));
        let bound = Arc::new(ManualWaiter::new());
        let open = Arc::new(Semaphore::new(Semaphore::MAX_PERMITS));
        // the stores of the others answer at once
        let sets = SETS.map(|name| {
            let go = if name == "b" { &release } else { &open };
            let gate = Gate {
                members: MemoryStore::new(),
                asked: Arc::clone(&asked),
                release: Arc::clone(go),
            };
            gate.members.put_set(
                &default_key("", &format!("s-{name}"), Layout::Set),
                &["alice"],
            );
            let waiter: Arc<dyn Waiter> = Arc::<ManualWaiter>::clone(&bound);
            let call = CallBound::new(None, waiter);
            set_over(name, Arc::new(gate), call)
        });
        let public = Snapshot::new(sets.into()).public().unwrap();
        let wanted = BTreeSet::new();
        let context = Context {
            key: "alice".to_owned(),
            ..Context::default()
        };
        let mut span = Child::default();
        let bulk = evaluate_many_in(&public, &wanted, &context, &Fixed, &mut span);
        let control = async {
            // under the paused clock this bound passes only when nothing else can run
            // the permits are not kept: only that all three calls arrived matters
            let all = tokio::time::timeout(Duration::from_secs(60), asked.acquire_many(3))
                .await
                .is_ok_and(|permits| permits.is_ok());
            assert!(all, "{}: a store was not asked", case.name);
            if case.released {
                release.add_permits(1);
            } else {
                // the calls of `a` and `c` are over, so the one wait left is that of `b`
                bound.tick();
            }
        };
        let (answers, ()) = tokio::join!(bulk, control);
        let got: Vec<String> = answers
            .iter()
            .map(|(flag, outcome)| format!("{flag}={}", outcome.variation))
            .collect();
        assert_eq!(got.join(" "), case.want, "{}", case.name);
    }
}

/// The stores of the half-open row: the first call fails, every later one lets the other tasks run before it answers.
struct Once {
    members: MemoryStore,
    calls: AtomicUsize,
}

impl Store for Once {
    fn round_trip<'a>(
        &'a self,
        commands: &'a [Command],
    ) -> BoxFuture<'a, Result<Vec<Result<Reply, StoreError>>, StoreError>> {
        Box::pin(async move {
            if self.calls.fetch_add(1, Ordering::SeqCst) == 0 {
                return Err(StoreError::Unavailable);
            }
            tokio::task::yield_now().await;
            self.members.round_trip(commands).await
        })
    }

    fn members<'a>(
        &'a self,
        key: &'a str,
    ) -> BoxFuture<'a, Result<Option<HashSet<String>>, StoreError>> {
        self.members.members(key)
    }

    fn version<'a>(&'a self, key: &'a str) -> BoxFuture<'a, Result<Option<String>, StoreError>> {
        self.members.version(key)
    }
}

/// Sets that list one segments file share its lookup segment and its breaker. They are asked one after another, as
/// semaphore does, so the probe of a half-open breaker has closed it before the next set asks.
#[tokio::test]
async fn sets_that_share_a_lookup_segment_wait_for_its_probe() {
    let store = Arc::new(Once {
        members: MemoryStore::new(),
        calls: AtomicUsize::new(0),
    });
    let key = default_key("", "x", Layout::Set);
    store.members.put_set(&key, &["alice", "alice@example.com"]);
    let ticker = Arc::new(ManualTicker::default());
    let shared: Arc<dyn Store> = Arc::<Once>::clone(&store);
    let clock: Arc<dyn Ticker> = Arc::<ManualTicker>::clone(&ticker);
    let setup = SegmentSetup {
        states: ConnStates::default(),
        call: CallBound::default().with_breaker(Some(BreakerTuning::new(
            Some(1),
            Some(Duration::from_secs(1)),
        ))),
        stores: BTreeMap::from([("v".to_owned(), shared)]),
        prefixes: BTreeMap::new(),
        clock,
        lru: None,
        max_id: 0,
        normalize: Normalize::None,
    };
    let body = semaffore_testhelpers::segments_file(
        "segments:\n  - {name: x, connection: v, mode: lookup, onError: notMember}\n",
    );
    let file = Arc::new(semaffore_testhelpers::segments_document(&body).unwrap());
    let read = [(
        FileId::new("files", "x.yaml", body.as_bytes()),
        Arc::clone(&file),
    )];
    let sets = [("a", "targetingKey"), ("b", "email")].map(|(name, attribute)| {
        let segments = setup.build(&file.segments).checked_by_object(&setup, &read);
        asking(name, &format!("{attribute} in segment(\"x\")"), segments)
    });
    let public = Snapshot::new(sets.into()).public().unwrap();
    let context = Context {
        key: "alice".to_owned(),
        attributes: std::iter::once(("email".to_owned(), "alice@example.com".into())).collect(),
        ..Context::default()
    };
    let mut got = Vec::new();
    // the first bulk opens the breaker with its first call; the second is after the cool-down
    for _ in 0..2 {
        let mut span = Child::default();
        let answers =
            evaluate_many_in(&public, &BTreeSet::new(), &context, &Fixed, &mut span).await;
        let line: Vec<String> = answers
            .iter()
            .map(|(flag, outcome)| format!("{flag}={}", outcome.variation))
            .collect();
        got.push(line.join(" "));
        ticker.advance(Duration::from_secs(2));
    }
    assert_eq!(got, ["f-a=off f-b=off", "f-a=on f-b=on"]);
}
