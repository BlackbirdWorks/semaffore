//! The circuit breaker of a lookup segment: the rows of semaphore's `TestBreaker` (`resolver/internal/breaker`), and
//! the breaker in front of the store of a segment.

use std::collections::{BTreeMap, HashSet};
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, AtomicU64, AtomicUsize, Ordering};
use std::time::Duration;

use semaffore_core::poll::{Class, TimerWaiter};
use semaffore_core::segments::{
    Breaker, BreakerState, BreakerTuning, CallBound, Command, ConnStates, Outcome, Reply,
    SegmentSetup, Store, StoreError,
};
use semaffore_core::source::BoxFuture;
use semaffore_core::trace::Trace;
use semaffore_rules::SegmentLookup;
use semaffore_rules::SegmentState::{self, Member, NotMember};
use semaffore_testhelpers::ManualTicker;

use BreakerState::{Closed, HalfOpen, Open};
use Outcome::{Failure, Neutral, Success};

/// No span: the calls of these rows are not traced.
static OFF: Trace = Trace::off();

const COOLDOWN: Duration = Duration::from_secs(10);
/// One lookup segment with no cache, so every evaluation asks.
const DOCUMENT: &str = "segments:\n  - {name: s, connection: c, mode: lookup, onError: member, lru: {enabled: false}}\n";

/// One call to the breaker: an allow (with whether it lets the call through), or a result reported with the generation
/// of the latest allow (`Stale`: of the first one).
#[derive(Clone, Copy)]
enum Step {
    Allow(u64, bool),
    Record(u64, Outcome),
    Stale(u64, Outcome),
}

type Row = (Step, BreakerState, u32);

/// The named steps of semaphore's `TestBreaker`, with the state and the failure count after each.
fn breaker_cases() -> Vec<(&'static str, Vec<Row>)> {
    use Step::{Allow, Record, Stale};
    let first: [Row; 2] = [(Allow(0, true), Closed, 0), (Record(0, Failure), Closed, 1)];
    let opens: [Row; 2] = [(Allow(0, true), Closed, 1), (Record(0, Failure), Open, 2)];
    let probe: Row = (Allow(10_000, true), HalfOpen, 2);
    let after = |parts: &[&[Row]]| parts.concat();
    vec![
        (
            "closed counts consecutive failures and opens at the threshold",
            after(&[
                &first,
                &[(Allow(1, true), Closed, 1), (Record(1, Success), Closed, 0)],
                &first,
                &opens,
            ]),
        ),
        (
            "a neutral result neither counts nor resets",
            after(&[
                &first,
                &[(Allow(0, true), Closed, 1), (Record(0, Neutral), Closed, 1)],
                &opens,
            ]),
        ),
        (
            "open refuses until the cool-down, then lets exactly one probe through",
            after(&[
                &first,
                &opens,
                &[
                    (Allow(5_000, false), Open, 2),
                    (Allow(9_999, false), Open, 2),
                    probe,
                    (Allow(10_000, false), HalfOpen, 2),
                ],
            ]),
        ),
        (
            "a successful probe closes the breaker and resets the count",
            after(&[
                &first,
                &opens,
                &[
                    probe,
                    (Record(11_000, Success), Closed, 0),
                    (Allow(11_000, true), Closed, 0),
                ],
            ]),
        ),
        (
            "a failed probe reopens the breaker for a whole cool-down",
            after(&[
                &first,
                &opens,
                &[
                    probe,
                    (Record(12_000, Failure), Open, 2),
                    (Allow(21_000, false), Open, 2),
                    (Allow(22_000, true), HalfOpen, 2),
                ],
            ]),
        ),
        (
            "a probe that learns nothing lets the next call probe again",
            after(&[
                &first,
                &opens,
                &[
                    probe,
                    (Record(11_000, Neutral), HalfOpen, 2),
                    (Allow(11_000, true), HalfOpen, 2),
                ],
            ]),
        ),
        (
            "a result of an older generation is not the result of the probe",
            after(&[
                &first,
                &opens,
                &[
                    probe,
                    (Stale(11_000, Success), HalfOpen, 2),
                    (Stale(11_000, Failure), HalfOpen, 2),
                    (Allow(11_000, false), HalfOpen, 2),
                ],
            ]),
        ),
        (
            "a result that arrives while the breaker is open changes nothing",
            after(&[
                &first,
                &opens,
                &[(Stale(1, Success), Open, 2), (Stale(1, Failure), Open, 2)],
            ]),
        ),
    ]
}

#[test]
fn the_breaker_opens_probes_and_closes_as_semaphores_does() {
    use Step::{Allow, Record, Stale};
    let ms = Duration::from_millis;
    for (name, steps) in breaker_cases() {
        let breaker = Breaker::new(BreakerTuning::new(Some(2), Some(COOLDOWN)));
        let mut generations: Vec<u64> = Vec::new();
        for (at, (step, state, failures)) in steps.into_iter().enumerate() {
            match step {
                Allow(now, want) => {
                    let got = breaker.allow(ms(now));
                    assert_eq!(got.is_some(), want, "{name}: step {at}");
                    generations.extend(got);
                }
                Record(now, outcome) | Stale(now, outcome) => {
                    let generation = if matches!(step, Stale(..)) {
                        generations.first()
                    } else {
                        generations.last()
                    };
                    let generation = generation.copied().unwrap_or_default();
                    breaker.record(generation, outcome, ms(now));
                }
            }
            assert_eq!(
                (breaker.state(), breaker.failures()),
                (state, failures),
                "{name}: step {at}"
            );
        }
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn of_many_tasks_at_the_half_open_moment_exactly_one_probes() {
    const TASKS: usize = 64;
    for round in 0..50 {
        let breaker = Arc::new(Breaker::new(BreakerTuning::new(Some(1), Some(COOLDOWN))));
        let generation = breaker.allow(Duration::ZERO).unwrap();
        breaker.record(generation, Failure, Duration::ZERO);
        let start = Arc::new(tokio::sync::Barrier::new(TASKS));
        let mut tasks = tokio::task::JoinSet::new();
        for _ in 0..TASKS {
            let (breaker, start) = (
                Arc::<Breaker>::clone(&breaker),
                Arc::<tokio::sync::Barrier>::clone(&start),
            );
            tasks.spawn(async move {
                start.wait().await;
                breaker.allow(COOLDOWN)
            });
        }
        let probes = tasks.join_all().await.into_iter().flatten().count();
        assert_eq!((probes, breaker.state()), (1, HalfOpen), "round {round}");
    }
}

/// A set that holds `alice`, with a switch that makes every call fail, counting the calls.
#[derive(Default)]
struct Switched {
    down: AtomicBool,
    hang: AtomicBool,
    calls: AtomicUsize,
    reconnects: AtomicU64,
}

impl Store for Switched {
    fn reconnects(&self) -> u64 {
        self.reconnects.load(Ordering::SeqCst)
    }

    fn round_trip<'a>(
        &'a self,
        commands: &'a [Command],
    ) -> BoxFuture<'a, Result<Vec<Result<Reply, StoreError>>, StoreError>> {
        self.calls.fetch_add(1, Ordering::SeqCst);
        let replies = commands
            .iter()
            .map(|command| {
                Ok(match command {
                    Command::Members { ids, .. } => {
                        Reply::Flags(ids.iter().map(|id| id == "alice").collect())
                    }
                    Command::Exists { .. } => Reply::Exists(true),
                })
            })
            .collect();
        let down = self.down.load(Ordering::SeqCst);
        let hang = self.hang.load(Ordering::SeqCst);
        Box::pin(async move {
            if hang {
                std::future::pending::<()>().await;
            }
            if down {
                Err(StoreError::Unavailable)
            } else {
                Ok(replies)
            }
        })
    }

    fn members<'a>(
        &'a self,
        _key: &'a str,
    ) -> BoxFuture<'a, Result<Option<HashSet<String>>, StoreError>> {
        Box::pin(async { Ok(None) })
    }

    fn version<'a>(&'a self, _key: &'a str) -> BoxFuture<'a, Result<Option<String>, StoreError>> {
        Box::pin(async { Ok(None) })
    }
}

#[tokio::test]
async fn an_open_breaker_answers_by_on_error_without_a_call_until_a_probe_succeeds() {
    struct Step {
        down: bool,
        at: u64,
        /// The answer for a new id, the calls made so far and the class told of a failure.
        want: (SegmentState, usize, Option<Class>),
    }
    struct Case {
        name: &'static str,
        tuning: Option<BreakerTuning>,
        steps: Vec<Step>,
    }
    let step = |down, at, want, calls| Step {
        down,
        at,
        // a failed or refused lookup is answered by `onError: member`
        want: (want, calls, (want == Member).then_some(Class::Other)),
    };
    let cases = [
        Case {
            name: "opens after two failures, refuses, probes after the cool-down and closes",
            tuning: Some(BreakerTuning::new(Some(2), Some(COOLDOWN))),
            steps: vec![
                step(true, 0, Member, 1),
                step(true, 0, Member, 2),
                step(false, 9, Member, 2),
                step(false, 10, NotMember, 3),
                step(false, 10, NotMember, 4),
            ],
        },
        Case {
            name: "a failed probe opens it for another cool-down",
            tuning: Some(BreakerTuning::new(Some(1), Some(COOLDOWN))),
            steps: vec![
                step(true, 0, Member, 1),
                step(true, 10, Member, 2),
                step(false, 19, Member, 2),
                step(false, 20, NotMember, 3),
            ],
        },
        Case {
            name: "noBreaker sends every call",
            tuning: None,
            steps: vec![
                step(true, 0, Member, 1),
                step(true, 0, Member, 2),
                step(false, 0, NotMember, 3),
            ],
        },
    ];
    for case in cases {
        let clock = Arc::new(ManualTicker::default());
        let store = Arc::new(Switched::default());
        let dynamic: Arc<dyn Store> = Arc::<Switched>::clone(&store);
        let setup = SegmentSetup {
            stores: BTreeMap::from([("c".to_owned(), dynamic)]),
            prefixes: BTreeMap::new(),
            clock: Arc::<ManualTicker>::clone(&clock),
            lru: None,
            max_id: 0,
            normalize: semaffore_core::segments::Normalize::None,
            states: ConnStates::default(),
            call: CallBound::new(None, Arc::new(TimerWaiter)).with_breaker(case.tuning),
        };
        let parsed = semaffore_testhelpers::segments_document(
            &semaffore_testhelpers::segments_file(DOCUMENT),
        )
        .unwrap();
        let segments = setup.build(&parsed.segments);
        let mut now = 0;
        for (at, step) in case.steps.into_iter().enumerate() {
            clock.advance(Duration::from_secs(step.at.saturating_sub(now)));
            now = step.at;
            store.down.store(step.down, Ordering::SeqCst);
            let got = segments.prefetch_traced(&[("s", "bob")], &OFF).await;
            let answer = got.state("s", Some(&serde_json::json!("bob")));
            assert_eq!(
                (
                    answer,
                    store.calls.load(Ordering::SeqCst),
                    got.tally().error_class
                ),
                step.want,
                "{}: step {at}",
                case.name
            );
        }
    }
}

#[tokio::test]
async fn a_probe_that_nobody_waits_for_leaves_the_next_call_to_probe() {
    let clock = Arc::new(ManualTicker::default());
    let store = Arc::new(Switched::default());
    let dynamic: Arc<dyn Store> = Arc::<Switched>::clone(&store);
    let setup = SegmentSetup {
        stores: BTreeMap::from([("c".to_owned(), dynamic)]),
        prefixes: BTreeMap::new(),
        clock: Arc::<ManualTicker>::clone(&clock),
        lru: None,
        max_id: 0,
        normalize: semaffore_core::segments::Normalize::None,
        states: ConnStates::default(),
        call: CallBound::new(None, Arc::new(TimerWaiter))
            .with_breaker(Some(BreakerTuning::new(Some(1), Some(COOLDOWN)))),
    };
    let segments = setup.build(
        &semaffore_testhelpers::segments_document(&semaffore_testhelpers::segments_file(DOCUMENT))
            .unwrap()
            .segments,
    );
    store.down.store(true, Ordering::SeqCst);
    segments.prefetch_traced(&[("s", "bob")], &OFF).await;
    clock.advance(COOLDOWN);
    store.down.store(false, Ordering::SeqCst);
    store.hang.store(true, Ordering::SeqCst);
    tokio::select! {
        biased;
        _ = segments.prefetch_traced(&[("s", "bob")], &OFF) => {}
        () = std::future::ready(()) => {}
    }
    store.hang.store(false, Ordering::SeqCst);
    let got = segments.prefetch_traced(&[("s", "bob")], &OFF).await;
    assert_eq!(
        (
            got.state("s", Some(&serde_json::json!("bob"))),
            store.calls.load(Ordering::SeqCst)
        ),
        (NotMember, 3)
    );
}

/// semaphore `TestBreaker_Revive`: a revived open breaker probes before its cool-down, once; a failed probe opens it
/// for a whole cool-down again.
#[test]
fn a_revived_breaker_probes_at_once_and_once() {
    struct Case {
        name: &'static str,
        revive: bool,
        probe: Outcome,
        /// Allowed while open, the state after, and allowed again a second later.
        want: (bool, BreakerState, bool),
    }
    let case = |name, revive, probe, want| Case {
        name,
        revive,
        probe,
        want,
    };
    let cases = [
        case("not revived", false, Failure, (false, Open, false)),
        case(
            "revived, the probe fails",
            true,
            Failure,
            (true, Open, false),
        ),
        case(
            "revived, the probe succeeds",
            true,
            Success,
            (true, Closed, true),
        ),
    ];
    let second = Duration::from_secs(1);
    for case in cases {
        let breaker = Breaker::new(BreakerTuning::new(Some(2), Some(COOLDOWN)));
        for _ in 0..2 {
            let generation = breaker.allow(Duration::ZERO).unwrap();
            breaker.record(generation, Failure, Duration::ZERO);
        }
        if case.revive {
            breaker.revive();
        }
        let probe = breaker.allow(second);
        if let Some(generation) = probe {
            breaker.record(generation, case.probe, second);
        }
        let got = (
            probe.is_some(),
            breaker.state(),
            breaker.allow(second * 2).is_some(),
        );
        assert_eq!(got, case.want, "{}", case.name);
    }
    let closed = Breaker::new(BreakerTuning::default());
    closed.revive();
    assert_eq!(closed.state(), Closed);
}

/// semaphore `reviveBreaker`: the store opened its lost connection again, so the next lookup asks it, however long the
/// cool-down is. A store that did not reconnect keeps the breaker open.
#[tokio::test]
async fn a_reconnect_of_the_store_lets_the_open_breaker_probe_at_once() {
    let clock = Arc::new(ManualTicker::default());
    let store = Arc::new(Switched::default());
    let dynamic: Arc<dyn Store> = Arc::<Switched>::clone(&store);
    let setup = SegmentSetup {
        stores: BTreeMap::from([("c".to_owned(), dynamic)]),
        prefixes: BTreeMap::new(),
        clock,
        lru: None,
        max_id: 0,
        normalize: semaffore_core::segments::Normalize::None,
        states: ConnStates::default(),
        call: CallBound::new(None, Arc::new(TimerWaiter))
            .with_breaker(Some(BreakerTuning::new(Some(5), Some(COOLDOWN * 30)))),
    };
    let segments = setup.build(
        &semaffore_testhelpers::segments_document(&semaffore_testhelpers::segments_file(DOCUMENT))
            .unwrap()
            .segments,
    );
    let ask = async || {
        let got = segments.prefetch_traced(&[("s", "bob")], &OFF).await;
        (
            got.state("s", Some(&serde_json::json!("bob"))),
            store.calls.load(Ordering::SeqCst),
        )
    };
    store.down.store(true, Ordering::SeqCst);
    for _ in 0..5 {
        ask().await;
    }
    store.down.store(false, Ordering::SeqCst);
    assert_eq!(ask().await, (Member, 5), "no reconnect: still open");
    store.reconnects.fetch_add(1, Ordering::SeqCst);
    assert_eq!(ask().await, (NotMember, 6), "the reconnect: the probe");
}
