//! The circuit breaker of a lookup segment: the rows of semaphore's `TestBreaker` (`resolver/internal/breaker`), and
//! the breaker in front of the store of a segment.

use std::collections::BTreeMap;
use std::sync::Arc;
use std::sync::atomic::Ordering;
use std::time::Duration;

use rstest::rstest;
use semaffore_core::{
    Breaker, BreakerState, BreakerTuning, CallBound, CallOutcome, Class, ConnStates, SegmentSetup,
    Store, TimerWaiter, Trace,
};
use semaffore_rules::SegmentLookup;
use semaffore_rules::SegmentState::{self, Member, NotMember};
use semaffore_testhelpers::{ManualTicker, SwitchStore};

use BreakerState::{Closed, HalfOpen, Open};
use CallOutcome::{Failure, Neutral, Success};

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
    Record(u64, CallOutcome),
    Stale(u64, CallOutcome),
}

type Row = (Step, BreakerState);
use Step::{Allow, Record, Stale};

// The named steps of semaphore's `TestBreaker`, with the state after each.
const FIRST: &[Row] = &[(Allow(0, true), Closed), (Record(0, Failure), Closed)];
const OPENS: &[Row] = &[(Allow(0, true), Closed), (Record(0, Failure), Open)];
const PROBE: Row = (Allow(10_000, true), HalfOpen);

#[rstest]
#[case::closed_counts_consecutive_failures_and_opens_at_the_threshold(&[
                FIRST,
                &[(Allow(1, true), Closed), (Record(1, Success), Closed)],
                FIRST,
                OPENS,
            ])]
#[case::a_neutral_result_neither_counts_nor_resets(&[
                FIRST,
                &[(Allow(0, true), Closed), (Record(0, Neutral), Closed)],
                OPENS,
            ])]
#[case::open_refuses_until_the_cool_down_then_lets_exactly_one_probe_through(&[
                FIRST,
                OPENS,
                &[
                    (Allow(5_000, false), Open),
                    (Allow(9_999, false), Open),
                    PROBE,
                    (Allow(10_000, false), HalfOpen),
                ],
            ])]
#[case::a_successful_probe_closes_the_breaker_and_resets_the_count(&[
                FIRST,
                OPENS,
                &[PROBE, (Record(11_000, Success), Closed)],
                // counted from nothing again: one failure stays closed, the second opens
                FIRST,
                OPENS,
            ])]
#[case::a_failed_probe_reopens_the_breaker_for_a_whole_cool_down(&[
                FIRST,
                OPENS,
                &[
                    PROBE,
                    (Record(12_000, Failure), Open),
                    (Allow(21_000, false), Open),
                    (Allow(22_000, true), HalfOpen),
                ],
            ])]
#[case::a_probe_that_learns_nothing_lets_the_next_call_probe_again(&[
                FIRST,
                OPENS,
                &[
                    PROBE,
                    (Record(11_000, Neutral), HalfOpen),
                    (Allow(11_000, true), HalfOpen),
                ],
            ])]
#[case::a_result_of_an_older_generation_is_not_the_result_of_the_probe(&[
                FIRST,
                OPENS,
                &[
                    PROBE,
                    (Stale(11_000, Success), HalfOpen),
                    (Stale(11_000, Failure), HalfOpen),
                    (Allow(11_000, false), HalfOpen),
                ],
            ])]
#[case::a_result_that_arrives_while_the_breaker_is_open_changes_nothing(&[
                FIRST,
                OPENS,
                &[(Stale(1, Success), Open), (Stale(1, Failure), Open)],
            ])]
fn the_breaker_opens_probes_and_closes_as_semaphores_does(#[case] parts: &[&[Row]]) {
    let ms = Duration::from_millis;
    let breaker = Breaker::new(BreakerTuning::new(Some(2), Some(COOLDOWN)));
    let mut generations: Vec<u64> = Vec::new();
    for (at, (step, state)) in parts.concat().into_iter().enumerate() {
        match step {
            Allow(now, want) => {
                let got = breaker.allow(ms(now));
                assert_eq!(got.is_some(), want, "step {at}");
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
        assert_eq!(breaker.state(), state, "step {at}");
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

/// One evaluation: the store down or not, at this second; the answer for a new id and the calls made so far.
#[derive(Clone, Copy)]
struct Ask(bool, u64, SegmentState, usize);

/// What `ask` wants: a failed or refused lookup is answered by `onError: member`, with the class told of a failure.
fn want_of(Ask(_, _, want, calls): Ask) -> (SegmentState, usize, Option<Class>) {
    (want, calls, (want == Member).then_some(Class::Other))
}

#[rstest]
#[case::opens_after_two_failures_refuses_probes_after_the_cool_down_and_closes(
    Some(BreakerTuning::new(Some(2), Some(COOLDOWN))),
    &[
                Ask(true, 0, Member, 1),
                Ask(true, 0, Member, 2),
                Ask(false, 9, Member, 2),
                Ask(false, 10, NotMember, 3),
                Ask(false, 10, NotMember, 4),]
)]
#[case::a_failed_probe_opens_it_for_another_cool_down(
    Some(BreakerTuning::new(Some(1), Some(COOLDOWN))),
    &[
                Ask(true, 0, Member, 1),
                Ask(true, 10, Member, 2),
                Ask(false, 19, Member, 2),
                Ask(false, 20, NotMember, 3),]
)]
#[case::a_disabled_breaker_sends_every_call(
    None,
    &[
                Ask(true, 0, Member, 1),
                Ask(true, 0, Member, 2),
                Ask(false, 0, NotMember, 3),]
)]
#[tokio::test]
async fn an_open_breaker_answers_by_on_error_without_a_call_until_a_probe_succeeds(
    #[case] tuning: Option<BreakerTuning>,
    #[case] steps: &[Ask],
) {
    let clock = Arc::new(ManualTicker::default());
    let store = Arc::new(SwitchStore::answering());
    let dynamic: Arc<dyn Store> = Arc::<SwitchStore>::clone(&store);
    let setup = SegmentSetup {
        stores: BTreeMap::from([("c".to_owned(), dynamic)]),
        prefixes: BTreeMap::new(),
        clock: Arc::<ManualTicker>::clone(&clock),
        lru: None,
        max_id: 0,
        normalize: semaffore_core::Normalize::None,
        states: ConnStates::default(),
        call: CallBound::new(None, Arc::new(TimerWaiter)).with_breaker(tuning),
    };
    let parsed =
        semaffore_testhelpers::segments_document(&semaffore_testhelpers::segments_file(DOCUMENT))
            .unwrap();
    let segments = setup.build(&parsed.segments);
    let mut now = 0;
    for (at, &step) in steps.iter().enumerate() {
        let Ask(down, at_second, _, _) = step;
        clock.advance(Duration::from_secs(at_second.saturating_sub(now)));
        now = at_second;
        store.down.store(down, Ordering::SeqCst);
        let got = segments.prefetch_traced(&[("s", "bob")], &OFF).await;
        let answer = got.state("s", Some(&serde_json::json!("bob")));
        assert_eq!(
            (
                answer,
                store.calls.load(Ordering::SeqCst),
                got.tally().error_class
            ),
            want_of(step),
            "step {at}"
        );
    }
}

/// semaphore `TestBreaker_Revive`: a revived open breaker probes before its cool-down, once; a failed probe opens it
/// for a whole cool-down again.
// `want`: allowed while open, the state after, and allowed again a second later.
#[rstest]
#[case::not_revived(false, Failure, (false, Open, false))]
#[case::revived_the_probe_fails(true, Failure, (true, Open, false))]
#[case::revived_the_probe_succeeds(true, Success, (true, Closed, true))]
fn a_revived_breaker_probes_at_once_and_once(
    #[case] revive: bool,
    #[case] outcome: CallOutcome,
    #[case] want: (bool, BreakerState, bool),
) {
    let second = Duration::from_secs(1);
    let breaker = Breaker::new(BreakerTuning::new(Some(2), Some(COOLDOWN)));
    for _ in 0..2 {
        let generation = breaker.allow(Duration::ZERO).unwrap();
        breaker.record(generation, Failure, Duration::ZERO);
    }
    if revive {
        breaker.revive();
    }
    let probe = breaker.allow(second);
    if let Some(generation) = probe {
        breaker.record(generation, outcome, second);
    }
    let got = (
        probe.is_some(),
        breaker.state(),
        breaker.allow(second * 2).is_some(),
    );
    assert_eq!(got, want);
}

#[test]
fn a_revived_closed_breaker_stays_closed() {
    let closed = Breaker::new(BreakerTuning::default());
    closed.revive();
    assert_eq!(closed.state(), Closed);
}

/// semaphore `reviveBreaker`: the store opened its lost connection again, so the next lookup asks it, however long the
/// cool-down is. A store that did not reconnect keeps the breaker open.
#[tokio::test]
async fn a_reconnect_of_the_store_lets_the_open_breaker_probe_at_once() {
    let clock = Arc::new(ManualTicker::default());
    let store = Arc::new(SwitchStore::answering());
    let dynamic: Arc<dyn Store> = Arc::<SwitchStore>::clone(&store);
    let setup = SegmentSetup {
        stores: BTreeMap::from([("c".to_owned(), dynamic)]),
        prefixes: BTreeMap::new(),
        clock,
        lru: None,
        max_id: 0,
        normalize: semaffore_core::Normalize::None,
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
