//! The decisions of the recovery of a lost connection, driven by scripted functions: no client, socket or clock.

#![cfg(test)]

use parking_lot::Mutex;
use std::collections::VecDeque;
use std::ops::Range;
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering};
use std::task::Poll;
use std::time::Duration;

use futures_util::FutureExt as _;
use futures_util::future::Shared;
use rstest::rstest;
use semaffore_breaker::{
    Breaker, BreakerTuning, CallOutcome, Claim, Lifeline, Looked, Note, Pending, Probed,
    REVIVE_GAP, Recovery, Told, Wire,
};
use tokio::sync::oneshot;

const LOST: Told = Told {
    lost: true,
    no_primary: false,
    replied: false,
};
const NO_PRIMARY: Told = Told {
    lost: false,
    no_primary: true,
    replied: true,
};
const FINE: Told = Told {
    lost: false,
    no_primary: false,
    replied: true,
};
const OTHER_FAILURE: Told = Told {
    lost: false,
    no_primary: false,
    replied: false,
};

/// The unit knows a node by a number and asks it with whatever it is handed: here the key of a lookup.
type Key = &'static str;

fn claims(recovery: &Arc<Recovery<Key>>, call: Told, cluster: bool) -> Option<Claim<Key>> {
    recovery.claim(call, cluster, true)
}

/// When the calls, in order, start the reconnect: the index of the one that does.
#[rstest]
#[case::one_unanswered_on_a_cluster(true, true, &[LOST], Some(0))]
#[case::two_unanswered_on_one_server(false, true, &[LOST, LOST], Some(1))]
#[case::an_answer_between_them_starts_again(false, true, &[LOST, FINE, LOST], None)]
#[case::another_failure_between_them_says_nothing(false, true, &[LOST, OTHER_FAILURE, LOST], Some(2))]
#[case::a_slot_without_primary_at_once(false, true, &[NO_PRIMARY], Some(0))]
#[case::an_answer(true, true, &[FINE], None)]
#[case::no_reconnect_before_the_connection_was_made(true, false, &[LOST], None)]
fn claim(
    #[case] cluster: bool,
    #[case] up: bool,
    #[case] calls: &[Told],
    #[case] at: Option<usize>,
) {
    let recovery = Arc::<Recovery<Key>>::default();
    let started = calls
        .iter()
        .position(|call| recovery.claim(*call, cluster, up).is_some());
    assert_eq!(started, at);
}

/// A failure that arrives after the last round began and before the claim is given back keeps the claim.
#[rstest]
#[case::nothing_told(None, true)]
#[case::a_lost_call(Some(LOST), false)]
#[case::a_slot_without_primary(Some(NO_PRIMARY), false)]
#[case::an_answer(Some(FINE), true)]
fn leave(#[case] late: Option<Told>, #[case] leaves: bool) {
    let recovery = Arc::default();
    let claim = claims(&recovery, LOST, true).unwrap();
    claim.begin();
    let another = late.and_then(|call| claims(&recovery, call, true));
    assert!(another.is_none(), "two reconnects at once");
    assert_eq!(claim.leave().is_ok(), leaves);
}

/// The same failure once the claim is given back starts the next reconnect; so does one after a dropped claim.
#[rstest]
#[case::given_back(true)]
#[case::dropped(false)]
fn claim_after_the_last(#[case] leave: bool) {
    let recovery = Arc::default();
    let claim = claims(&recovery, LOST, true).unwrap();
    claim.begin();
    if leave {
        claim.leave().unwrap();
    } else {
        drop(claim);
    }
    assert!(claims(&recovery, LOST, true).is_some());
}

#[rstest]
#[case::silent(Probed::Silent, false)]
#[case::a_redirect_or_no_primary(Probed::NoPrimary, false)]
#[case::any_other_reply(Probed::Answered, true)]
fn answers(#[case] probed: Probed, #[case] want: bool) {
    assert_eq!(probed.answers(), want);
}

/// A clock that has not moved.
fn at_start() -> Duration {
    Duration::ZERO
}

fn one_node(_: Key) -> usize {
    0
}

/// A scripted store: what each probe is told, what happens in a gap, and what was asked of it.
#[derive(Default)]
struct Script {
    cluster: bool,
    /// `None`: the try never ends.
    probed: Mutex<VecDeque<Option<Probed>>>,
    /// The rounds that run out of time, from the first.
    late_rounds: AtomicUsize,
    /// A lookup that fails while the reconnect waits its last gap.
    during_gap: Option<Arc<Recovery<Key>>>,
    failed_late: AtomicBool,
    asked: Mutex<Vec<&'static str>>,
    /// The nodes asked about are no longer the store's once the slots were read again.
    gone: bool,
}

impl Script {
    fn note(&self, what: &'static str) {
        self.asked.lock().push(what);
    }
}

impl Lifeline<Key> for Script {
    fn cluster(&self) -> bool {
        self.cluster
    }

    fn probe(&self, _: Key) -> Pending<'_, Probed> {
        self.note("probe");
        let next = self.probed.lock().pop_front().flatten();
        Box::pin(async move {
            match next {
                Some(probed) => probed,
                None => std::future::pending().await,
            }
        })
    }

    fn probe_over(&self) -> Pending<'_, ()> {
        Box::pin(std::future::pending())
    }

    fn wait(&self, delay: Duration) -> Pending<'_, ()> {
        assert_eq!(delay, REVIVE_GAP);
        self.note("wait");
        let reloaded = self.asked.lock().contains(&"reload");
        if let Some(recovery) = &self.during_gap
            && reloaded
            && !self.failed_late.swap(true, Ordering::SeqCst)
        {
            recovery.heard(["a"], one_node, Some);
            assert!(recovery.claim(NO_PRIMARY, self.cluster, true).is_none());
        }
        Box::pin(async {})
    }

    fn round_over(&self) -> Pending<'_, ()> {
        let over = self
            .late_rounds
            .try_update(Ordering::SeqCst, Ordering::SeqCst, |late| {
                late.checked_sub(1)
            })
            .is_ok();
        Box::pin(async move {
            if !over {
                std::future::pending::<()>().await;
            }
        })
    }

    fn answered(&self) -> Pending<'_, ()> {
        self.note("reload");
        Box::pin(async {})
    }
    fn serves(&self, _: usize) -> bool {
        !self.gone
    }
    fn report(&self, _: Note) {}
}

#[rstest]
#[case::answered_at_once((true, 0, false), vec![Some(Probed::Answered)], "probe reload wait", 1)]
#[case::moved_is_no_answer((true, 0, false), vec![Some(Probed::NoPrimary), Some(Probed::Silent), Some(Probed::Answered)], "probe wait probe wait probe reload wait", 1)]
#[case::a_cluster_goes_on_after_a_late_round((true, 1, false), vec![Some(Probed::Silent), None, Some(Probed::Answered)], "probe wait probe wait probe reload wait", 1)]
#[case::one_server_gives_up((false, 1, false), vec![Some(Probed::Silent), None], "probe wait probe wait", 0)]
#[case::a_failure_as_it_ends_gets_a_round((true, 0, true), vec![Some(Probed::Answered), Some(Probed::Answered), Some(Probed::Answered)], "probe reload wait probe wait wait wait probe reload wait", 2)]
#[tokio::test]
async fn run(
    #[case] (cluster, late_rounds, late_failure): (bool, usize, bool),
    #[case] probed: Vec<Option<Probed>>,
    #[case] asked: &str,
    #[case] counted: u64,
) {
    let recovery = Arc::new(Recovery::default());
    recovery.heard(["a"], one_node, Some);
    let claim = claims(&recovery, NO_PRIMARY, cluster).unwrap();
    let script = Script {
        cluster,
        probed: Mutex::new(probed.into()),
        late_rounds: AtomicUsize::new(late_rounds),
        during_gap: late_failure.then(|| Arc::clone(&recovery)),
        failed_late: AtomicBool::new(false),
        asked: Mutex::default(),
        gone: false,
    };
    claim.run(&script).await;
    let did = script.asked.lock().join(" ");
    assert_eq!((did.as_str(), recovery.succeeded()), (asked, counted));
}

/// A counted node that a slot read dropped is never served again: it is forgotten, so served lookups have nothing
/// left to look up.
#[rstest]
#[case::still_a_node(false, 1)]
#[case::dropped_by_the_slot_read(true, 0)]
#[tokio::test]
async fn served(#[case] gone: bool, #[case] looked: usize) {
    let recovery = Arc::new(Recovery::default());
    recovery.heard(["a"], one_node, Some);
    let script = Script {
        cluster: true,
        probed: Mutex::new([Some(Probed::Answered)].into()),
        gone,
        ..Script::default()
    };
    claims(&recovery, LOST, true).unwrap().run(&script).await;
    let asked = AtomicUsize::new(0);
    recovery.served(
        ["b"],
        |_| {
            asked.fetch_add(1, Ordering::SeqCst);
            1
        },
        at_start,
    );
    assert_eq!(asked.load(Ordering::SeqCst), looked);
}

/// One lookup call.
type Call = &'static [(Key, Looked)];

/// The node is served.
const SERVED: &[Call] = &[&[("a", Looked::Served)]];
/// Other calls told in that gap.
const ANOTHER: &[Call] = &[&[("b", Looked::Served)]];
const LOST_AGAIN: &[Call] = &[&[("a", Looked::Served)], &[("a", Looked::Unanswered)]];
const ALSO_UNANSWERED: &[Call] = &[&[("a", Looked::Unanswered), ("a", Looked::Served)]];
const ALSO_NO_PRIMARY: &[Call] = &[&[("a", Looked::Served), ("a", Looked::NoPrimary)]];
const BESIDE: &[Call] = &[&[("b", Looked::Unanswered), ("a", Looked::Served)]];

/// A store that gives `first` to its first two probes and answers the third, while what `calls` tell of the node is
/// told in the first gap.
struct ServedBeside {
    recovery: Arc<Recovery<Key>>,
    calls: &'static [Call],
    first: Probed,
    by_served: bool,
    told: AtomicBool,
    probes: AtomicUsize,
}

impl Lifeline<Key> for ServedBeside {
    fn cluster(&self) -> bool {
        true
    }
    fn probe(&self, _: Key) -> Pending<'_, Probed> {
        let late = self.probes.fetch_add(1, Ordering::SeqCst) >= 2;
        let probed = if late { Probed::Answered } else { self.first };
        Box::pin(async move { probed })
    }
    fn probe_over(&self) -> Pending<'_, ()> {
        Box::pin(std::future::pending())
    }
    fn wait(&self, _: Duration) -> Pending<'_, ()> {
        if !self.told.swap(true, Ordering::SeqCst) {
            for call in self.calls {
                let wire = Wire {
                    replied: call.iter().any(|told| told.1 == Looked::Served),
                    cluster: true,
                    up: true,
                    node: second_node,
                    ask: Some,
                    now: at_start,
                };
                let claim = self.recovery.looked_up(&wire, call.iter().copied());
                assert!(claim.is_none(), "two reconnects at once");
            }
        }
        Box::pin(async {})
    }
    fn round_over(&self) -> Pending<'_, ()> {
        Box::pin(std::future::pending())
    }
    fn answered(&self) -> Pending<'_, ()> {
        Box::pin(async {})
    }
    fn ends_by_served(&self) -> bool {
        self.by_served
    }
    fn report(&self, _: Note) {}
}

/// A node whose probe was silent and that then serves a lookup is counted with no other probe: a probe that cannot pass
/// (semaphore's probes go over the connection of its lookups) does not keep the reconnect running. Not after a probe
/// told of no primary, not by a call that also failed at the node, and not where the store needs its probes.
#[rstest]
#[case::served(SERVED, Probed::Silent, true, (1, 1))]
#[case::another_node_served(ANOTHER, Probed::Silent, true, (3, 1))]
#[case::lost_again_after_it_was_served(LOST_AGAIN, Probed::Silent, true, (3, 1))]
#[case::served_after_a_probe_told_of_no_primary(SERVED, Probed::NoPrimary, true, (3, 1))]
#[case::served_and_unanswered_in_one_call(ALSO_UNANSWERED, Probed::Silent, true, (3, 1))]
#[case::served_and_no_primary_in_one_call(ALSO_NO_PRIMARY, Probed::Silent, true, (3, 1))]
#[case::served_beside_a_failure_of_another_node(BESIDE, Probed::Silent, true, (3, 2))]
#[case::a_store_that_needs_its_probes(SERVED, Probed::Silent, false, (3, 1))]
#[tokio::test]
async fn served_while_the_reconnect_runs(
    #[case] calls: &'static [Call],
    #[case] first: Probed,
    #[case] by_served: bool,
    #[case] probes_and_counts: (usize, u64),
) {
    let recovery = Arc::new(Recovery::default());
    recovery.heard(["a"], second_node, Some);
    let store = ServedBeside {
        recovery: Arc::clone(&recovery),
        calls,
        first,
        by_served,
        told: AtomicBool::new(false),
        probes: AtomicUsize::new(0),
    };
    claims(&recovery, NO_PRIMARY, true)
        .unwrap()
        .run(&store)
        .await;
    assert_eq!(
        (store.probes.load(Ordering::SeqCst), recovery.succeeded()),
        probes_and_counts
    );
}

/// A node that left while it still waited to be asked about stays noted through [`Recovery::forget_gone`]: the probe of
/// the reconnect goes to whichever node holds the slot now, and that reconnect takes it out. Before the connection was
/// made no reconnect can start; the next call starts the one that is owed, though its lookup was served.
#[rstest]
#[case::the_reconnect_starts_with_the_failure(false)]
#[case::lost_before_the_connection_was_made(true)]
#[tokio::test]
async fn gone_before_it_was_asked(#[case] down_at_first: bool) {
    let recovery = Arc::new(Recovery::default());
    let call = |key: Key, looked: Looked, up: bool| {
        let wire = Wire {
            replied: looked == Looked::Served,
            cluster: true,
            up,
            node: second_node,
            ask: Some,
            now: at_start,
        };
        recovery.looked_up(&wire, std::iter::once((key, looked)))
    };
    let lost = call("a", Looked::Unanswered, !down_at_first);
    recovery.forget_gone(|_| false);
    // later than a count is kept: what waits to be asked about does not age
    recovery.served(["b"], second_node, || Duration::from_secs(40));
    assert_eq!(
        (lost.is_none(), recovery.noted(), recovery.idle()),
        (down_at_first, true, false)
    );
    let script = Script {
        cluster: true,
        probed: Mutex::new([Some(Probed::Answered)].into()),
        gone: true,
        ..Script::default()
    };
    let claim = lost.or_else(|| call("b", Looked::Served, true)).unwrap();
    claim.run(&script).await;
    assert_eq!(
        (recovery.noted(), recovery.idle(), recovery.succeeded()),
        (false, true, 1)
    );
}

/// How the store of [`Traffic`] behaves.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum Store {
    /// Nothing is answered.
    Down,
    /// It answers after a lookup has given up: a probe is bounded as a lookup is.
    Slow,
    /// A probe is answered in time and every lookup is lost.
    OnlyProbesPass,
    /// Of two nodes the second answers nothing; the first answers, and lost one call at the start.
    OtherNodeDown,
}

const TICK: Duration = Duration::from_millis(250);
const PERIOD: u32 = 120;

struct Seen {
    ticks: u32,
    now: Duration,
    guard: Breaker,
    last_count: u64,
    sent: u32,
    claim: Option<Claim<Key>>,
}

/// Lookups of one segment, one each [`REVIVE_GAP`] of a clock of its own, against a store that stays down: its breaker
/// decides what is sent, as in the relay. The clock moves in the waits of the reconnect.
struct Traffic {
    store: Store,
    cluster: bool,
    breaks: bool,
    recovery: Arc<Recovery<Key>>,
    seen: Mutex<Seen>,
}

fn second_node(key: Key) -> usize {
    usize::from(key == "b")
}

impl Traffic {
    fn lookup(&self, seen: &mut Seen) {
        let reconnects = self.recovery.succeeded();
        if reconnects != seen.last_count {
            seen.last_count = reconnects;
            seen.guard.revive();
        }
        let generation = if self.breaks {
            seen.guard.admit(seen.now).0.ok()
        } else {
            Some(0)
        };
        let Some(generation) = generation else {
            return;
        };
        seen.sent = seen.sent.saturating_add(1);
        if self.breaks {
            seen.guard
                .record_turn(generation, CallOutcome::Failure, seen.now);
        }
        let key = match self.store {
            Store::OtherNodeDown => "b",
            _ => "a",
        };
        self.recovery.heard([key], second_node, Some);
        if let Some(claim) = self.recovery.claim(LOST, self.cluster, true) {
            assert!(seen.claim.replace(claim).is_none());
        }
    }

    fn tick(&self) -> bool {
        let mut seen = self.seen.lock();
        if seen.ticks == PERIOD {
            return false;
        }
        seen.ticks = seen.ticks.saturating_add(1);
        seen.now = seen.now.saturating_add(TICK);
        self.lookup(&mut seen);
        drop(seen);
        true
    }
}

impl Lifeline<Key> for Traffic {
    fn cluster(&self) -> bool {
        self.cluster
    }

    fn probe(&self, asked: Key) -> Pending<'_, Probed> {
        let answers = match self.store {
            Store::Down | Store::Slow => false,
            Store::OnlyProbesPass => true,
            Store::OtherNodeDown => asked == "a",
        };
        Box::pin(async move {
            match (answers, self.store) {
                (true, _) => Probed::Answered,
                (false, Store::Slow) => std::future::pending().await,
                (false, _) => Probed::Silent,
            }
        })
    }

    fn probe_over(&self) -> Pending<'_, ()> {
        let slow = self.store == Store::Slow;
        Box::pin(async move {
            if !slow {
                std::future::pending::<()>().await;
            }
        })
    }

    fn wait(&self, _: Duration) -> Pending<'_, ()> {
        let goes_on = self.tick();
        Box::pin(async move {
            if !goes_on {
                std::future::pending::<()>().await;
            }
        })
    }

    fn round_over(&self) -> Pending<'_, ()> {
        Box::pin(std::future::pending())
    }

    fn answered(&self) -> Pending<'_, ()> {
        Box::pin(async {})
    }
    fn report(&self, _: Note) {}
}

/// What a store that stays down costs in 30 s of lookups: what is sent to it is what the breaker settings say (the
/// failures that open it, then one probe each cool-down) and the reconnect is not counted. A store that answers probes
/// and no lookups adds one try for each count, which come after waits that double.
#[rstest]
#[case::down_default(Store::Down, true, Some((5, 10)), 7, 0)]
#[case::down_one_failure(Store::Down, true, Some((1, 2)), 15, 0)]
#[case::down_breaker_off(Store::Down, true, None, 120, 0)]
#[case::down_one_server(Store::Down, false, Some((5, 10)), 7, 0)]
#[case::slow(Store::Slow, true, Some((1, 2)), 15, 0)]
#[case::slow_one_server(Store::Slow, false, Some((5, 10)), 7, 0)]
#[case::only_probes_pass(Store::OnlyProbesPass, true, Some((5, 10)), 11, 6)]
#[case::only_probes_pass_one_failure(Store::OnlyProbesPass, true, Some((1, 2)), 19, 6)]
#[case::only_probes_pass_one_server(Store::OnlyProbesPass, false, Some((5, 10)), 10, 4)]
#[case::another_node_down(Store::OtherNodeDown, true, Some((5, 10)), 7, 1)]
fn a_store_that_stays_down_is_tried_at_the_breakers_pace(
    #[case] store: Store,
    #[case] cluster: bool,
    #[case] breaker: Option<(u32, u64)>,
    #[case] sent: u32,
    #[case] counted: u64,
) {
    let (failures, cooldown) = breaker.unwrap_or((1, 1));
    let tuning = BreakerTuning::new(
        Some(i64::from(failures)),
        Some(Duration::from_secs(cooldown)),
    );
    let traffic = Traffic {
        store,
        cluster,
        breaks: breaker.is_some(),
        recovery: Arc::default(),
        seen: Mutex::new(Seen {
            ticks: 0,
            now: Duration::ZERO,
            guard: Breaker::new(tuning),
            last_count: 0,
            sent: 0,
            claim: None,
        }),
    };
    if store == Store::OtherNodeDown {
        traffic.recovery.heard(["a"], second_node, Some);
        let claim = traffic.recovery.claim(LOST, cluster, true);
        traffic.seen.lock().claim = claim;
    }
    loop {
        let claim = traffic.seen.lock().claim.take();
        // the reconnect runs until it ends or the clock does; with none, the clock runs on the lookups
        match claim {
            Some(claim) => {
                let _ = claim.run(&traffic).now_or_never();
            }
            None if traffic.tick() => {}
            None => break,
        }
        if traffic.seen.lock().ticks == PERIOD {
            break;
        }
    }
    let got = traffic.seen.lock().sent;
    assert_eq!((got, traffic.recovery.succeeded()), (sent, counted));
}

/// A node that comes back while another stays down is counted at once; one that came back after it did not answer is
/// counted again, served or not.
#[rstest]
#[case::the_second_node_returns_while_the_first_is_down(&[[false, false], [false, true]], &[0, 1])]
#[case::both_return_together(&[[false, false], [true, true]], &[0, 1])]
#[case::one_after_the_other(&[[false, false], [true, false], [true, true]], &[0, 1, 2])]
fn each_node_is_counted_when_it_answers(
    #[case] tries: &[[bool; 2]],
    #[case] counted_after: &[u64],
) {
    struct Nodes<'a> {
        tries: &'a [[bool; 2]],
        round: AtomicUsize,
        recovery: Arc<Recovery<Key>>,
        counted: Mutex<Vec<u64>>,
    }
    impl Lifeline<Key> for Nodes<'_> {
        fn cluster(&self) -> bool {
            true
        }
        fn probe(&self, asked: Key) -> Pending<'_, Probed> {
            let node = usize::from(asked != "a");
            let answers = self.tries[self.round.load(Ordering::SeqCst)][node];
            Box::pin(async move {
                if answers {
                    Probed::Answered
                } else {
                    Probed::Silent
                }
            })
        }
        fn probe_over(&self) -> Pending<'_, ()> {
            Box::pin(std::future::pending())
        }
        fn wait(&self, _: Duration) -> Pending<'_, ()> {
            self.counted.lock().push(self.recovery.succeeded());
            let more =
                self.round.fetch_add(1, Ordering::SeqCst).saturating_add(1) < self.tries.len();
            Box::pin(async move {
                if !more {
                    std::future::pending::<()>().await;
                }
            })
        }
        fn round_over(&self) -> Pending<'_, ()> {
            Box::pin(std::future::pending())
        }
        fn answered(&self) -> Pending<'_, ()> {
            Box::pin(async {})
        }
        fn report(&self, _: Note) {}
    }
    let recovery = Arc::new(Recovery::default());
    recovery.heard(["a"], second_node, Some);
    let claim = claims(&recovery, LOST, true).unwrap();
    // the second node's lookup is lost while the reconnect runs
    recovery.heard(["b"], second_node, Some);
    let nodes = Nodes {
        tries,
        round: AtomicUsize::new(0),
        recovery: Arc::clone(&recovery),
        counted: Mutex::default(),
    };
    let _ = claim.run(&nodes).now_or_never();
    assert_eq!(*nodes.counted.lock(), counted_after);
}

/// A node that was counted and not served since is counted again only after a wait that doubles; a served lookup of it
/// makes its next answer count at once again.
#[rstest]
#[case::not_served(false, &["probe reload wait", "probe wait wait wait probe reload wait", "probe wait wait wait wait wait probe reload wait"])]
#[case::served(true, &["probe reload wait", "probe reload wait", "probe reload wait"])]
#[tokio::test]
async fn a_count_that_did_not_help_is_followed_by_a_longer_wait(
    #[case] served: bool,
    #[case] claims_did: &[&str],
) {
    let recovery = Arc::new(Recovery::default());
    let mut did = Vec::new();
    for _ in claims_did {
        if served {
            recovery.served(["a"], one_node, at_start);
        }
        recovery.heard(["a"], one_node, Some);
        let script = Script {
            cluster: true,
            probed: Mutex::new([Some(Probed::Answered), Some(Probed::Answered)].into()),
            ..Script::default()
        };
        claims(&recovery, LOST, true).unwrap().run(&script).await;
        let asked = script.asked.lock();
        did.push(asked.join(" "));
    }
    assert_eq!(
        (did.as_slice(), recovery.succeeded()),
        (
            &claims_did
                .iter()
                .map(|one| (*one).to_owned())
                .collect::<Vec<_>>()[..],
            3
        )
    );
}

/// A call told lookup by lookup: the failed ones are asked about, a served one of the node takes them back, and only a
/// failure that starts a reconnect gives the claim.
#[rstest]
#[case::served((true, true, true), &[("a", Looked::Served)], (false, true))]
#[case::refused((false, true, true), &[("a", Looked::Failed)], (false, true))]
#[case::unanswered_on_a_cluster((false, true, true), &[("a", Looked::Unanswered)], (true, false))]
#[case::no_primary((true, false, true), &[("a", Looked::NoPrimary)], (true, false))]
#[case::one_unanswered_on_one_server((false, false, true), &[("a", Looked::Unanswered)], (false, false))]
#[case::never_connected((false, true, false), &[("a", Looked::Unanswered)], (false, false))]
fn looked_up(
    #[case] (replied, cluster, up): (bool, bool, bool),
    #[case] lookups: &[(Key, Looked)],
    #[case] claimed_idle: (bool, bool),
) {
    let recovery = Arc::<Recovery<Key>>::default();
    let wire = Wire {
        replied,
        cluster,
        up,
        node: one_node,
        ask: Some,
        now: at_start,
    };
    let claim = recovery.looked_up(&wire, lookups.iter().copied());
    assert_eq!((claim.is_some(), recovery.idle()), claimed_idle);
}

/// A reconnect asked for outside the lookups takes what to ask from the next call, served as it was.
#[rstest]
#[case::the_next_call_is_asked_about(true, (true, false))]
#[case::nothing_lost(false, (false, true))]
fn slot_lost(#[case] lost: bool, #[case] claimed_idle: (bool, bool)) {
    let recovery = Arc::<Recovery<Key>>::default();
    let wire = Wire {
        replied: true,
        cluster: true,
        up: true,
        node: one_node,
        ask: Some,
        now: at_start,
    };
    if lost {
        recovery.slot_lost();
    }
    let claim = recovery.looked_up(&wire, std::iter::once(("a", Looked::Served)));
    assert_eq!((claim.is_some(), recovery.idle()), claimed_idle);
}

/// The reconnects that are counted after one run against one server.
#[rstest]
#[case::answered(Probed::Answered, 1)]
#[case::silent(Probed::Silent, 0)]
#[case::no_primary(Probed::NoPrimary, 0)]
#[tokio::test]
async fn succeeded(#[case] probed: Probed, #[case] counted: u64) {
    let recovery = Arc::new(Recovery::default());
    recovery.heard(["a"], one_node, Some);
    let script = Script {
        probed: Mutex::new([Some(probed)].into()),
        ..Script::default()
    };
    let _ = claims(&recovery, NO_PRIMARY, false)
        .unwrap()
        .run(&script)
        .now_or_never();
    assert_eq!(recovery.succeeded(), counted);
}

/// The probes one round sends for the failed lookups, each lookup of the node of its number.
#[rstest]
#[case::one_node_twice(vec![1, 1], true, 1)]
#[case::two_nodes(vec![1, 2], true, 2)]
#[case::nothing_to_ask(vec![1], false, 0)]
#[case::no_more_than_are_asked_at_once((0..65).collect(), true, 64)]
fn heard(#[case] failed: Vec<usize>, #[case] asks: bool, #[case] probes: usize) {
    let recovery = Arc::new(Recovery::<Key>::default());
    recovery.heard(failed, |node| node, |_| asks.then_some("a"));
    let script = Script {
        probed: Mutex::new(vec![Some(Probed::Answered); probes].into()),
        ..Script::default()
    };
    let _ = claims(&recovery, NO_PRIMARY, false)
        .unwrap()
        .run(&script)
        .now_or_never();
    let asked = std::mem::take(&mut *script.asked.lock());
    let sent = asked.iter().filter(|what| **what == "probe").count();
    assert_eq!(sent, probes);
}

#[rstest]
#[case::nothing_noted(&[], &[], true)]
#[case::a_failed_lookup(&["a"], &[], false)]
#[case::served_again(&["a"], &["a"], true)]
#[case::another_key_of_the_node_served(&["a"], &["b"], true)]
fn idle(#[case] failed: &[Key], #[case] served: &[Key], #[case] want: bool) {
    let recovery = Recovery::<Key>::default();
    recovery.heard(failed.iter().copied(), one_node, Some);
    recovery.served(served.iter().copied(), one_node, at_start);
    assert_eq!(recovery.idle(), want);
}

/// A round that has begun answers for what was owed, so its claim can be given back.
#[rstest]
#[case::begun(true, true)]
#[case::not_begun(false, false)]
fn begin(#[case] begun: bool, #[case] leaves: bool) {
    let recovery = Arc::default();
    let claim = claims(&recovery, LOST, true).unwrap();
    if begun {
        claim.begin();
    }
    assert_eq!(claim.leave().is_ok(), leaves);
}

/// The answer of one node is counted when it arrives, whether the try of another ends or the round does first.
#[rstest]
#[case::the_round_still_runs(0)]
#[case::the_round_ends_first(1)]
fn a_slow_probe_takes_no_answer_of_another_node(#[case] late_rounds: usize) {
    let recovery = Arc::new(Recovery::default());
    recovery.heard(["a", "b"], second_node, Some);
    let claim = claims(&recovery, NO_PRIMARY, true).unwrap();
    let script = Script {
        cluster: true,
        probed: Mutex::new([Some(Probed::Answered), None].into()),
        late_rounds: AtomicUsize::new(late_rounds),
        ..Script::default()
    };
    let _ = claim.run(&script).now_or_never();
    assert_eq!(recovery.succeeded(), 1);
}

/// A round may last this many gaps.
const ROUND_GAPS: usize = 2;

/// A node that answers every try but those of `silent`, after the try that asks it has been looked at once, as a real
/// send does; the time of a round is counted in the gaps waited since it began.
struct Timed {
    cluster: bool,
    gaps: AtomicUsize,
    tries: AtomicUsize,
    silent: Range<usize>,
    gave_up: AtomicBool,
}

impl Lifeline<Key> for Timed {
    fn cluster(&self) -> bool {
        self.cluster
    }

    fn probe(&self, _: Key) -> Pending<'_, Probed> {
        let nth = self.tries.fetch_add(1, Ordering::SeqCst);
        let probed = if self.silent.contains(&nth) {
            Probed::Silent
        } else {
            Probed::Answered
        };
        Box::pin(async move {
            tokio::task::yield_now().await;
            probed
        })
    }

    fn probe_over(&self) -> Pending<'_, ()> {
        Box::pin(std::future::pending())
    }

    fn wait(&self, _: Duration) -> Pending<'_, ()> {
        self.gaps.fetch_add(1, Ordering::SeqCst);
        Box::pin(async {})
    }

    fn round_over(&self) -> Pending<'_, ()> {
        let end = self.gaps.load(Ordering::SeqCst).saturating_add(ROUND_GAPS);
        Box::pin(std::future::poll_fn(move |_| {
            if self.gaps.load(Ordering::SeqCst) < end {
                Poll::Pending
            } else {
                Poll::Ready(())
            }
        }))
    }

    fn answered(&self) -> Pending<'_, ()> {
        Box::pin(async {})
    }

    fn report(&self, note: Note) {
        if note == Note::NotOpened {
            self.gave_up.store(true, Ordering::SeqCst);
        }
    }
}

/// Two reconnects of one node: the second asks a node that was counted and not served since, so its answer is held.
async fn reconnect_twice(node: &Timed) -> u64 {
    let recovery = Arc::new(Recovery::default());
    for _ in 0..2 {
        recovery.heard(["a"], one_node, Some);
        claims(&recovery, NO_PRIMARY, node.cluster)
            .unwrap()
            .run(node)
            .await;
    }
    recovery.succeeded()
}

/// An answer that is held back longer than a round lasts is still counted: the time of a round does not run while
/// every node is held.
#[rstest]
#[case::one_server(false)]
#[case::cluster(true)]
#[tokio::test]
async fn a_held_answer_keeps_its_count(#[case] cluster: bool) {
    let node = Timed {
        cluster,
        gaps: AtomicUsize::new(0),
        tries: AtomicUsize::new(0),
        silent: 0..0,
        gave_up: AtomicBool::new(false),
    };
    assert_eq!(reconnect_twice(&node).await, 2);
}

/// The time of a round runs again once a held node stops answering: one server gives the round up, a cluster goes on
/// with the next.
#[rstest]
#[case::one_server(false, 1)]
#[case::cluster(true, 2)]
#[tokio::test]
async fn a_held_node_that_goes_silent_ends_the_round(#[case] cluster: bool, #[case] counted: u64) {
    let node = Timed {
        cluster,
        gaps: AtomicUsize::new(0),
        tries: AtomicUsize::new(0),
        // the first try of each reconnect is answered, then the node is silent for longer than a round lasts
        silent: 2..22,
        gave_up: AtomicBool::new(false),
    };
    let succeeded = reconnect_twice(&node).await;
    assert_eq!(
        (node.gave_up.load(Ordering::SeqCst), succeeded),
        (true, counted)
    );
}

/// Node `b` replies after the time of its try is over, while the answer of node `a` is being counted.
struct SlowCount {
    time: Shared<oneshot::Receiver<()>>,
    end_time: Mutex<Option<oneshot::Sender<()>>>,
    reply: Mutex<Option<oneshot::Receiver<()>>>,
    send_reply: Mutex<Option<oneshot::Sender<()>>>,
    asked: Mutex<Vec<Key>>,
}

impl Lifeline<Key> for SlowCount {
    fn cluster(&self) -> bool {
        true
    }
    fn probe(&self, asked: Key) -> Pending<'_, Probed> {
        self.asked.lock().push(asked);
        let late = (asked == "b").then(|| self.reply.lock().take());
        Box::pin(async move {
            if let Some(Some(reply)) = late {
                reply.await.unwrap();
            }
            Probed::Answered
        })
    }
    fn probe_over(&self) -> Pending<'_, ()> {
        Box::pin(self.time.clone().map(Result::unwrap))
    }
    fn wait(&self, _: Duration) -> Pending<'_, ()> {
        Box::pin(async {})
    }
    fn round_over(&self) -> Pending<'_, ()> {
        Box::pin(std::future::pending())
    }
    fn answered(&self) -> Pending<'_, ()> {
        let (end, reply) = (self.end_time.lock().take(), self.send_reply.lock().take());
        Box::pin(async move {
            if let (Some(end), Some(reply)) = (end, reply) {
                end.send(()).unwrap();
                tokio::task::yield_now().await;
                // nothing waits for the reply when the try of `b` has ended
                let _ = reply.send(());
                tokio::task::yield_now().await;
            }
        })
    }
    fn report(&self, _: Note) {}
}

/// The try of a node ends at its own time also while the answer of another is counted: a later reply is no answer, and
/// the node is asked again.
#[rstest]
#[tokio::test]
async fn a_count_holds_back_no_try() {
    let (end_time, time) = oneshot::channel();
    let (send_reply, reply) = oneshot::channel();
    let node = SlowCount {
        time: time.shared(),
        end_time: Mutex::new(Some(end_time)),
        reply: Mutex::new(Some(reply)),
        send_reply: Mutex::new(Some(send_reply)),
        asked: Mutex::default(),
    };
    let recovery = Arc::new(Recovery::default());
    recovery.heard(["a", "b"], second_node, Some);
    claims(&recovery, NO_PRIMARY, true)
        .unwrap()
        .run(&node)
        .await;
    assert_eq!(*node.asked.lock(), ["a", "b", "b"]);
}

/// A reconnect sends what `ask` made of a failed lookup, never the lookup itself.
#[rstest]
fn looked_up_probe() {
    struct Sent(Mutex<Vec<Key>>);
    impl Lifeline<Key> for Sent {
        fn cluster(&self) -> bool {
            true
        }
        fn probe(&self, asked: Key) -> Pending<'_, Probed> {
            self.0.lock().push(asked);
            Box::pin(async { Probed::Answered })
        }
        fn probe_over(&self) -> Pending<'_, ()> {
            Box::pin(std::future::pending())
        }
        fn wait(&self, _: Duration) -> Pending<'_, ()> {
            Box::pin(async {})
        }
        fn round_over(&self) -> Pending<'_, ()> {
            Box::pin(std::future::pending())
        }
        fn answered(&self) -> Pending<'_, ()> {
            Box::pin(async {})
        }
        fn report(&self, _: Note) {}
    }
    let recovery = Arc::new(Recovery::default());
    let wire = Wire {
        replied: false,
        cluster: true,
        up: true,
        node: one_node,
        ask: |_: Key| Some("probe"),
        now: at_start,
    };
    let claim = recovery
        .looked_up(&wire, std::iter::once(("lookup", Looked::Unanswered)))
        .unwrap();
    let sent = Sent(Mutex::default());
    let _ = claim.run(&sent).now_or_never();
    assert_eq!(*sent.0.lock(), ["probe"]);
}

/// Node `b` replies while the answer of node `a` is being counted, and a lookup of `b` is told after that reply.
struct ToldAfterReply {
    recovery: Arc<Recovery<Key>>,
    then: Looked,
    reply: Mutex<Option<oneshot::Receiver<()>>>,
    send_reply: Mutex<Option<oneshot::Sender<()>>>,
    asked: Mutex<Vec<Key>>,
}

impl Lifeline<Key> for ToldAfterReply {
    fn cluster(&self) -> bool {
        true
    }
    fn probe(&self, asked: Key) -> Pending<'_, Probed> {
        self.asked.lock().push(asked);
        let late = (asked == "b").then(|| self.reply.lock().take());
        Box::pin(async move {
            if let Some(Some(reply)) = late {
                reply.await.unwrap();
            }
            Probed::Answered
        })
    }
    fn probe_over(&self) -> Pending<'_, ()> {
        Box::pin(std::future::pending())
    }
    fn wait(&self, _: Duration) -> Pending<'_, ()> {
        Box::pin(async {})
    }
    fn round_over(&self) -> Pending<'_, ()> {
        Box::pin(std::future::pending())
    }
    fn answered(&self) -> Pending<'_, ()> {
        let reply = self.send_reply.lock().take();
        Box::pin(async move {
            let Some(reply) = reply else {
                return;
            };
            reply.send(()).unwrap();
            // the reply of `b` is taken here
            tokio::task::yield_now().await;
            let wire = Wire {
                replied: self.then == Looked::Served,
                cluster: true,
                up: true,
                node: second_node,
                ask: Some,
                now: at_start,
            };
            let claim = self
                .recovery
                .looked_up(&wire, std::iter::once(("b", self.then)));
            assert!(claim.is_none(), "two reconnects at once");
        })
    }
    fn report(&self, _: Note) {}
}

/// What a lookup tells after the reply of a node holds, also when that reply comes while another is counted: a served
/// one lets the next answer of the node count at once, a lost one has the node asked again.
#[rstest]
#[case::served(Looked::Served, true, &["a", "b", "b"], 3)]
#[case::lost(Looked::Unanswered, false, &["a", "b", "b", "b"], 3)]
#[tokio::test]
async fn a_lookup_told_after_a_reply_holds(
    #[case] then: Looked,
    #[case] lost_later: bool,
    #[case] asked: &[Key],
    #[case] counted: u64,
) {
    let (send_reply, reply) = oneshot::channel();
    let recovery = Arc::new(Recovery::default());
    let node = ToldAfterReply {
        recovery: Arc::clone(&recovery),
        then,
        reply: Mutex::new(Some(reply)),
        send_reply: Mutex::new(Some(send_reply)),
        asked: Mutex::default(),
    };
    recovery.heard(["a", "b"], second_node, Some);
    claims(&recovery, NO_PRIMARY, true)
        .unwrap()
        .run(&node)
        .await;
    if lost_later {
        recovery.heard(["b"], second_node, Some);
        claims(&recovery, LOST, true).unwrap().run(&node).await;
    }
    assert_eq!(
        (node.asked.lock().as_slice(), recovery.succeeded()),
        (asked, counted)
    );
}

#[rstest]
#[case::still_a_node(true, true)]
#[case::gone(false, false)]
#[tokio::test]
async fn forget_gone(#[case] serves: bool, #[case] noted: bool) {
    let recovery = Arc::new(Recovery::default());
    recovery.heard(["a"], one_node, Some);
    let script = Script {
        cluster: true,
        probed: Mutex::new([Some(Probed::Answered)].into()),
        ..Script::default()
    };
    claims(&recovery, LOST, true).unwrap().run(&script).await;
    recovery.forget_gone(|_| serves);
    assert_eq!(recovery.noted(), noted);
}

/// Takes node `a` through one lost lookup and the reconnect that counts it, and says what that reconnect did.
async fn fails_once(recovery: &Arc<Recovery<Key>>) -> String {
    recovery.heard(["a"], one_node, Some);
    let script = Script {
        cluster: true,
        probed: Mutex::new([Some(Probed::Answered), Some(Probed::Answered)].into()),
        ..Script::default()
    };
    claims(recovery, LOST, true).unwrap().run(&script).await;
    let asked = script.asked.lock();
    asked.join(" ")
}

/// What is left of the count of a node that failed and is not looked up again, by the lookups another node serves: at
/// once, then at `fails_again` after it failed once more, then at `last`. What the next reconnect for it does shows
/// whether the count was kept.
struct Ageing {
    cooldown: u64,
    fails_again: Option<u64>,
    last: u64,
}

const AT_ONCE: &str = "probe reload wait";
const AFTER_ONE_COUNT: &str = "probe wait wait wait probe reload wait";
const AFTER_TWO_COUNTS: &str = "probe wait wait wait wait wait probe reload wait";

#[rstest]
#[case::before_the_bound(Ageing { cooldown: 10_000, fails_again: None, last: 31_999 }, (true, AFTER_ONE_COUNT))]
#[case::at_the_bound(Ageing { cooldown: 10_000, fails_again: None, last: 32_000 }, (false, AT_ONCE))]
#[case::a_long_cooldown_not_yet(Ageing { cooldown: 60_000, fails_again: None, last: 119_999 }, (true, AFTER_ONE_COUNT))]
#[case::a_long_cooldown_over(Ageing { cooldown: 60_000, fails_again: None, last: 120_000 }, (false, AT_ONCE))]
#[case::it_still_fails(Ageing { cooldown: 10_000, fails_again: Some(20_000), last: 40_000 }, (true, AFTER_TWO_COUNTS))]
#[tokio::test]
async fn a_count_ages_out(#[case] row: Ageing, #[case] want: (bool, &str)) {
    let recovery = Arc::new(Recovery::new(Duration::from_millis(row.cooldown)));
    let other_node_served = |at: u64| {
        recovery.served(["b"], |_| 1, || Duration::from_millis(at));
    };
    fails_once(&recovery).await;
    other_node_served(0);
    if let Some(at) = row.fails_again {
        fails_once(&recovery).await;
        other_node_served(at);
    }
    other_node_served(row.last);
    let noted = recovery.noted();
    let then = fails_once(&recovery).await;
    assert_eq!((noted, then.as_str()), want);
}
