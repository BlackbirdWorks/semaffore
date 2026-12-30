//! The decisions of the recovery of a lost connection, driven by scripted functions: no client, socket or clock.

#![cfg(test)]

use std::collections::VecDeque;
use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering};
use std::sync::{Arc, Mutex, PoisonError};
use std::time::Duration;

use futures::FutureExt as _;
use rstest::rstest;
use semaffore_core::{BoxFuture, Breaker, BreakerTuning, CallOutcome, Command};
use semaffore_valkey::{
    Claim, Lifeline, LoadGate, Probed, REVIVE_GAP, Recovery, Told, probes, slot_of,
};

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

fn claims(recovery: &Arc<Recovery>, call: Told, cluster: bool) -> Option<Claim> {
    recovery.claim(call, cluster, true)
}

/// When the calls, in order, start the reconnect: the index of the one that does.
#[rstest]
#[case::one_unanswered_on_a_cluster(true, &[LOST], Some(0))]
#[case::two_unanswered_on_one_server(false, &[LOST, LOST], Some(1))]
#[case::an_answer_between_them_starts_again(false, &[LOST, FINE, LOST], None)]
#[case::another_failure_between_them_says_nothing(false, &[LOST, OTHER_FAILURE, LOST], Some(2))]
#[case::a_slot_without_primary_at_once(false, &[NO_PRIMARY], Some(0))]
#[case::an_answer(true, &[FINE], None)]
fn a_call_starts_the_reconnect(
    #[case] cluster: bool,
    #[case] calls: &[Told],
    #[case] at: Option<usize>,
) {
    let recovery = Arc::default();
    let started = calls
        .iter()
        .position(|call| claims(&recovery, *call, cluster).is_some());
    assert_eq!(started, at);
}

#[test]
fn no_reconnect_before_the_connection_was_made() {
    let recovery = Arc::new(Recovery::default());
    assert!(recovery.claim(LOST, true, false).is_none());
}

/// A failure that arrives after the last round began and before the claim is given back keeps the claim.
#[rstest]
#[case::nothing_told(None, true)]
#[case::a_lost_call(Some(LOST), false)]
#[case::a_slot_without_primary(Some(NO_PRIMARY), false)]
#[case::an_answer(Some(FINE), true)]
fn a_claim_is_not_given_back_past_a_failure(#[case] late: Option<Told>, #[case] leaves: bool) {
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
fn a_failure_after_the_reconnect_ended_starts_the_next(#[case] leave: bool) {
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
#[case::reply(Probed::Told(Vec::new()), true)]
#[case::refused_to_the_user(Probed::Told(vec!["NOPERM".to_owned()]), true)]
#[case::moved(Probed::Told(vec!["MOVED".to_owned()]), false)]
#[case::ask(Probed::Told(vec!["ASK".to_owned()]), false)]
#[case::cluster_down(Probed::Told(vec!["CLUSTERDOWN".to_owned()]), false)]
fn what_counts_as_the_store_answers(#[case] probed: Probed, #[case] answers: bool) {
    assert_eq!(probed.answers(), answers);
}

fn one_node(_: u16) -> usize {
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
    during_gap: Option<Arc<Recovery>>,
    failed_late: AtomicBool,
    asked: Mutex<Vec<&'static str>>,
}

impl Script {
    fn note(&self, what: &'static str) {
        self.asked
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
            .push(what);
    }
}

impl Lifeline for Script {
    fn cluster(&self) -> bool {
        self.cluster
    }

    fn probe(&self, _: Command) -> BoxFuture<'_, Probed> {
        self.note("probe");
        let next = self
            .probed
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
            .pop_front()
            .flatten();
        Box::pin(async move {
            match next {
                Some(probed) => probed,
                None => std::future::pending().await,
            }
        })
    }

    fn probe_over(&self) -> BoxFuture<'_, ()> {
        Box::pin(std::future::pending())
    }

    fn wait(&self, delay: Duration) -> BoxFuture<'_, ()> {
        assert_eq!(delay, REVIVE_GAP);
        self.note("wait");
        let reloaded = self
            .asked
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
            .contains(&"reload");
        if let Some(recovery) = &self.during_gap
            && reloaded
            && !self.failed_late.swap(true, Ordering::SeqCst)
        {
            recovery.heard([&members("a")], one_node);
            assert!(recovery.claim(NO_PRIMARY, self.cluster, true).is_none());
        }
        Box::pin(async {})
    }

    fn round_over(&self) -> BoxFuture<'_, ()> {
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

    fn answered(&self) -> BoxFuture<'_, ()> {
        self.note("reload");
        Box::pin(async {})
    }
}

fn reply() -> Probed {
    Probed::Told(Vec::new())
}

fn moved() -> Probed {
    Probed::Told(vec!["MOVED".to_owned()])
}

#[rstest]
#[case::answered_at_once((true, 0, false), vec![Some(reply())], "probe reload wait", 1)]
#[case::moved_is_no_answer((true, 0, false), vec![Some(moved()), Some(Probed::Silent), Some(reply())], "probe wait probe wait probe reload wait", 1)]
#[case::a_cluster_goes_on_after_a_late_round((true, 1, false), vec![Some(Probed::Silent), None, Some(reply())], "probe wait probe wait probe reload wait", 1)]
#[case::one_server_gives_up((false, 1, false), vec![Some(Probed::Silent), None], "probe wait probe wait", 0)]
#[case::a_failure_as_it_ends_gets_a_round((true, 0, true), vec![Some(reply()), Some(reply()), Some(reply())], "probe reload wait probe wait wait wait probe reload wait", 2)]
#[tokio::test]
async fn the_reconnect_runs(
    #[case] (cluster, late_rounds, late_failure): (bool, usize, bool),
    #[case] probed: Vec<Option<Probed>>,
    #[case] asked: &str,
    #[case] counted: u64,
) {
    let recovery = Arc::new(Recovery::default());
    recovery.heard([&members("a")], one_node);
    let claim = claims(&recovery, NO_PRIMARY, cluster).unwrap();
    let script = Script {
        cluster,
        probed: Mutex::new(probed.into()),
        late_rounds: AtomicUsize::new(late_rounds),
        during_gap: late_failure.then(|| Arc::clone(&recovery)),
        failed_late: AtomicBool::new(false),
        asked: Mutex::default(),
    };
    claim.run(&script, "v").await;
    let did = script
        .asked
        .lock()
        .unwrap_or_else(PoisonError::into_inner)
        .join(" ");
    assert_eq!((did.as_str(), recovery.succeeded()), (asked, counted));
}

fn members(key: &str) -> Command {
    Command::Members {
        key: key.to_owned(),
        ids: vec!["alice".to_owned()],
    }
}

fn exists(key: &str) -> Command {
    Command::Exists {
        key: key.to_owned(),
    }
}

/// A probe is of the kind of the lookup, on its slot, and is never one of the lookups of the request.
#[rstest]
#[case::set_layout(members("semaphore:segment:{vip}"))]
#[case::existence_of_a_set(exists("semaphore:segment:{vip}"))]
#[case::keys_layout(exists("semaphore:segment:vip:alice"))]
#[case::a_closing_brace_in_the_id(exists("semaphore:segment:vip:a}b"))]
#[case::an_opening_brace_in_the_id(exists("semaphore:segment:vip:a{b"))]
#[case::an_empty_tag_in_the_id(exists("semaphore:segment:vip:a{}b"))]
#[case::braces_after_an_empty_tag(exists("semaphore:segment:vip:{}{x}"))]
#[case::a_tag_in_the_id(exists("semaphore:segment:vip:{x}y"))]
fn a_probe_never_sends_a_lookup_of_the_request(#[case] lookup: Command) {
    let key = |command: &Command| match command {
        Command::Members { key, .. } | Command::Exists { key } => key.clone(),
    };
    let asked = probes(std::slice::from_ref(&lookup));
    let [probe] = asked.as_slice() else {
        panic!("{asked:?}");
    };
    assert_ne!(*probe, lookup);
    assert_eq!(
        std::mem::discriminant(probe),
        std::mem::discriminant(&lookup)
    );
    assert_eq!(slot_of(&key(probe)), slot_of(&key(&lookup)));
    assert!(key(probe).starts_with("semaphore:segment:"));
}

#[test]
fn one_probe_for_each_slot() {
    let lookups = [
        exists("semaphore:segment:{vip}"),
        members("semaphore:segment:{vip}"),
        members("semaphore:segment:{beta}"),
    ];
    assert_eq!(probes(&lookups).len(), 2);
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
    claim: Option<Claim>,
}

/// Lookups of one segment, one each [`REVIVE_GAP`] of a clock of its own, against a store that stays down: its breaker
/// decides what is sent, as in the relay. The clock moves in the waits of the reconnect.
struct Traffic {
    store: Store,
    cluster: bool,
    breaks: bool,
    recovery: Arc<Recovery>,
    seen: Mutex<Seen>,
}

fn second_node(slot: u16) -> usize {
    usize::from(slot == slot_of("b"))
}

impl Traffic {
    fn lookup(&self, seen: &mut Seen) {
        let reconnects = self.recovery.succeeded();
        if reconnects != seen.last_count {
            seen.last_count = reconnects;
            seen.guard.revive();
        }
        let generation = if self.breaks {
            seen.guard.allow(seen.now)
        } else {
            Some(0)
        };
        let Some(generation) = generation else {
            return;
        };
        seen.sent = seen.sent.saturating_add(1);
        if self.breaks {
            seen.guard
                .record(generation, CallOutcome::Failure, seen.now);
        }
        let key = match self.store {
            Store::OtherNodeDown => "b",
            _ => "a",
        };
        self.recovery.heard([&members(key)], second_node);
        if let Some(claim) = self.recovery.claim(LOST, self.cluster, true) {
            assert!(seen.claim.replace(claim).is_none());
        }
    }

    fn tick(&self) -> bool {
        let mut seen = self.seen.lock().unwrap_or_else(PoisonError::into_inner);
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

impl Lifeline for Traffic {
    fn cluster(&self) -> bool {
        self.cluster
    }

    fn probe(&self, command: Command) -> BoxFuture<'_, Probed> {
        let answers = match self.store {
            Store::Down | Store::Slow => false,
            Store::OnlyProbesPass => true,
            Store::OtherNodeDown => command == probes(&[members("a")])[0],
        };
        Box::pin(async move {
            match (answers, self.store) {
                (true, _) => reply(),
                (false, Store::Slow) => std::future::pending().await,
                (false, _) => Probed::Silent,
            }
        })
    }

    fn probe_over(&self) -> BoxFuture<'_, ()> {
        let slow = self.store == Store::Slow;
        Box::pin(async move {
            if !slow {
                std::future::pending::<()>().await;
            }
        })
    }

    fn wait(&self, _: Duration) -> BoxFuture<'_, ()> {
        let goes_on = self.tick();
        Box::pin(async move {
            if !goes_on {
                std::future::pending::<()>().await;
            }
        })
    }

    fn round_over(&self) -> BoxFuture<'_, ()> {
        Box::pin(std::future::pending())
    }

    fn answered(&self) -> BoxFuture<'_, ()> {
        Box::pin(async {})
    }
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
        traffic.recovery.heard([&members("a")], second_node);
        let claim = traffic.recovery.claim(LOST, cluster, true);
        traffic.seen.lock().unwrap().claim = claim;
    }
    loop {
        let claim = traffic.seen.lock().unwrap().claim.take();
        // the reconnect runs until it ends or the clock does; with none, the clock runs on the lookups
        match claim {
            Some(claim) => {
                let _ = claim.run(&traffic, "v").now_or_never();
            }
            None if traffic.tick() => {}
            None => break,
        }
        if traffic.seen.lock().unwrap().ticks == PERIOD {
            break;
        }
    }
    let got = traffic.seen.lock().unwrap().sent;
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
        recovery: Arc<Recovery>,
        counted: Mutex<Vec<u64>>,
    }
    impl Lifeline for Nodes<'_> {
        fn cluster(&self) -> bool {
            true
        }
        fn probe(&self, command: Command) -> BoxFuture<'_, Probed> {
            let node = usize::from(command != probes(&[members("a")])[0]);
            let answers = self.tries[self.round.load(Ordering::SeqCst)][node];
            Box::pin(async move { if answers { reply() } else { Probed::Silent } })
        }
        fn probe_over(&self) -> BoxFuture<'_, ()> {
            Box::pin(std::future::pending())
        }
        fn wait(&self, _: Duration) -> BoxFuture<'_, ()> {
            self.counted.lock().unwrap().push(self.recovery.succeeded());
            let more =
                self.round.fetch_add(1, Ordering::SeqCst).saturating_add(1) < self.tries.len();
            Box::pin(async move {
                if !more {
                    std::future::pending::<()>().await;
                }
            })
        }
        fn round_over(&self) -> BoxFuture<'_, ()> {
            Box::pin(std::future::pending())
        }
        fn answered(&self) -> BoxFuture<'_, ()> {
            Box::pin(async {})
        }
    }
    let recovery = Arc::new(Recovery::default());
    recovery.heard([&members("a")], second_node);
    let claim = claims(&recovery, LOST, true).unwrap();
    // the second node's lookup is lost while the reconnect runs
    recovery.heard([&members("b")], second_node);
    let nodes = Nodes {
        tries,
        round: AtomicUsize::new(0),
        recovery: Arc::clone(&recovery),
        counted: Mutex::default(),
    };
    let _ = claim.run(&nodes, "v").now_or_never();
    assert_eq!(*nodes.counted.lock().unwrap(), counted_after);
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
            recovery.served([&members("a")], one_node);
        }
        recovery.heard([&members("a")], one_node);
        let script = Script {
            cluster: true,
            probed: Mutex::new([Some(reply()), Some(reply())].into()),
            ..Script::default()
        };
        claims(&recovery, LOST, true)
            .unwrap()
            .run(&script, "v")
            .await;
        let asked = script.asked.lock().unwrap_or_else(PoisonError::into_inner);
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

/// The claim on the read of the slots waits for the read that runs.
#[test]
fn a_read_of_the_slots_waits_for_the_one_that_runs() {
    let gate = LoadGate::default();
    assert!(gate.claim_now());
    let mut next = Box::pin(gate.claim_after_running());
    assert!((&mut next).now_or_never().is_none());
    gate.finish();
    assert!(next.now_or_never().is_some());
    assert!(!gate.claim_now(), "the one that waited holds it");
}
