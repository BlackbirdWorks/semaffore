//! The decisions of the recovery of a lost connection, driven by scripted functions: no client, socket or clock.

#![cfg(test)]

use std::collections::VecDeque;
use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering};
use std::sync::{Arc, Mutex, PoisonError};
use std::time::Duration;

use rstest::rstest;
use semaffore_core::{BoxFuture, Command};
use semaffore_valkey::{Claim, Lifeline, Probed, REVIVE_GAP, Recovery, Told, probes, slot_of};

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

    fn probe(&self) -> BoxFuture<'_, Probed> {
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
#[case::a_failure_as_it_ends_gets_a_round((true, 0, true), vec![Some(reply()), Some(reply())], "probe reload wait probe reload wait", 2)]
#[tokio::test]
async fn the_reconnect_runs(
    #[case] (cluster, late_rounds, late_failure): (bool, usize, bool),
    #[case] probed: Vec<Option<Probed>>,
    #[case] asked: &str,
    #[case] counted: u64,
) {
    let recovery = Arc::new(Recovery::default());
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
