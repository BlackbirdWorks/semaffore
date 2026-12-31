//! What this adapter hands the recovery: its probe commands, what a reply to one means and the claim on the read of
//! the slots. The decisions of the recovery have their rows in `semaffore-breaker`.

#![cfg(test)]

use futures::FutureExt as _;
use rstest::rstest;
use semaffore_core::Command;
use semaffore_valkey::{LoadGate, probe_of, probed, slot_of};

#[rstest]
#[case::reply(&[], true)]
#[case::refused_to_the_user(&["NOPERM"], true)]
#[case::moved(&["MOVED"], false)]
#[case::ask(&["ASK"], false)]
#[case::cluster_down(&["CLUSTERDOWN"], false)]
fn what_counts_as_the_store_answers(#[case] codes: &[&str], #[case] answers: bool) {
    assert_eq!(probed(codes.iter().copied()).answers(), answers);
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

/// The probes of `lookups`, one for each slot.
fn probes(lookups: &[Command]) -> Vec<Command> {
    let mut slots = std::collections::HashSet::new();
    lookups
        .iter()
        .filter_map(probe_of)
        .filter(|probe| {
            let (Command::Members { key, .. } | Command::Exists { key }) = probe;
            slots.insert(slot_of(key))
        })
        .collect()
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

#[rstest]
fn one_probe_for_each_slot() {
    let lookups = [
        exists("semaphore:segment:{vip}"),
        members("semaphore:segment:{vip}"),
        members("semaphore:segment:{beta}"),
    ];
    assert_eq!(probes(&lookups).len(), 2);
}

/// The claim on the read of the slots waits for the read that runs.
#[rstest]
fn a_read_of_the_slots_waits_for_the_one_that_runs() {
    let gate = LoadGate::default();
    assert!(gate.claim_now());
    let mut next = Box::pin(gate.claim_after_running());
    assert!((&mut next).now_or_never().is_none());
    gate.finish();
    assert!(next.now_or_never().is_some());
    assert!(!gate.claim_now(), "the one that waited holds it");
}
