//! What this adapter hands the recovery: its probe commands, what a reply to one means and the claim on the read of
//! the slots. The decisions of the recovery have their rows in `semaffore-breaker`.

#![cfg(test)]

use futures_util::FutureExt as _;
use rstest::rstest;
use semaffore_core::Command;
use semaffore_testhelpers::alice_in;
use semaffore_valkey::{LoadGate, slot_of};

#[rstest]
#[case::reply(&[], true)]
#[case::refused_to_the_user(&["NOPERM"], true)]
#[case::moved(&["MOVED"], false)]
#[case::ask(&["ASK"], false)]
#[case::cluster_down(&["CLUSTERDOWN"], false)]
fn probed(#[case] codes: &[&str], #[case] answers: bool) {
    assert_eq!(
        semaffore_valkey::probed(codes.iter().copied()).answers(),
        answers
    );
}

fn exists(key: &str) -> Command {
    Command::Exists {
        key: key.to_owned(),
    }
}

/// A probe is of the kind of the lookup, on its slot, and is never one of the lookups of the request.
#[rstest]
#[case::set_layout(alice_in("semaphore:segment:{vip}"))]
#[case::existence_of_a_set(exists("semaphore:segment:{vip}"))]
#[case::keys_layout(exists("semaphore:segment:vip:alice"))]
#[case::a_closing_brace_in_the_id(exists("semaphore:segment:vip:a}b"))]
#[case::an_opening_brace_in_the_id(exists("semaphore:segment:vip:a{b"))]
#[case::an_empty_tag_in_the_id(exists("semaphore:segment:vip:a{}b"))]
#[case::braces_after_an_empty_tag(exists("semaphore:segment:vip:{}{x}"))]
#[case::a_tag_in_the_id(exists("semaphore:segment:vip:{x}y"))]
#[case::an_unclosed_brace_in_the_id(exists("semaphore:segment:vip:user{1"))]
#[case::trailing_empty_braces_in_the_id(exists("semaphore:segment:vip:user{}"))]
fn probe_of(#[case] lookup: Command) {
    let key = |command: &Command| match command {
        Command::Members { key, .. } | Command::Exists { key } => key.clone(),
    };
    let probe = semaffore_valkey::probe_of(&lookup).unwrap();
    assert_ne!(probe, lookup);
    assert_eq!(
        std::mem::discriminant(&probe),
        std::mem::discriminant(&lookup)
    );
    assert_eq!(slot_of(&key(&probe)), slot_of(&key(&lookup)));
    assert!(key(&probe).starts_with("semaphore:segment:"));
}

/// The claim on the read of the slots waits for the read that runs.
#[rstest]
fn claim_after_running() {
    let gate = LoadGate::default();
    assert!(gate.claim_now());
    let mut next = Box::pin(gate.claim_after_running());
    assert!((&mut next).now_or_never().is_none());
    gate.finish();
    assert!(next.now_or_never().is_some());
    assert!(!gate.claim_now(), "the one that waited holds it");
}

#[rstest]
#[case::moved("MOVED", true)]
#[case::ask("ASK", true)]
#[case::cluster_down("CLUSTERDOWN", true)]
#[case::refused("NOPERM", false)]
#[case::lower_case("moved", false)]
fn no_primary(#[case] code: &str, #[case] want: bool) {
    assert_eq!(semaffore_valkey::no_primary(code), want);
}

#[rstest]
#[case::free(false, true)]
#[case::held(true, false)]
fn claim_now(#[case] held: bool, #[case] want: bool) {
    let gate = LoadGate::default();
    if held {
        assert!(gate.claim_now());
    }
    assert_eq!(gate.claim_now(), want);
}

/// Whether the claim is free after it was given back.
#[rstest]
#[case::held(true)]
#[case::not_held(false)]
fn finish(#[case] held: bool) {
    let gate = LoadGate::default();
    if held {
        assert!(gate.claim_now());
    }
    gate.finish();
    assert!(gate.claim_now());
}
