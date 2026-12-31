use rstest::rstest;
use semaffore_testhelpers::word_of;
use std::sync::atomic::Ordering;
use std::sync::{Arc, PoisonError};

use semaffore_core::{Readiness, SetSource, SourceError};
use semaffore_testhelpers::{capture_logs, test_timeout};

use crate::common::{
    Double, Hand, KEYED_SET, ONE, OTHER_KEY, Rig, SEGMENTS, SERVED_KEY, SET, THIRD_KEY, TWO, keyed,
    with_key,
};

struct LoserServesCase {
    /// The losing flag set and the winner; `$KEY` is the loser's own API key, `$OTHER` another one.
    loser: &'static str,
    winner: &'static str,
    /// The flag files of the loser while it loses, when its definition changes then.
    losing: Option<&'static str>,
    same_place: bool,
    /// The flags of the loser once the winner is gone; none when it serves nothing.
    want: Option<usize>,
}

const OWN_SET: &str = "name: z\napiKeys: [$KEY]\nflags:\n  - key: f.yaml\n  - key: g.yaml\n";

const PUBLIC_LOSER_SET: &str = "name: z\npublic: true\nflags:\n  - key: f.yaml\n  - key: g.yaml\n";

/// A lost name or public flag key is a lost claim like a lost API key, also between two flag sets of one place: once the
/// winner is gone and the flag file cannot be used, the loser serves what it served before the loss, whatever its
/// definition said while it lost (semaphore `choose`, `serveLastGood`).
#[rstest]
#[case::a_name_to_another_place(LoserServesCase {
    loser: OWN_SET,
    winner: "name: z\napiKeys: [$OTHER]\nflags:\n  - key: w.yaml\n",
    losing: None,
    same_place: false,
    want: Some(2),
})]
#[case::a_name_in_one_place(LoserServesCase {
    loser: OWN_SET,
    winner: "name: z\napiKeys: [$OTHER]\nflags:\n  - key: w.yaml\n",
    losing: None,
    same_place: true,
    // each file keeps its own content: the loser's, never the winner's flags under the loser's key
    want: Some(2),
})]
#[case::an_api_key_in_one_place(LoserServesCase {
    loser: OWN_SET,
    winner: "name: w\napiKeys: [$KEY]\nflags:\n  - key: w.yaml\n",
    losing: None,
    same_place: true,
    want: Some(2),
})]
#[case::a_public_flag_key_to_another_place(LoserServesCase {
    loser: PUBLIC_LOSER_SET,
    winner: "name: w\npublic: true\nflags:\n  - key: w.yaml\n",
    losing: None,
    same_place: false,
    want: Some(2),
})]
#[case::a_file_that_the_losing_definition_leaves_out(LoserServesCase {
    loser: OWN_SET,
    winner: "name: w\napiKeys: [$KEY]\nflags:\n  - key: w.yaml\n",
    losing: Some("name: z\napiKeys: [$KEY]\nflags:\n  - key: f.yaml\n"),
    same_place: false,
    // the whole content from before the loss, the file that was left out included
    want: Some(2),
})]
#[tokio::test(flavor = "multi_thread")]
async fn a_loser_serves_the_content_from_before_the_loss(#[case] case: LoserServesCase) {
    let text = |set: &str| {
        set.replace("$KEY", &word_of(SERVED_KEY))
            .replace("$OTHER", &word_of(OTHER_KEY))
    };
    let other = ONE.replace("one", "other");
    let loser = Double::new(&text(case.loser), ONE);
    loser.put("g.yaml", &other);
    let first = Double::new("name: y\npublic: true\nflags:\n  - key: y.yaml\n", ONE);
    first.put("y.yaml", &ONE.replace("one", "y"));
    let doubles = if case.same_place {
        vec![Arc::clone(&loser)]
    } else {
        vec![Arc::clone(&first), Arc::clone(&loser)]
    };
    let winner = Arc::clone(&doubles[0]);
    let rig = Rig::start(&doubles);
    rig.passes(u64::try_from(doubles.len()).unwrap_or_default())
        .await;
    assert_eq!(rig.serves("z"), Some(2), "served");
    // the winner is the smaller object key, for a winner in the same place
    // its flag key is one of the loser's, which two public flag sets claim
    winner.put("w.yaml", ONE);
    winner.put("sets/a.yaml", &text(case.winner));
    // the claim is taken before the loser changes: what it holds from here on is never served
    rig.all_read(&doubles).await;
    loser.put("g.yaml", &other.replace("other", "changed"));
    loser.put("f.yaml", TWO);
    if let Some(losing) = case.losing {
        loser.put("sets/x.yaml", &text(losing));
    }
    rig.all_read(&doubles).await;
    loser.put("f.yaml", "{");
    loser.put("g.yaml", "{");
    rig.all_read(&doubles).await;
    winner.files().remove("sets/a.yaml");
    rig.all_read(&doubles).await;
    assert_eq!(rig.serves("z"), case.want);
    rig.stopped().await;
}

/// A lane that finishes before an earlier place has published its claim is served until it does, so what it served then
/// is what it keeps.
#[rstest]
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_build_served_before_an_earlier_place_claims_is_kept() {
    let z = format!(
        "name: z\napiKeys: [{}]\nflags:\n  - key: f.yaml\n",
        word_of(OTHER_KEY)
    );
    let doubles = [Double::new(&keyed("x"), ONE), Double::new(&z, ONE)];
    let rig = Rig::start(&doubles);
    rig.passes(2).await;
    // the earlier place is inside a pass that will find the claim
    doubles[0].block.store(true, Ordering::SeqCst);
    loop {
        let before = *rig.status.subscribe().borrow();
        rig.schedule.tick();
        tokio::select! {
            () = doubles[0].parked() => break,
            () = rig.passes(before.saturating_add(1)) => {}
        }
    }
    doubles[1].put("f.yaml", TWO);
    rig.tick_until("the later place serves", || rig.serves("z") == Some(2))
        .await;
    doubles[0].put("sets/x.yaml", &format!("{}#\n", keyed("z")));
    doubles[0].let_go();
    rig.tick_until("the earlier place has the name", || {
        rig.serves("z") == Some(1)
    })
    .await;
    doubles[1].put("f.yaml", "{");
    rig.all_read(&doubles).await;
    doubles[0].files().remove("sets/x.yaml");
    rig.all_read(&doubles).await;
    assert_eq!(rig.serves("z"), Some(2), "what was served before the loss");
    rig.stopped().await;
}

/// One thing that a pass holds from before a loss.
struct Overlap {
    /// The entries of the losing flag set.
    entries: &'static str,
    /// The files of the losing place at the start, and the ones that change while it loses.
    first: Vec<(&'static str, String)>,
    newer: Vec<(&'static str, String)>,
    /// What the running pass cannot use: a flag file that is not valid, or a prefix that cannot be listed.
    broken: Option<&'static str>,
    denied: Option<&'static str>,
    /// Whether the losing flag set serves the newer content.
    is_newer: fn(&Rig) -> bool,
}

/// `flags` under two other flag keys.
fn under_other_keys(flags: &str) -> String {
    flags.replace("one:", "other:").replace("two:", "more:")
}

/// A pass that was running when the claim was released does not know what the release served: none of what it holds
/// from before the loss replaces that, whether it is a flag file, a flag file listing or a segment provider.
#[rstest]
#[case::a_flag_file(Overlap {
    entries: "flags:\n  - key: f.yaml\n  - key: g.yaml\n",
    first: vec![("g.yaml", under_other_keys(ONE))],
    newer: vec![
        ("f.yaml", TWO.to_owned()),
        ("g.yaml", under_other_keys(TWO)),
    ],
    broken: Some("f.yaml"),
    denied: None,
    is_newer: |rig| rig.serves("z") == Some(4),
})]
#[case::a_flag_file_listing(Overlap {
    entries: "flags:\n  - prefix: fl/\n",
    first: vec![("fl/f.yaml", ONE.to_owned())],
    newer: vec![("fl/g.yaml", under_other_keys(ONE))],
    broken: None,
    denied: Some("fl/"),
    is_newer: |rig| rig.serves("z") == Some(2),
})]
#[case::a_segment_provider(Overlap {
    entries: "flags:\n  - key: f.yaml\nsegments:\n  - prefix: seg/\n",
    first: vec![("seg/s.yaml", SEGMENTS.replace("name: s", "name: before"))],
    newer: vec![("seg/s.yaml", SEGMENTS.to_owned())],
    broken: None,
    denied: Some("seg/"),
    is_newer: |rig| rig.segmented("z"),
})]
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_pass_that_overlaps_a_release_puts_no_older_content_back(#[case] case: Overlap) {
    let z = format!(
        "name: z\napiKeys: [{}]\n{}",
        word_of(OTHER_KEY),
        case.entries
    );
    let doubles = [Double::new(&keyed("x"), ONE), Double::new(&z, ONE)];
    for (key, text) in &case.first {
        doubles[1].put(key, text);
    }
    let rig = Rig::start(&doubles);
    rig.passes(2).await;
    let three = format!("{TWO}{}", ONE.replace("one:", "three:"));
    doubles[0].put("w.yaml", &three);
    doubles[0].put(
        "sets/x.yaml",
        &format!("{}#\n", keyed("z").replace("f.yaml", "w.yaml")),
    );
    rig.tick_until("the later place loses", || rig.serves("z") == Some(3))
        .await;
    rig.all_read(&doubles).await;
    for (key, text) in &case.newer {
        doubles[1].put(key, text);
    }
    rig.all_read(&doubles).await;
    if let Some(file) = case.broken {
        doubles[1].put(file, "{");
    }
    *doubles[1]
        .denied
        .lock()
        .unwrap_or_else(PoisonError::into_inner) = case.denied;
    doubles[1].block.store(true, Ordering::SeqCst);
    loop {
        let before = *rig.status.subscribe().borrow();
        rig.schedule.tick();
        tokio::select! {
            () = doubles[1].parked() => break,
            () = rig.passes(before.saturating_add(1)) => {}
        }
    }
    doubles[0].files().remove("sets/x.yaml");
    rig.tick_until("the winner is gone", || (case.is_newer)(&rig))
        .await;
    let before = *rig.status.subscribe().borrow();
    doubles[1].let_go();
    rig.passes(before.saturating_add(1)).await;
    assert!((case.is_newer)(&rig), "the pass that overlapped");
    rig.all_read(&doubles).await;
    assert!((case.is_newer)(&rig), "the passes after it");
    rig.stopped().await;
}

struct CutPassCase {
    /// Whether the losing flag set was served before it lost.
    served: bool,
    /// How the read of the changed flag set file fails in the cut pass, when it does.
    set_file: Option<fn() -> SourceError>,
    want: Option<usize>,
}

/// A pass that the request limit cuts keeps the last full read of a losing flag set: once the winner goes, that read
/// is served, as semaphore serves the last version it read in full.
#[rstest]
#[case::a_set_that_was_served(CutPassCase { served: true, set_file: None, want: Some(2) })]
#[case::a_set_that_was_never_served(CutPassCase { served: false, set_file: None, want: Some(2) })]
#[case::served_and_the_set_file_read_is_throttled(CutPassCase {
    served: true,
    set_file: Some(|| SourceError::Throttled),
    want: Some(2),
})]
#[case::never_served_and_the_set_file_read_is_throttled(CutPassCase {
    served: false,
    set_file: Some(|| SourceError::Throttled),
    want: Some(2),
})]
#[case::served_the_set_file_read_failed(CutPassCase {
    served: true,
    set_file: Some(|| SourceError::failed("down")),
    want: Some(1),
})]
#[case::never_served_the_set_file_read_failed(CutPassCase {
    served: false,
    set_file: Some(|| SourceError::failed("down")),
    want: None,
})]
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_cut_pass_keeps_the_last_full_read_of_a_losing_set(#[case] case: CutPassCase) {
    let z = format!(
        "name: z\napiKeys: [{}]\nflags:\n  - key: f.yaml\n",
        word_of(OTHER_KEY)
    );
    let three = format!("{TWO}{}", ONE.replace("one:", "three:"));
    let winner = format!("{}#\n", keyed("z").replace("f.yaml", "w.yaml"));
    let first = if case.served {
        keyed("x")
    } else {
        winner.clone()
    };
    let doubles = [Double::new(&first, ONE), Double::new(&z, ONE)];
    doubles[0].put("w.yaml", &three);
    // the set that was never served comes only once the winner has the name
    if !case.served {
        doubles[1].files().remove("sets/x.yaml");
    }
    let rig = Rig::start(&doubles);
    rig.all_read(&doubles).await;
    doubles[0].put("sets/x.yaml", &winner);
    rig.tick_until("the later place loses", || rig.serves("z") == Some(3))
        .await;
    doubles[1].put("sets/x.yaml", &z);
    rig.all_read(&doubles).await;
    doubles[1].put("f.yaml", TWO);
    rig.all_read(&doubles).await;
    // the next version is not read: the request limit cuts the pass. Every change comes while the pass of that place is
    // held in its listing: a pass that is cut keeps its listing for the next ones, so a flag set file that changed
    // after it is not read
    rig.hold_pass(&doubles[1]).await;
    *doubles[1]
        .read_fails
        .lock()
        .unwrap_or_else(PoisonError::into_inner) = Some(|| SourceError::Throttled);
    doubles[1].put("f.yaml", &three);
    if case.set_file.is_some() {
        *doubles[1]
            .set_fails
            .lock()
            .unwrap_or_else(PoisonError::into_inner) = case.set_file;
        doubles[1].put("sets/x.yaml", &format!("{z}#\n"));
    }
    doubles[1].let_go();
    // the request limit then holds the listing of that place back too: only the winner's place is waited for
    rig.read_failed(&doubles[1]).await;
    rig.all_read(&doubles[..1]).await;
    doubles[0].files().remove("sets/x.yaml");
    rig.all_read(&doubles[..1]).await;
    assert_eq!(rig.serves("z"), case.want);
    rig.stopped().await;
}

struct RefusedFileCase {
    /// Whether the losing flag set was served before it lost.
    served: bool,
    want: Option<usize>,
}

/// A flag set file that is refused while its set loses a claim publishes nothing that was read while losing: once the
/// winner goes, the set serves what it served before the loss, and a set that was never served serves nothing
/// (semaphore `assignClaims`: a refused file has no current version, so only its last good one stands).
#[rstest]
#[case::a_set_that_was_served(RefusedFileCase { served: true, want: Some(1) })]
#[case::a_set_that_was_never_served(RefusedFileCase { served: false, want: None })]
#[tokio::test(flavor = "multi_thread")]
async fn a_refused_file_of_a_losing_set_serves_nothing_read_while_losing(
    #[case] case: RefusedFileCase,
) {
    let z = format!(
        "name: z\napiKeys: [{}]\nflags:\n  - key: f.yaml\n",
        word_of(OTHER_KEY)
    );
    let three = format!("{TWO}{}", ONE.replace("one:", "three:"));
    let winner = format!("{}#\n", keyed("z").replace("f.yaml", "w.yaml"));
    let first = if case.served {
        keyed("x")
    } else {
        winner.clone()
    };
    let doubles = [Double::new(&first, ONE), Double::new(&z, ONE)];
    doubles[0].put("w.yaml", &three);
    // the set that was never served comes only once the winner has the name
    if !case.served {
        doubles[1].files().remove("sets/x.yaml");
    }
    let rig = Rig::start(&doubles);
    rig.all_read(&doubles).await;
    doubles[0].put("sets/x.yaml", &winner);
    rig.tick_until("the later place loses", || rig.serves("z") == Some(3))
        .await;
    doubles[1].put("sets/x.yaml", &z);
    rig.all_read(&doubles).await;
    doubles[1].put("f.yaml", TWO);
    rig.all_read(&doubles).await;
    // a leading slash is refused
    doubles[1].put("sets/x.yaml", &z.replace("key: f.yaml", "key: /f.yaml"));
    rig.all_read(&doubles).await;
    doubles[0].files().remove("sets/x.yaml");
    rig.all_read(&doubles).await;
    assert_eq!(rig.serves("z"), case.want);
    rig.stopped().await;
}

/// A failed pass says again what its lane delivered last. A build that was served and committed since is not told as
/// one that no merge has served: a new place takes over that build, not what was served before it.
#[rstest]
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_failed_pass_after_a_commit_hands_on_what_was_served() {
    let z = format!(
        "name: z\napiKeys: [{}]\nflags:\n  - key: f.yaml\n",
        word_of(OTHER_KEY)
    );
    let three = format!("{TWO}{}", ONE.replace("one:", "three:"));
    let doubles = [Double::new(&keyed("x"), ONE), Double::new(&z, ONE)];
    doubles[0].put("w.yaml", &three);
    let rig = Rig::start(&doubles);
    rig.passes(2).await;
    doubles[1].put("f.yaml", TWO);
    rig.tick_until("the newer content is served", || rig.serves("z") == Some(2))
        .await;
    // the later place is held inside its next pass, and a winner claims the name meanwhile
    rig.hold_pass(&doubles[1]).await;
    doubles[0].put(
        "sets/x.yaml",
        &format!("{}#\n", keyed("z").replace("f.yaml", "w.yaml")),
    );
    rig.tick_until("the later place loses", || rig.serves("z") == Some(3))
        .await;
    // the held pass fails: released into a panic, so no tick of the bound that both places share is needed
    doubles[1].block.store(false, Ordering::SeqCst);
    doubles[1].panics.store(true, Ordering::SeqCst);
    rig.end_pass(&doubles[1]).await;
    doubles[1].panics.store(false, Ordering::SeqCst);
    // the new place hangs in its first listing
    doubles[1].hang.store(true, Ordering::SeqCst);
    let held = *doubles[1].parked.borrow();
    // a new place for the second source, which never reads it
    rig.sources.send_replace(vec![
        SetSource {
            connection: "c0".to_owned(),
            prefix: "sets/".to_owned(),
        },
        SetSource {
            connection: "c1".to_owned(),
            prefix: "sets".to_owned(),
        },
    ]);
    let mut parked = doubles[1].parked.subscribe();
    let taken_over = tokio::time::timeout(test_timeout(), parked.wait_for(|n| *n > held))
        .await
        .is_ok_and(|waited| waited.is_ok());
    assert!(taken_over, "the new place reads");
    doubles[0].files().remove("sets/x.yaml");
    rig.tick_until("the winner is gone", || rig.serves("z") != Some(3))
        .await;
    assert_eq!(rig.serves("z"), Some(2), "what was served last");
    rig.stopped().await;
}

impl Rig {
    /// Tick until two flag file reads of `double` failed: a lane delivers a pass before it starts the next one, so the
    /// first pass that a failure cut has then been told.
    async fn read_failed(&self, double: &Double) {
        self.tick_until("a read failed", || {
            double.failed_reads.load(Ordering::SeqCst) > 1
        })
        .await;
    }

    /// Tick until the pass of the place of `double` is inside its listing, and hold it there.
    pub(crate) async fn hold_pass(&self, double: &Double) {
        double.block.store(true, Ordering::SeqCst);
        loop {
            let before = *self.status.subscribe().borrow();
            self.schedule.tick();
            tokio::select! {
                () = double.parked() => break,
                () = self.passes(before.saturating_add(1)) => {}
            }
        }
    }

    /// Let the held pass of `double` end.
    pub(crate) async fn end_pass(&self, double: &Double) {
        let before = *self.status.subscribe().borrow();
        double.let_go();
        self.passes(before.saturating_add(1)).await;
    }

    /// Tick until the place of each double has ended a pass that started after this call: it listed twice more, and a
    /// lane starts a pass only once the one before is delivered. A count of passes alone may all be of one place.
    pub(crate) async fn all_read(&self, doubles: &[Arc<Double>]) {
        let want: Vec<u64> = doubles
            .iter()
            .map(|d| d.lists().saturating_add(2))
            .collect();
        self.tick_until("every place read", || {
            doubles
                .iter()
                .zip(&want)
                .all(|(d, want)| d.lists() >= *want)
        })
        .await;
    }
}

/// A place whose winner `z` has the name, three flags and the key `SERVED_KEY`.
fn winner_of_z() -> Arc<Double> {
    let winner = Double::new(&with_key("z", SERVED_KEY, "w.yaml"), ONE);
    let three = format!("{TWO}{}", ONE.replace("one:", "three:"));
    winner.put("w.yaml", &three);
    winner
}

struct ChildFileCase {
    /// The entries of the first and of the second flag set file.
    first: &'static str,
    second: &'static str,
    /// The shared child file that is broken.
    child: &'static str,
    /// The flags the second file serves once the first one is gone.
    want: Option<usize>,
}

/// Two flag set files of one place may name one flag set and one child file. What one of them was served with never
/// stands in for a child file that the other cannot use: its API keys would get the flags or segments of the first.
#[rstest]
#[case::a_flag_file(ChildFileCase {
    first: "flags:\n  - key: f.yaml\n",
    second: "flags:\n  - key: f.yaml\n  - key: g.yaml\n",
    child: "f.yaml",
    want: Some(1),
})]
#[case::a_segments_file(ChildFileCase {
    first: "flags:\n  - key: f.yaml\nsegments:\n  - key: seg/s.yaml\n",
    second: "flags:\n  - key: g.yaml\nsegments:\n  - key: seg/s.yaml\n",
    child: "seg/s.yaml",
    want: None,
})]
#[tokio::test(flavor = "multi_thread")]
async fn a_child_file_never_stands_in_for_another_flag_set_file(#[case] case: ChildFileCase) {
    let set = |key: &str, entries: &str| format!("name: z\napiKeys: [{}]\n{entries}", word_of(key));
    let double = Double::new(&set(SERVED_KEY, case.second), ONE);
    double.put("sets/a.yaml", &set(OTHER_KEY, case.first));
    double.put("g.yaml", &ONE.replace("one:", "other:"));
    double.put("seg/s.yaml", SEGMENTS);
    let rig = Rig::start(&[Arc::clone(&double)]);
    rig.passes(1).await;
    assert!(rig.serves("z").is_some(), "the first file");
    double.put(case.child, "{");
    rig.all_read(&[Arc::clone(&double)]).await;
    double.files().remove("sets/a.yaml");
    rig.all_read(&[Arc::clone(&double)]).await;
    assert_eq!(rig.serves("z"), case.want);
    rig.stopped().await;
}

/// A build that loses a claim keeps its own segment provider: once it is served, a later listing that fails keeps that
/// one, not one that an overlapping pass made and never served.
#[rstest]
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_released_build_keeps_its_own_segment_provider() {
    let z = format!(
        "name: z\napiKeys: [{}]\nflags:\n  - key: f.yaml\nsegments:\n  - prefix: seg/\n",
        word_of(OTHER_KEY)
    );
    let doubles = [winner_of_z(), Double::new(&z, ONE)];
    doubles[1].files().remove("sets/x.yaml");
    doubles[1].put("seg/s.yaml", SEGMENTS);
    let rig = Rig::start(&doubles);
    rig.passes(2).await;
    doubles[1].put("sets/x.yaml", &z);
    rig.all_read(&doubles).await;
    rig.hold_pass(&doubles[1]).await;
    doubles[1].put("f.yaml", "{");
    doubles[1].put("seg/s.yaml", &SEGMENTS.replace("name: s", "name: before"));
    doubles[0].files().remove("sets/x.yaml");
    rig.tick_until("the winner is gone", || rig.segmented("z"))
        .await;
    rig.end_pass(&doubles[1]).await;
    *doubles[1]
        .denied
        .lock()
        .unwrap_or_else(PoisonError::into_inner) = Some("seg/");
    doubles[1].put("f.yaml", TWO);
    for _ in 0..3 {
        let next = rig.status.subscribe().borrow().saturating_add(1);
        rig.schedule.tick();
        rig.passes(next).await;
    }
    // semaphore keeps the last good version while a prefix cannot be listed: the new flags wait for the listing
    assert_eq!(rig.serves("z"), Some(1), "the version that was served");
    assert!(
        rig.segmented("z"),
        "the segments of the build that was served"
    );
    *doubles[1]
        .denied
        .lock()
        .unwrap_or_else(PoisonError::into_inner) = None;
    rig.tick_until("the new flags are served", || rig.serves("z") == Some(2))
        .await;
    rig.stopped().await;
}

/// A release during a pass gives the losing set its content back, not its turn: a flag set file that the pass found
/// invalid still yields its API key to a readable one.
#[rstest]
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_release_during_a_pass_leaves_an_invalid_file_yielding() {
    let doubles = [
        Double::new(&keyed("x"), ONE),
        Double::new(&with_key("z", OTHER_KEY, "f.yaml"), ONE),
        Double::new(&keyed("v"), ONE),
    ];
    let rig = Rig::start(&doubles);
    rig.passes(3).await;
    doubles[1].put("f.yaml", TWO);
    doubles[1].put("sets/x.yaml", &format!("{}#\n", keyed("z")));
    rig.tick_until("the second place loses", || rig.serves("z").is_none())
        .await;
    rig.all_read(&doubles).await;
    rig.hold_pass(&doubles[1]).await;
    doubles[1].put("sets/x.yaml", "{");
    doubles[0].files().remove("sets/x.yaml");
    rig.tick_until("the key is free", || rig.serves("z") == Some(2))
        .await;
    rig.end_pass(&doubles[1]).await;
    assert_eq!(rig.serves("z"), None, "the invalid file yields");
    assert_eq!(rig.serves("v"), Some(1), "to the readable one");
    rig.stopped().await;
}

struct ReleaseDuringCase {
    /// Whether the losing flag set was served before it lost.
    served: bool,
    /// What changes while the pass is held.
    changes: Vec<(&'static str, String)>,
    want: usize,
}

/// A release during a pass that ends with only a fallback, or with nothing to serve, keeps the released build served.
#[rstest]
#[case::new_api_keys_and_a_flag_file_that_is_not_valid(ReleaseDuringCase {
    served: true,
    changes: vec![
        (
            "sets/x.yaml",
            format!("{}##\n", with_key("z", THIRD_KEY, "f.yaml")),
        ),
        ("f.yaml", "{".to_owned()),
    ],
    want: 2,
})]
#[case::never_served_its_flag_set_file_is_not_valid_now(ReleaseDuringCase {
    served: false,
    changes: vec![("sets/x.yaml", "{".to_owned())],
    want: 1,
})]
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_release_during_a_pass_with_only_a_fallback_keeps_the_released_build(
    #[case] case: ReleaseDuringCase,
) {
    let z = with_key("z", OTHER_KEY, "f.yaml");
    let doubles = [winner_of_z(), Double::new(&z, ONE)];
    let winner = with_key("z", SERVED_KEY, "w.yaml");
    if case.served {
        doubles[0].files().remove("sets/x.yaml");
    } else {
        doubles[1].files().remove("sets/x.yaml");
    }
    let rig = Rig::start(&doubles);
    rig.passes(2).await;
    if case.served {
        doubles[0].put("sets/x.yaml", &winner);
        rig.tick_until("the later place loses", || rig.serves("z") == Some(3))
            .await;
        doubles[1].put("f.yaml", TWO);
    } else {
        doubles[1].put("sets/x.yaml", &z);
    }
    rig.all_read(&doubles).await;
    rig.hold_pass(&doubles[1]).await;
    for (key, text) in &case.changes {
        doubles[1].put(key, text);
    }
    doubles[0].files().remove("sets/x.yaml");
    rig.tick_until("the winner is gone", || rig.serves("z") == Some(case.want))
        .await;
    rig.end_pass(&doubles[1]).await;
    assert_eq!(rig.serves("z"), Some(case.want));
    rig.stopped().await;
}

/// A new build under other API keys that overlaps a release hands on the released build, not what was served before it.
#[rstest]
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_held_build_hands_on_what_the_release_served() {
    let doubles = [
        Double::new(&keyed("x"), ONE),
        Double::new(&with_key("z", OTHER_KEY, "f.yaml"), ONE),
    ];
    doubles[0].put("sets/y.yaml", &with_key("y", THIRD_KEY, "f.yaml"));
    let rig = Rig::start(&doubles);
    rig.passes(2).await;
    doubles[1].put("f.yaml", TWO);
    doubles[1].put("sets/x.yaml", &format!("{}#\n", keyed("z")));
    rig.tick_until("the later place loses", || rig.serves("z").is_none())
        .await;
    rig.all_read(&doubles).await;
    rig.hold_pass(&doubles[1]).await;
    let third = format!("{}##\n", with_key("z", THIRD_KEY, "f.yaml"));
    doubles[1].put("sets/x.yaml", &third);
    doubles[1].put("f.yaml", &format!("{TWO}{}", ONE.replace("one:", "three:")));
    doubles[0].files().remove("sets/x.yaml");
    rig.tick_until("the key is free", || rig.serves("z") == Some(2))
        .await;
    rig.end_pass(&doubles[1]).await;
    assert_eq!(rig.serves("z"), None, "the new key is of another set");
    doubles[1].hang.store(true, Ordering::SeqCst);
    rig.sources.send_replace(vec![
        SetSource {
            connection: "c0".to_owned(),
            prefix: "sets/".to_owned(),
        },
        SetSource {
            connection: "c1".to_owned(),
            prefix: "sets".to_owned(),
        },
    ]);
    let mut parked = doubles[1].parked.subscribe();
    let taken_over = tokio::time::timeout(test_timeout(), parked.wait_for(|n| *n >= 2))
        .await
        .is_ok_and(|waited| waited.is_ok());
    assert!(taken_over, "the new place reads");
    doubles[0].files().remove("sets/y.yaml");
    rig.tick_until("the other set is gone", || rig.serves("z").is_some())
        .await;
    assert_eq!(rig.serves("z"), Some(2), "what was served last");
    rig.stopped().await;
}

/// A build that a cut pass says again has the API keys of the definition on what a new place takes over too: a key that
/// was rotated out serves nothing there.
#[rstest]
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_last_read_hands_on_the_current_api_keys() {
    let z = format!(
        "name: z\napiKeys: [{}]\nflags:\n  - key: f.yaml\n",
        word_of(OTHER_KEY)
    );
    let rotated = z.replace(&word_of(OTHER_KEY), &word_of(THIRD_KEY));
    let doubles = [Double::new(&keyed("x"), ONE), Double::new(&z, ONE)];
    doubles[0].put("w.yaml", ONE);
    let rig = Rig::start(&doubles);
    rig.all_read(&doubles).await;
    doubles[0].put(
        "sets/x.yaml",
        &format!("{}#\n", keyed("z").replace("f.yaml", "w.yaml")),
    );
    let held = |key: &str| rig.registry.load().resolve(&word_of(key)).is_some();
    rig.tick_until("the later place loses", || !held(OTHER_KEY))
        .await;
    doubles[1].put("f.yaml", TWO);
    rig.all_read(&doubles).await;
    // the key is rotated in a pass that the request limit cuts. Every change comes while the pass of that place is held in
    // its listing: a pass that is cut keeps its listing, and would never read a flag set file that changed after it
    rig.hold_pass(&doubles[1]).await;
    *doubles[1]
        .read_fails
        .lock()
        .unwrap_or_else(PoisonError::into_inner) = Some(|| SourceError::Throttled);
    doubles[1].put("sets/x.yaml", &format!("{rotated}#\n"));
    doubles[1].put("f.yaml", &format!("{TWO}#\n"));
    doubles[1].let_go();
    rig.read_failed(&doubles[1]).await;
    rig.all_read(&doubles[..1]).await;
    // a new place for the second source, which never reads it
    doubles[1].fail.store(true, Ordering::SeqCst);
    let before = *rig.status.subscribe().borrow();
    rig.sources.send_replace(vec![
        SetSource {
            connection: "c0".to_owned(),
            prefix: "sets/".to_owned(),
        },
        SetSource {
            connection: "c1".to_owned(),
            prefix: "sets".to_owned(),
        },
    ]);
    rig.passes(before.saturating_add(2)).await;
    doubles[0].files().remove("sets/x.yaml");
    rig.tick_until("the winner is gone", || !held(SERVED_KEY))
        .await;
    assert!(!held(OTHER_KEY), "the rotated-out key serves nothing");
    assert!(held(THIRD_KEY), "the set is served under its current key");
    rig.stopped().await;
}

struct PublicFlagCase {
    public_at_first: bool,
    /// The reload changes the flag file too; without it only the flag set file changes.
    flags_change: bool,
}

/// semaphore `notePublic`: a flag set served without a key is named, at the start and when a reload makes it public.
#[rstest]
#[case::public_at_the_start(PublicFlagCase { public_at_first: true, flags_change: true })]
#[case::made_public_by_a_reload(PublicFlagCase { public_at_first: false, flags_change: true })]
#[case::made_public_by_a_change_of_its_keys_alone(PublicFlagCase {
    public_at_first: false,
    flags_change: false,
})]
#[tokio::test]
async fn a_public_flag_set_is_named_at_the_start_and_when_it_becomes_public(
    #[case] case: PublicFlagCase,
) {
    const TOLD: &str = "flag set is served without an API key (public)";
    let logs = capture_logs();
    let first = if case.public_at_first {
        SET.to_owned()
    } else {
        keyed("x")
    };
    let double = Double::new(&first, ONE);
    let rig = Rig::start(&[Arc::clone(&double)]);
    rig.passes(1).await;
    let at_start = usize::from(case.public_at_first);
    assert_eq!(logs.lines_with(TOLD), at_start, "start");
    rig.schedule.tick();
    rig.passes(2).await;
    assert_eq!(logs.lines_with(TOLD), at_start, "unchanged");
    double.put("sets/x.yaml", SET);
    if case.flags_change {
        double.put("f.yaml", TWO);
    }
    rig.schedule.tick();
    rig.passes(3).await;
    assert_eq!(logs.lines_with(TOLD), at_start.saturating_add(1), "changed");
    let told = logs.text();
    let named = told.lines().filter(|line| line.contains(TOLD));
    for line in named {
        assert!(line.contains("c0/sets/x.yaml"), "{line}");
        assert!(line.contains("flagSet=x"), "{line}");
    }
    assert!(!told.contains(&word_of(SERVED_KEY)), "a key");
    rig.stopped().await;
}

struct RefusedFlagCase {
    set: &'static str,
    want: Readiness,
    invalid: usize,
    /// Two places hold the file.
    overlap: bool,
}

/// semaphore `Readiness.state` and `/info` `invalidCount`: a refused flag set file is degraded, also when nothing else
/// is served.
#[rstest]
#[case::served(RefusedFlagCase {
    set: SET,
    want: Readiness::Ready("serving"),
    invalid: 0,
    overlap: false,
})]
#[case::neither_keys_nor_public(RefusedFlagCase {
    set: KEYED_SET,
    want: Readiness::Ready("degraded"),
    invalid: 1,
    overlap: false,
})]
#[case::one_refused_file_in_two_places(RefusedFlagCase {
    set: KEYED_SET,
    want: Readiness::Ready("degraded"),
    invalid: 1,
    overlap: true,
})]
#[tokio::test]
async fn a_refused_flag_set_file_is_degraded_and_counted(#[case] case: RefusedFlagCase) {
    let rig = Rig::start(&[Double::new(case.set, ONE)]);
    rig.passes(1).await;
    if case.overlap {
        let place = |prefix: &str| SetSource {
            connection: "c0".to_owned(),
            prefix: prefix.to_owned(),
        };
        // two places that hold one file, as a folder inside a folder does
        rig.sources
            .send_replace(vec![place("sets/"), place("sets/x")]);
        // the report of the change itself, then each of the two places
        rig.passes(4).await;
    }
    assert_eq!(rig.status.readiness(), case.want);
    let report = rig.status.report();
    assert_eq!(report.place.invalid_count, case.invalid);
    rig.stopped().await;
}

struct FileWithCase {
    edit: &'static str,
    kept: Option<usize>,
}

/// A file with a fault of its keys and another fault, in the order semaphore finds them: its reader goes past an unknown
/// field to `apiKeys` (`DecodeSetFile`), and it checks the name before the keys (`claimsOf`).
#[rstest]
#[case::an_unknown_key_then_a_bad_entry(FileWithCase {
    edit: "name: x\nnope: 1\napiKeys: [12]\nflags:\n  - key: f.yaml\n",
    kept: None,
})]
#[case::a_bad_entry_then_an_unknown_key(FileWithCase {
    edit: "name: x\napiKeys: [12]\nnope: 1\nflags:\n  - key: f.yaml\n",
    kept: None,
})]
#[case::an_unknown_key_then_a_bad_public(FileWithCase {
    edit: "name: x\nnope: 1\npublic: \"yes\"\nflags:\n  - key: f.yaml\n",
    kept: None,
})]
#[case::a_field_twice_beside_a_bad_entry(FileWithCase {
    edit: "name: x\napiKeys: [12]\nname: x\nflags:\n  - key: f.yaml\n",
    kept: Some(1),
})]
#[case::an_unknown_key_alone(FileWithCase {
    edit: "name: x\npublic: true\nnope: 1\nflags:\n  - key: f.yaml\n",
    kept: Some(1),
})]
#[case::a_reserved_name_and_neither_keys_nor_public(FileWithCase {
    edit: "name: default\nflags:\n  - key: f.yaml\n",
    kept: Some(1),
})]
#[tokio::test]
async fn a_file_with_two_faults_is_judged_as_semaphore_judges_it(#[case] case: FileWithCase) {
    let double = Double::new(SET, ONE);
    let rig = Rig::start(&[Arc::clone(&double)]);
    rig.passes(1).await;
    double.put("sets/x.yaml", case.edit);
    rig.schedule.tick();
    rig.passes(2).await;
    assert_eq!(rig.serves("x"), case.kept);
    rig.stopped().await;
}

/// The flag set `z` with the key `key` (its words), the flag file `flags` and the segments file `segments`.
fn segmented_z(key: &str, flags: &str, segments: &str) -> String {
    format!(
        "{}segments:\n  - key: {segments}\n",
        with_key("z", key, flags)
    )
}

/// A segments file whose one segment is looked up in the store, in the set `key`.
fn looked_up(key: &str) -> String {
    format!(
        "apiVersion: semaphore/v1\nkind: Segments\nsegments:\n  - {{name: s, connection: mem, mode: lookup, key: {key}}}\n"
    )
}

/// The winner `x` in the earlier place and the loser `z` in the later one. `z` holds its own key and is served when
/// `served`, else it claims the key of `x` from the start.
fn winner_and_loser(served: bool, segments: &str) -> [Arc<Double>; 2] {
    let key = if served { OTHER_KEY } else { SERVED_KEY };
    let loser = Double::new(&segmented_z(key, "f.yaml", "seg/s.yaml"), ONE);
    loser.put("seg/s.yaml", segments);
    [Double::new(&keyed("x"), ONE), loser]
}

/// `z` now claims the key of `x`; the comment makes its file another size, which is the version of this double.
fn claim_the_key_of_x(loser: &Double, flags: &str, segments: &str) {
    loser.put(
        "sets/x.yaml",
        &format!("{}#\n", segmented_z(SERVED_KEY, flags, segments)),
    );
}

struct StoresToldCase {
    /// Whether the losing flag set was served before it lost.
    served: bool,
    /// What the store was told while the set loses, and once it stands.
    want: (&'static [&'static str], &'static [&'static str]),
}

/// The stores are told nothing of a flag set that loses a claim, and are told once when it starts to stand.
#[rstest]
#[case::a_set_that_was_never_served(StoresToldCase { served: false, want: (&[], &["losing-set"]) })]
#[case::a_served_set_whose_segments_file_changes_while_it_loses(StoresToldCase {
    served: true,
    want: (&["first"], &["first", "losing-set"]),
})]
#[tokio::test]
async fn the_stores_are_told_of_a_set_only_while_it_stands(#[case] case: StoresToldCase) {
    let first = if case.served { "first" } else { "losing-set" };
    let doubles = winner_and_loser(case.served, &looked_up(first));
    let mut hand = Hand::new(&doubles);
    hand.read(0).await;
    hand.read(1).await;
    if case.served {
        claim_the_key_of_x(&doubles[1], "f.yaml", "seg/s.yaml");
        doubles[1].put("seg/s.yaml", &looked_up("losing-set"));
    }
    for _ in 0..3 {
        hand.read(1).await;
    }
    assert_eq!(hand.serves("z"), None, "it loses");
    assert_eq!(hand.told(), case.want.0, "while it loses");
    doubles[0].files().remove("sets/x.yaml");
    hand.read(0).await;
    hand.keep(1);
    assert_eq!(hand.serves("z"), Some(1), "it stands");
    assert_eq!(hand.told(), case.want.1, "once it stands");
    for _ in 0..3 {
        hand.read(1).await;
    }
    assert_eq!(hand.told(), case.want.1, "and only once");
}

struct SetServedCase {
    /// Whether the later lane keeps its build only after the earlier place was merged.
    keeps_late: bool,
}

/// A lane that finishes before an earlier place has published its claim is served until it does, also at the start of
/// the relay, and what it served then is what it keeps (semaphore `choose`: `lastGood` is taken of every generation),
/// whether the lane keeps it before or after the earlier place is merged.
#[rstest]
#[case::kept_before_the_earlier_place_is_merged(SetServedCase { keeps_late: false })]
#[case::kept_after_the_earlier_place_is_merged(SetServedCase { keeps_late: true })]
#[tokio::test]
async fn a_set_served_before_an_earlier_place_was_first_read_is_kept(#[case] case: SetServedCase) {
    let doubles = winner_and_loser(false, &looked_up("early"));
    let mut hand = Hand::new(&doubles);
    let out = hand.pass(1).await;
    hand.merge(1, out);
    assert_eq!(hand.serves("z"), Some(1), "served first");
    if !case.keeps_late {
        hand.keep(1);
    }
    hand.read(0).await;
    assert_eq!(hand.serves("z"), None, "it loses");
    hand.keep(1);
    doubles[1].put("f.yaml", "{");
    hand.read(1).await;
    doubles[0].files().remove("sets/x.yaml");
    hand.read(0).await;
    hand.keep(1);
    hand.read(1).await;
    assert_eq!(hand.serves("z"), Some(1), "kept");
    assert_eq!(hand.told(), ["early"], "told");
}

struct WhatReleaseCase {
    /// Whether the losing lane makes a pass after the release was published and before it is merged.
    before_the_merge: bool,
}

/// A claim released while the losing place does not run: what the merge then serves is kept, with its commands told,
/// its files on `/info` and its date. The same when the release is published and not yet merged while the losing lane
/// makes a pass.
#[rstest]
#[case::the_losing_place_does_not_run(WhatReleaseCase { before_the_merge: false })]
#[case::the_release_is_published_and_not_merged_yet(WhatReleaseCase { before_the_merge: true })]
#[tokio::test]
async fn what_a_release_serves_is_kept_with_its_commands_files_and_date(
    #[case] case: WhatReleaseCase,
) {
    let files = ["flags g.yaml", "segments seg/t.yaml"];
    let doubles = winner_and_loser(true, &looked_up("first"));
    doubles[1].date("f.yaml", 1_600_000_000);
    let mut hand = Hand::new(&doubles);
    hand.read(0).await;
    hand.read(1).await;
    claim_the_key_of_x(&doubles[1], "g.yaml", "seg/t.yaml");
    doubles[1].put("g.yaml", TWO);
    doubles[1].put("seg/t.yaml", &looked_up("losing-set"));
    doubles[1].date("g.yaml", 1_700_000_000);
    hand.read(1).await;
    assert_eq!(hand.serves("z"), None, "it loses");
    doubles[0].files().remove("sets/x.yaml");
    let release = hand.pass(0).await;
    if case.before_the_merge {
        hand.read(1).await;
        assert_eq!(hand.serves("z"), None, "not merged yet");
    }
    hand.merge(0, release);
    hand.keep(0);
    hand.keep(1);
    assert_eq!(hand.serves("z"), Some(2), "served");
    assert_eq!(hand.told(), ["first", "losing-set"], "told");
    assert_eq!(hand.listed(), files, "/info");
    assert_eq!(hand.date(), Some(1_700_000_000), "date");
    // kept, not only served: a pass that cannot use the new files leaves all of it
    doubles[1].put("g.yaml", "{");
    doubles[1].put("seg/t.yaml", "{");
    hand.read(1).await;
    assert_eq!(hand.serves("z"), Some(2), "stays");
    assert_eq!(hand.told(), ["first", "losing-set"], "once");
    assert_eq!(hand.listed(), files, "/info stays");
    assert_eq!(hand.date(), Some(1_700_000_000), "date stays");
}

/// An abandoned pass says nothing of what there is: a release serves the build that the last whole pass made, and the
/// lane keeps it, also when the listing of the abandoned pass no longer had its flag set file (semaphore `carry`: a
/// stopped pass drops what its round listed).
#[rstest]
#[tokio::test]
async fn a_build_released_after_an_abandoned_pass_is_kept() {
    let doubles = winner_and_loser(true, &looked_up("first"));
    let mut hand = Hand::new(&doubles);
    hand.read(0).await;
    hand.read(1).await;
    claim_the_key_of_x(&doubles[1], "g.yaml", "seg/s.yaml");
    doubles[1].put("g.yaml", TWO);
    hand.read(1).await;
    assert_eq!(hand.serves("z"), None, "it loses");
    // the file of `z` is not listed, and the pass hangs on the flag file of another set of the place
    let held = doubles[1].files().remove("sets/x.yaml").unwrap_or_default();
    doubles[1].put("sets/w.yaml", &with_key("w", THIRD_KEY, "w.yaml"));
    doubles[1].put("w.yaml", ONE);
    hand.abandoned_pass(1, &doubles[1], "w.yaml").await;
    doubles[0].files().remove("sets/x.yaml");
    hand.read(0).await;
    hand.keep(1);
    assert_eq!(hand.serves("z"), Some(2), "released");
    // the file is listed again and its new flag file cannot be used: what was served stays
    doubles[1].put("sets/x.yaml", &held);
    doubles[1].put("g.yaml", "{");
    hand.read(1).await;
    assert_eq!(hand.serves("z"), Some(2), "kept");
}

/// A pass that was running while its claim was released, and that read everything, is served when it is merged
/// (semaphore `consumer.go`: `onSet`, then `choose` takes the new build).
#[rstest]
#[tokio::test]
async fn a_whole_read_that_overlaps_a_release_is_served() {
    let doubles = winner_and_loser(true, &looked_up("first"));
    let mut hand = Hand::new(&doubles);
    hand.read(0).await;
    hand.read(1).await;
    claim_the_key_of_x(&doubles[1], "g.yaml", "seg/s.yaml");
    doubles[1].put("g.yaml", TWO);
    hand.read(1).await;
    doubles[0].files().remove("sets/x.yaml");
    let release = hand.pass(0).await;
    doubles[1].put("g.yaml", ONE);
    let overlapping = hand.pass(1).await;
    hand.merge(0, release);
    hand.merge(1, overlapping);
    hand.keep(0);
    hand.keep(1);
    assert_eq!(hand.serves("z"), Some(1), "served by the overlapping pass");
    // kept, not only served
    doubles[1].put("g.yaml", "{");
    hand.read(1).await;
    assert_eq!(hand.serves("z"), Some(1), "kept");
}

struct ThrottledSetCase {
    /// Whether the losing flag set was served before it lost.
    served: bool,
}

/// A pass in which only the read of the flag set file is refused by the request limit, the flag files coming from the
/// cache, keeps the last full read of a losing flag set too.
#[rstest]
#[case::a_set_that_was_served(ThrottledSetCase { served: true })]
#[case::a_set_that_was_never_served(ThrottledSetCase { served: false })]
#[tokio::test]
async fn a_throttled_set_file_alone_keeps_the_last_full_read_of_a_losing_set(
    #[case] case: ThrottledSetCase,
) {
    let doubles = winner_and_loser(case.served, &looked_up("first"));
    let mut hand = Hand::new(&doubles);
    hand.read(0).await;
    hand.read(1).await;
    if case.served {
        claim_the_key_of_x(&doubles[1], "f.yaml", "seg/s.yaml");
    }
    doubles[1].put("f.yaml", TWO);
    hand.read(1).await;
    assert_eq!(hand.serves("z"), None, "it loses");
    *doubles[1]
        .set_fails
        .lock()
        .unwrap_or_else(PoisonError::into_inner) = Some(|| SourceError::Throttled);
    let file = doubles[1].files().get("sets/x.yaml").cloned();
    doubles[1].put("sets/x.yaml", &format!("{}#\n", file.unwrap_or_default()));
    hand.read(1).await;
    doubles[0].files().remove("sets/x.yaml");
    hand.read(0).await;
    hand.keep(1);
    assert_eq!(hand.serves("z"), Some(2), "released");
}

/// A narrower prefix that was never listed is not stood in by the files that a wider one listed: the whole last good
/// version stays.
#[rstest]
#[tokio::test]
async fn a_narrower_prefix_that_was_never_listed_keeps_the_whole_version() {
    let set = |prefix: &str| format!("name: x\npublic: true\nflags:\n  - prefix: {prefix}\n");
    let double = Double::new(&set("p/"), ONE);
    double.put("p/f.yaml", ONE);
    double.put("p/a/g.yaml", &ONE.replace("one:", "three:"));
    let mut hand = Hand::new(std::slice::from_ref(&double));
    hand.read(0).await;
    assert_eq!(hand.serves("x"), Some(2), "read");
    double
        .unlisted
        .lock()
        .unwrap_or_else(PoisonError::into_inner)
        .push("p/a/");
    double.put("sets/x.yaml", &format!("{}#\n", set("p/a/")));
    hand.read(0).await;
    assert_eq!(hand.serves("x"), Some(2), "cannot be listed");
    double
        .unlisted
        .lock()
        .unwrap_or_else(PoisonError::into_inner)
        .clear();
    hand.read(0).await;
    assert_eq!(hand.serves("x"), Some(1), "listed");
}

/// A file whose flag set does not hold its key, or held it and then lost it to an earlier file, is not served: a
/// problem of it keeps no previous version (semaphore `KeptPrevious: chosen != nil`).
#[rstest]
#[case::a_set_that_only_ever_lost(false)]
#[case::a_served_set_that_lost_its_key(true)]
#[tokio::test]
async fn a_set_without_its_key_keeps_no_previous_version(#[case] served: bool) {
    let doubles = winner_and_loser(served, &looked_up("first"));
    let mut hand = Hand::new(&doubles);
    hand.read(0).await;
    hand.read(1).await;
    if served {
        claim_the_key_of_x(&doubles[1], "f.yaml", "seg/s.yaml");
        hand.read(1).await;
    }
    doubles[1].put("sets/x.yaml", "name: z\nflags: [not a list");
    // the second pass finds the refused file unchanged
    for pass in 1..=2 {
        hand.read(1).await;
        let report = hand.status.report();
        let kept: Vec<bool> = report
            .place
            .invalid
            .iter()
            .map(|file| file.kept_previous)
            .collect();
        assert_eq!(kept, [false], "pass {pass}");
    }
}

/// A served flag set that loses, with changed segments files, makes its segment provider once and not on every pass:
/// each provider that is made reads the metadata of its snapshot segment once.
#[rstest]
#[tokio::test]
async fn a_served_loser_makes_its_segment_provider_once() {
    let snapshot = "apiVersion: semaphore/v1\nkind: Segments\nsegments:\n  - {name: s, connection: mem, mode: snapshot}\n";
    let doubles = winner_and_loser(true, snapshot);
    let mut hand = Hand::new(&doubles);
    hand.read(0).await;
    hand.read(1).await;
    assert_eq!(hand.store.meta_calls(), 1, "the served provider");
    claim_the_key_of_x(&doubles[1], "f.yaml", "seg/s.yaml");
    doubles[1].put(
        "seg/s.yaml",
        &format!("{snapshot}  - {{name: o, members: [u]}}\n"),
    );
    for pass in 1..=3 {
        hand.read(1).await;
        assert_eq!(hand.serves("z"), None, "pass {pass}: it loses");
        assert_eq!(hand.store.meta_calls(), 2, "pass {pass}: one provider");
    }
}

struct LosingSetCase {
    served: bool,
}

/// A losing flag set whose files are unchanged merges its flags and terms once.
#[rstest]
#[case::a_set_that_was_never_served(LosingSetCase { served: false })]
#[case::a_served_set_whose_flag_file_changes_while_it_loses(LosingSetCase { served: true })]
#[tokio::test]
async fn a_losing_set_with_unchanged_files_merges_once(#[case] case: LosingSetCase) {
    let doubles = winner_and_loser(case.served, &looked_up("first"));
    let mut hand = Hand::new(&doubles);
    hand.read(0).await;
    if case.served {
        hand.read(1).await;
        claim_the_key_of_x(&doubles[1], "f.yaml", "seg/s.yaml");
        doubles[1].put("f.yaml", TWO);
    }
    let before = hand.stats(1).flag_merges;
    for pass in 1..=3 {
        hand.read(1).await;
        assert_eq!(hand.serves("z"), None, "pass {pass}");
        assert_eq!(
            hand.stats(1).flag_merges,
            before.saturating_add(1),
            "pass {pass}"
        );
    }
}

struct ProviderLosingCase {
    served: bool,
    /// The providers held while the set loses.
    want: usize,
}

/// `segment_providers_held` counts the provider held for a losing build beside the served one.
#[rstest]
#[case::a_set_that_was_never_served(ProviderLosingCase { served: false, want: 1 })]
#[case::a_served_set_whose_segments_file_changes_while_it_loses(ProviderLosingCase {
    served: true,
    want: 2,
})]
#[tokio::test]
async fn the_provider_of_a_losing_build_is_counted_as_held(#[case] case: ProviderLosingCase) {
    let doubles = winner_and_loser(case.served, &looked_up("first"));
    let mut hand = Hand::new(&doubles);
    hand.read(0).await;
    hand.read(1).await;
    if case.served {
        claim_the_key_of_x(&doubles[1], "f.yaml", "seg/s.yaml");
        doubles[1].put("seg/s.yaml", &looked_up("losing-set"));
    }
    hand.read(1).await;
    let held = |hand: &Hand| hand.stats(1).segment_providers_held;
    assert_eq!(hand.serves("z"), None, "it loses");
    assert_eq!(held(&hand), case.want, "while it loses");
    doubles[0].files().remove("sets/x.yaml");
    hand.read(0).await;
    hand.keep(1);
    assert_eq!(held(&hand), 1, "once it stands");
}
