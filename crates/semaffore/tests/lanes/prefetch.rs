use rstest::rstest;
use semaffore_core::Asked;
use semaffore_loader::RefreshError;
use semaffore_testhelpers::word_of;
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::{Arc, PoisonError};
use std::time::Duration;

use semaffore_core::{BoxFuture, SetRecord, SnapshotCache, SourceError};
use semaffore_testhelpers::{ManualWaiter, capture_logs, test_timeout, wait_until};
use tokio::sync::watch;

use crate::common::{
    BY_PREFIX, Double, Hand, ONE, OTHER_KEY, Rig, SEGMENTS, SERVED_KEY, SET, THIRD_KEY, TWO,
    answered_under, keyed, naming, run_until_idle, slow_objects_of_info, slow_of_info,
};

struct OnlyWhatCase {
    set: &'static str,
    files: &'static [&'static str],
    /// How many more files are put under `big/`.
    many: usize,
    want: &'static [&'static str],
}

/// Nothing is read ahead that no build of the pass reads: a file under a prefix that is hidden or not YAML, and every
/// file of a flag set file with a prefix over its bound.
#[rstest]
#[case::a_prefix_with_a_hidden_file_and_one_that_is_not_yaml(OnlyWhatCase {
    set: "name: y\napiKeys: [k]\nflags:\n  - prefix: p/\n",
    files: &["p/.draft.yaml", "p/a.txt", "p/live.yaml"],
    many: 0,
    want: &["f.yaml", "p/live.yaml", "sets/x.yaml", "sets/y.yaml"],
})]
#[case::a_named_file_beside_a_prefix_over_its_bound(OnlyWhatCase {
    set: "name: y\napiKeys: [k]\nflags:\n  - key: g.yaml\n  - prefix: big/\n",
    files: &["g.yaml"],
    many: 1001,
    want: &["f.yaml", "sets/x.yaml", "sets/y.yaml"],
})]
#[tokio::test]
async fn only_what_the_pass_reads_is_read_ahead(#[case] case: OnlyWhatCase) {
    let double = Double::new("name: x\npublic: true\nflags:\n  - key: f.yaml\n", ONE);
    double.put("sets/y.yaml", case.set);
    for file in case.files {
        double.put(file, TWO);
    }
    for n in 0..case.many {
        double.put(&format!("big/{n}.yaml"), ONE);
    }
    let reads = Arc::new(ManualWaiter::new());
    let doubles = [Arc::clone(&double)];
    let rig = Rig::start_bounded(&doubles, &[0], None, None, Some(reads));
    rig.passes(1).await;
    let mut asked = double
        .asked
        .lock()
        .unwrap_or_else(PoisonError::into_inner)
        .clone();
    asked.sort();
    assert_eq!(asked, case.want);
    rig.stopped().await;
}

struct FileWasCase {
    /// The flag set files before the eight others.
    first: &'static [(&'static str, &'static str)],
    /// A flag set file that a later pass finds, beside new versions of the files of the eight; none holds the files
    /// of the first pass.
    later: Option<(&'static str, &'static str)>,
}

/// No more than 8 reads run at once, also with a file that was not read ahead, and the files of a flag set file that
/// takes a name over are read with the others.
#[rstest]
// what is held was read under a key: a public flag set reads it again
#[case::a_public_file_that_names_what_another_one_holds_under_its_key(FileWasCase {
    first: &[(
        "sets/a.yaml",
        "name: a\napiKeys: [ka]\nflags:\n  - key: p/first/f.yaml\n",
    )],
    later: Some((
        "sets/b.yaml",
        "name: b\npublic: true\nflags:\n  - key: p/first/f.yaml\n",
    )),
})]
#[case::the_second_file_of_a_name_that_the_first_gives_up(FileWasCase {
    first: &[
        (
            "sets/a.yaml",
            "name: a\napiKeys: [ka]\nflags:\n  - prefix: q/\n",
        ),
        (
            "sets/b.yaml",
            "name: b\napiKeys: [ka]\nflags:\n  - prefix: q/\n",
        ),
        (
            "sets/c.yaml",
            "name: b\napiKeys: [kb]\nflags:\n  - prefix: p/first/\n",
        ),
    ],
    later: None,
})]
#[tokio::test(flavor = "multi_thread")]
async fn a_file_that_was_not_read_ahead_waits_for_a_reader(#[case] case: FileWasCase) {
    let double = Double::new("name: z\npublic: true\nflags:\n  - prefix: q/\n", ONE);
    double.put("q/f.yaml", ONE);
    for (file, set) in case.first {
        double.put(file, set);
    }
    double.put("p/first/f.yaml", TWO);
    for n in 10..18 {
        let set = format!("name: s{n}\napiKeys: [k{n}]\nflags:\n  - prefix: p/{n}/\n");
        double.put(&format!("sets/s{n}.yaml"), &set);
        double.put(&format!("p/{n}/f.yaml"), ONE);
    }
    let hold = || {
        *double
            .slow_prefix
            .lock()
            .unwrap_or_else(PoisonError::into_inner) = Some("p/");
    };
    if case.later.is_none() {
        hold();
    }
    let reads = Arc::new(ManualWaiter::new());
    let doubles = [Arc::clone(&double)];
    let rig = Rig::start_bounded(&doubles, &[0], None, None, Some(Arc::clone(&reads)));
    if let Some((file, set)) = case.later {
        rig.passes(1).await;
        let before = reads.waits();
        hold();
        double.put(file, set);
        for n in 10..18 {
            double.put(&format!("p/{n}/f.yaml"), TWO);
        }
        rig.schedule.tick();
        // the eight that run, and one wait more: for a reader, or of a ninth read
        let waiting = wait_until(Duration::from_millis(1), async || {
            reads.waits() >= before.saturating_add(10)
        })
        .await;
        assert!(waiting, "the readers are busy");
    } else {
        let mut parked = double.parked.subscribe();
        let waiting = tokio::time::timeout(test_timeout(), parked.wait_for(|n| *n >= 8))
            .await
            .is_ok_and(|waited| waited.is_ok());
        assert!(waiting, "the readers are busy");
        let first = double
            .asked
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
            .iter()
            .any(|key| key == "p/first/f.yaml");
        assert!(first, "read with the others");
    }
    double.slow_gate.add_permits(100);
    rig.passes(if case.later.is_some() { 2 } else { 1 }).await;
    assert_eq!(double.most_held.load(Ordering::SeqCst), 8);
    rig.stopped().await;
}

/// Twenty flag sets `s10` to `s29`, each a flag set file with its own key and its own flag file.
fn twenty_sets() -> Arc<Double> {
    let double = Double::new("name: s00\npublic: true\nflags:\n  - key: f.yaml\n", ONE);
    double.files().remove("sets/x.yaml");
    for n in 10..30 {
        let set = format!("name: s{n}\napiKeys: [k{n}]\nflags:\n  - key: flags/{n}.yaml\n");
        double.put(&format!("sets/{n}.yaml"), &set);
        double.put(&format!("flags/{n}.yaml"), ONE);
    }
    double
}

struct PassReadsCase {
    /// The reads under this prefix are held.
    held: &'static str,
    /// The files are held on a pass after the start and not on the first.
    later: bool,
}

/// The files of one pass are read with up to 8 readers, as semaphore reads them (`polling.DefaultConcurrency`): all 8
/// are in flight together and never more.
#[rstest]
#[case::flag_set_files_at_the_start(PassReadsCase { held: "sets/", later: false })]
#[case::flag_files_at_the_start(PassReadsCase { held: "flags/", later: false })]
#[case::flag_set_files_of_a_later_pass(PassReadsCase { held: "sets/", later: true })]
#[case::flag_files_of_a_later_pass(PassReadsCase { held: "flags/", later: true })]
#[tokio::test(flavor = "multi_thread")]
async fn a_pass_reads_up_to_eight_files_at_once(#[case] case: PassReadsCase) {
    let double = twenty_sets();
    let hold = || {
        *double
            .slow_prefix
            .lock()
            .unwrap_or_else(PoisonError::into_inner) = Some(case.held);
    };
    if !case.later {
        hold();
    }
    let reads = Arc::new(ManualWaiter::new());
    let doubles = [Arc::clone(&double)];
    let rig = Rig::start_bounded(&doubles, &[0], None, None, Some(Arc::clone(&reads)));
    if case.later {
        rig.passes(1).await;
        hold();
        // another length of each file is another version of it
        for n in 10..30 {
            let keys = [format!("sets/{n}.yaml"), format!("flags/{n}.yaml")];
            for key in keys {
                let text = double.files().get(&key).cloned().unwrap_or_default();
                double.put(&key, &format!("{text}#\n"));
            }
        }
        rig.schedule.tick();
    }
    let mut parked = double.parked.subscribe();
    let all = tokio::time::timeout(test_timeout(), parked.wait_for(|n| *n >= 8))
        .await
        .is_ok_and(|waited| waited.is_ok());
    assert!(all, "8 reads are in flight together");
    // the time bound of each counts from its start, not from when the pass comes to it
    let counting = wait_until(Duration::from_millis(1), async || reads.waits() >= 8).await;
    assert!(counting, "the bound of each read runs");
    // one read ends at a time, each making room for one more
    for released in 1..=12_u64 {
        double.slow_gate.add_permits(1);
        let next = released.saturating_add(8);
        let more = tokio::time::timeout(test_timeout(), parked.wait_for(|n| *n >= next))
            .await
            .is_ok_and(|waited| waited.is_ok());
        assert!(more, "read {next}");
    }
    double.slow_gate.add_permits(8);
    rig.passes(if case.later { 2 } else { 1 }).await;
    assert_eq!(double.most_held.load(Ordering::SeqCst), 8);
    assert_eq!(rig.registry.load().sets().count(), 20);
    rig.stopped().await;
}

struct ReadsAtCase {
    /// The reads under this prefix end only after the others.
    last: Option<&'static str>,
}

/// What a pass serves and tells does not depend on the order in which the reads of its files end.
#[rstest]
#[case::as_they_come(ReadsAtCase { last: None })]
#[case::the_winner_of_the_key_is_read_last(ReadsAtCase { last: Some("sets/10") })]
#[tokio::test(flavor = "multi_thread")]
async fn reads_at_once_give_the_results_of_one_at_a_time(#[case] case: ReadsAtCase) {
    let double = twenty_sets();
    // 11 claims the key of 10, and 12 cannot be read
    double.put(
        "sets/11.yaml",
        "name: s11\napiKeys: [k10]\nflags:\n  - key: flags/11.yaml\n",
    );
    double
        .unreadable
        .lock()
        .unwrap_or_else(PoisonError::into_inner)
        .push("sets/12.yaml");
    *double
        .slow_prefix
        .lock()
        .unwrap_or_else(PoisonError::into_inner) = case.last;
    let reads = Arc::new(ManualWaiter::new());
    let doubles = [Arc::clone(&double)];
    let rig = Rig::start_bounded(&doubles, &[0], None, None, Some(reads));
    if case.last.is_some() {
        let mut parked = double.parked.subscribe();
        let held = tokio::time::timeout(test_timeout(), parked.wait_for(|n| *n >= 1))
            .await
            .is_ok_and(|waited| waited.is_ok());
        assert!(held, "held");
        // a read that is not held answers as it is asked: all 20 asked are 19 ended
        let others = wait_until(Duration::from_millis(1), async || {
            let asked = double.asked.lock().unwrap_or_else(PoisonError::into_inner);
            asked.len() >= 20
        })
        .await;
        assert!(others, "the others are read");
        double.slow_gate.add_permits(1);
    }
    rig.passes(1).await;
    let report = rig.status.report();
    let invalid: Vec<(String, String)> = report
        .place
        .invalid
        .iter()
        .map(|f| (f.file.clone(), f.reason.clone()))
        .collect();
    let served: Vec<String> = (10..30)
        .map(|n| format!("s{n}"))
        .filter(|name| rig.serves(name).is_some())
        .collect();
    let want: Vec<String> = (10..30)
        .filter(|n| ![11, 12].contains(n))
        .map(|n| format!("s{n}"))
        .collect();
    assert_eq!(served, want);
    assert_eq!(
        invalid,
        [
            (
                "c0/sets/11.yaml".to_owned(),
                "an API key is claimed by c0/sets/10.yaml, which comes first by its object key"
                    .to_owned()
            ),
            (
                "c0/sets/12.yaml".to_owned(),
                "source failed: down".to_owned()
            ),
        ]
    );
    rig.stopped().await;
}

/// After the first read a pass downloads only the files whose listing entry changed, as semaphore decides it by the
/// marker of the listing (`polling.held`, `s3store`: `ETag/size`): the rest is known from the listing alone.
#[rstest]
#[tokio::test(flavor = "multi_thread")]
async fn a_pass_reads_only_the_files_that_changed() {
    struct Case {
        name: &'static str,
        /// Files written (a text) or removed (none) before the pass.
        changes: &'static [(&'static str, Option<&'static str>)],
        /// The objects read, sorted, and how many flag sets are served.
        want: (&'static [&'static str], usize),
    }
    const ADDED: &str = "name: s30\napiKeys: [k30]\nflags:\n  - key: flags/30.yaml\n";
    const EDITED: &str = "name: s11\napiKeys: [k11]\nflags:\n  - key: flags/11.yaml\n# edited\n";
    let cases = [
        Case {
            name: "nothing changed",
            changes: &[],
            want: (&[], 20),
        },
        Case {
            name: "one flag file changed",
            changes: &[("flags/10.yaml", Some(TWO))],
            want: (&["flags/10.yaml"], 20),
        },
        Case {
            name: "one flag set file changed",
            changes: &[("sets/11.yaml", Some(EDITED))],
            want: (&["sets/11.yaml"], 20),
        },
        Case {
            name: "a flag set added",
            changes: &[("flags/30.yaml", Some(ONE)), ("sets/30.yaml", Some(ADDED))],
            want: (&["flags/30.yaml", "sets/30.yaml"], 21),
        },
        Case {
            name: "a flag set removed",
            changes: &[("flags/30.yaml", None), ("sets/30.yaml", None)],
            want: (&[], 20),
        },
    ];
    let double = twenty_sets();
    let doubles = [Arc::clone(&double)];
    let reads = Arc::new(ManualWaiter::new());
    let rig = Rig::start_bounded(&doubles, &[0], None, None, Some(reads));
    rig.passes(1).await;
    let taken = || {
        let mut asked =
            std::mem::take(&mut *double.asked.lock().unwrap_or_else(PoisonError::into_inner));
        asked.sort();
        asked
    };
    assert_eq!(taken().len(), 40, "the first read: every file once");
    for case in cases {
        for (key, text) in case.changes {
            match text {
                Some(text) => double.put(key, text),
                None => drop(double.files().remove(*key)),
            }
        }
        rig.all_read(&doubles).await;
        let got = (taken(), rig.registry.load().sets().count());
        let want: Vec<String> = case.want.0.iter().map(|key| (*key).to_owned()).collect();
        assert_eq!(got, (want, case.want.1), "{}", case.name);
    }
    rig.stopped().await;
}

/// Only a request that has not answered by the start bound is given up: an answer that was read ahead is taken.
#[rstest]
#[tokio::test]
async fn an_answer_read_ahead_is_taken_after_the_start_bound() {
    let sets = Double::new(
        "name: a\npublic: true\nflags:\n  - key: a.yaml\n    connection: c1\n",
        ONE,
    );
    for name in ["b", "c"] {
        let set = format!(
            "name: {name}\npublic: false\napiKeys: [k{name}]\nflags:\n  - key: {name}.yaml\n    connection: c1\n"
        );
        sets.put(&format!("sets/{name}.yaml"), &set);
    }
    let files = Double::new(SET, ONE);
    for name in ["a", "b", "c"] {
        files.put(&format!("{name}.yaml"), ONE);
    }
    *files
        .hang_read
        .lock()
        .unwrap_or_else(PoisonError::into_inner) = Some("a.yaml");
    let reads = Arc::new(ManualWaiter::new());
    let doubles = [sets, Arc::clone(&files)];
    let rig = Rig::start_bounded(&doubles, &[0], None, None, Some(reads));
    rig.status.bootstrapped();
    let answered = wait_until(Duration::from_millis(1), async || {
        let ended = files
            .answered
            .lock()
            .unwrap_or_else(PoisonError::into_inner);
        ["b.yaml", "c.yaml"]
            .iter()
            .all(|key| ended.iter().any(|name| name == key))
    })
    .await;
    assert!(answered, "read ahead");
    rig.status.pass_start_deadline();
    rig.passes(1).await;
    assert_eq!((rig.serves("b"), rig.serves("c")), (Some(1), Some(1)));
    let report = rig.status.report();
    assert_eq!(report.place.unread_connections, Vec::<String>::new());
    rig.stopped().await;
}

/// Reads go on past a slow file until the answers the pass has not taken fill the byte budget.
#[rstest]
#[tokio::test]
async fn reads_go_on_past_a_slow_file_up_to_the_byte_budget() {
    let double = twenty_sets();
    let body = format!("{ONE}#{}\n", "x".repeat(1000));
    for n in 10..30 {
        double.put(&format!("flags/{n}.yaml"), &body);
    }
    *double
        .slow_read
        .lock()
        .unwrap_or_else(PoisonError::into_inner) = Some("flags/10.yaml");
    let reads = Arc::new(ManualWaiter::new());
    let doubles = [Arc::clone(&double)];
    let rig = Rig::start_within(&doubles, reads, 10_000);
    double.parked().await;
    run_until_idle().await;
    // the guard goes with the statement: the reads that follow take the same lock
    let started = double
        .asked
        .lock()
        .unwrap_or_else(PoisonError::into_inner)
        .iter()
        .filter(|key| key.starts_with("flags/"))
        .count();
    // the slow one, 10 answers that fill the budget, and at most the 7 others that ran when the last of them came
    assert!((11..=18).contains(&started), "{started}");
    double.slow_gate.add_permits(1);
    rig.passes(1).await;
    assert_eq!(rig.registry.load().sets().count(), 20);
    rig.stopped().await;
}

/// One hung file at the start costs the others nothing: all that answer are served at the start bound.
#[rstest]
#[tokio::test]
async fn one_hung_file_among_100_leaves_99_served_at_the_start_bound() {
    let double = Double::new(SET, ONE);
    double.files().remove("sets/x.yaml");
    for n in 100..200 {
        let set = format!("name: s{n}\napiKeys: [k{n}]\nflags:\n  - key: flags/{n}.yaml\n");
        double.put(&format!("sets/{n}.yaml"), &set);
        double.put(&format!("flags/{n}.yaml"), ONE);
    }
    *double
        .hang_read
        .lock()
        .unwrap_or_else(PoisonError::into_inner) = Some("flags/100.yaml");
    let reads = Arc::new(ManualWaiter::new());
    let doubles = [Arc::clone(&double)];
    let rig = Rig::start_bounded(&doubles, &[0], None, None, Some(reads));
    rig.status.bootstrapped();
    let all_ended = wait_until(Duration::from_millis(1), async || {
        let ended = double
            .answered
            .lock()
            .unwrap_or_else(PoisonError::into_inner);
        ended.len() >= 199
    })
    .await;
    assert!(all_ended, "read past the hung file");
    rig.status.pass_start_deadline();
    rig.passes(1).await;
    assert_eq!(rig.registry.load().sets().count(), 99);
    rig.stopped().await;
}

/// Half of `START`: how long the start waits for a flag set file that hangs.
const SET_FILE_BOUND: Duration = Duration::from_secs(20);

/// 100 flag set files, each with a flag file of its own; `x.yaml` is not one of them.
fn hundred_sets() -> Arc<Double> {
    let double = Double::new(SET, ONE);
    double.files().remove("sets/x.yaml");
    for n in 100..200 {
        let set = format!("name: s{n}\napiKeys: [k{n}]\nflags:\n  - key: flags/{n}.yaml\n");
        double.put(&format!("sets/{n}.yaml"), &set);
        double.put(&format!("flags/{n}.yaml"), ONE);
    }
    double
}

struct OneHungCase {
    name: &'static str,
    hung: &'static str,
    answers_in_time: bool,
}

/// A flag set file that hangs at start is waited for until half of the start, also when every other flag set file has
/// answered, so a file that is only slow is served with the first ready answer. At the bound the 99 others are served.
#[rstest]
#[case::the_first_file_of_the_listing(OneHungCase {
    name: "the first file of the listing",
    hung: "sets/100.yaml",
    answers_in_time: false,
})]
#[case::a_file_in_the_middle(OneHungCase {
    name: "a file in the middle",
    hung: "sets/150.yaml",
    answers_in_time: false,
})]
#[case::the_last_file(OneHungCase {
    name: "the last file",
    hung: "sets/199.yaml",
    answers_in_time: false,
})]
#[case::it_answers_before_the_bound(OneHungCase {
    name: "it answers before the bound",
    hung: "sets/150.yaml",
    answers_in_time: true,
})]
// one thread: what `run_until_idle` shows as idle is every worker
#[tokio::test]
async fn one_hung_set_file_among_100_is_waited_for_to_its_bound(#[case] case: OneHungCase) {
    let name = case.name;
    let double = hundred_sets();
    *double
        .slow_read
        .lock()
        .unwrap_or_else(PoisonError::into_inner) = Some(case.hung);
    let reads = Arc::new(ManualWaiter::new());
    let rig = Rig::start_timed(&double, &reads);
    rig.status.bootstrapped();
    let others = wait_until(Duration::from_millis(1), async || {
        answered_under(&double, "sets/") == 99 && !reads.delays().is_empty()
    });
    assert!(others.await, "{name}: the 99 others answer");
    run_until_idle().await;
    assert_eq!(reads.delays(), [SET_FILE_BOUND], "{name}");
    assert_eq!(*rig.status.subscribe().borrow(), 0, "{name}");
    assert_eq!(rig.registry.load().sets().count(), 0, "{name}");

    let first = if case.answers_in_time {
        double.slow_gate.add_permits(1);
        100
    } else {
        reads.tick();
        99
    };
    rig.passes(1).await;
    assert_eq!(rig.registry.load().sets().count(), first, "{name}");

    if !case.answers_in_time {
        double.slow_gate.add_permits(1);
        rig.tick_until(name, || rig.registry.load().sets().count() == 100)
            .await;
    }
    rig.stopped().await;
}

/// A store that is slow for the flag set files loses no flag set from the first pass: the reads answer one after
/// another, within their bound, and every one of them is waited for.
#[rstest]
// one answers at once, listed before the slow ones
#[case::all_but_one("all but one", "sets/1", 101)]
// every flag set file is slow
#[case::all_of_them("all of them", "sets/", 100)]
#[tokio::test]
async fn flag_set_files_that_are_all_slow_are_waited_for(
    #[case] name: &str,
    #[case] slow: &'static str,
    #[case] count: usize,
) {
    let double = hundred_sets();
    if count > 100 {
        double.put("sets/000.yaml", SET);
    }
    *double
        .slow_prefix
        .lock()
        .unwrap_or_else(PoisonError::into_inner) = Some(slow);
    let reads = Arc::new(ManualWaiter::new());
    let rig = Rig::start_timed(&double, &reads);
    rig.status.bootstrapped();
    let full = wait_until(Duration::from_millis(1), async || {
        double.held_reads.load(Ordering::SeqCst) == 8
    });
    assert!(full.await, "{name}: every reader is taken");
    for n in 1..=100 {
        run_until_idle().await;
        if *rig.status.subscribe().borrow() > 0 {
            break;
        }
        double.slow_gate.add_permits(1);
        let one = wait_until(Duration::from_millis(1), async || {
            answered_under(&double, slow) >= n
        });
        assert!(one.await, "{name}: read {n} answers");
    }
    rig.passes(1).await;
    assert_eq!(rig.registry.load().sets().count(), count, "{name}");
    rig.stopped().await;
}

struct NameClaimedCase {
    name: &'static str,
    hung: &'static str,
    /// The flags of the set while the file hangs.
    meanwhile: usize,
}

/// Two flag set files claim one name and one of them hangs at start: the other has the name until the hung one answers,
/// and then the first of the listing has it, as when both answer at once.
#[rstest]
#[case::the_first_of_the_listing_hangs(NameClaimedCase {
    name: "the first of the listing hangs",
    hung: "sets/a.yaml",
    meanwhile: 2,
})]
#[case::the_second_of_the_listing_hangs(NameClaimedCase {
    name: "the second of the listing hangs",
    hung: "sets/b.yaml",
    meanwhile: 1,
})]
#[tokio::test(flavor = "multi_thread")]
async fn a_name_claimed_twice_is_decided_when_the_hung_file_answers(#[case] case: NameClaimedCase) {
    let double = Double::new(SET, ONE);
    double.files().remove("sets/x.yaml");
    double.put(
        "sets/a.yaml",
        "name: n\napiKeys: [ka]\nflags:\n  - key: f.yaml\n",
    );
    double.put(
        "sets/b.yaml",
        "name: n\napiKeys: [kb]\nflags:\n  - key: g.yaml\n",
    );
    let two = format!("{ONE}{}", ONE.replace("one:", "other:"));
    double.put("g.yaml", &two);
    *double
        .slow_read
        .lock()
        .unwrap_or_else(PoisonError::into_inner) = Some(case.hung);
    let reads = Arc::new(ManualWaiter::new());
    let rig = Rig::start_timed(&double, &reads);
    rig.status.bootstrapped();
    let other = wait_until(Duration::from_millis(1), async || {
        answered_under(&double, "sets/") == 1 && !reads.delays().is_empty()
    });
    assert!(other.await, "the other file answers");
    reads.tick();
    rig.passes(1).await;
    assert_eq!(rig.serves("n"), Some(case.meanwhile));

    double.slow_gate.add_permits(1);
    let ended = wait_until(Duration::from_millis(1), async || {
        rig.status.slow_reads() == 0
    });
    assert!(ended.await);
    // the pass that runs now may have begun before the answer: the one after it has it
    let after = rig.status.subscribe().borrow().saturating_add(2);
    rig.tick_until(case.name, || *rig.status.subscribe().borrow() >= after)
        .await;
    assert_eq!(rig.serves("n"), Some(1));
    rig.stopped().await;
}

/// After a pass has taken a refusal of the request limit it starts nothing more ahead, also not the files that it
/// queues afterwards.
#[rstest]
#[tokio::test]
async fn nothing_is_read_ahead_after_a_refusal() {
    let double = twenty_sets();
    *double
        .refused_read
        .lock()
        .unwrap_or_else(PoisonError::into_inner) = Some("sets/10.yaml");
    *double
        .slow_read
        .lock()
        .unwrap_or_else(PoisonError::into_inner) = Some("flags/11.yaml");
    let reads = Arc::new(ManualWaiter::new());
    let doubles = [Arc::clone(&double)];
    let rig = Rig::start_bounded(&doubles, &[0], None, None, Some(reads));
    double.parked().await;
    run_until_idle().await;
    let started: Vec<String> = double
        .asked
        .lock()
        .unwrap_or_else(PoisonError::into_inner)
        .iter()
        .filter(|key| key.starts_with("flags/"))
        .cloned()
        .collect();
    assert_eq!(started, ["flags/11.yaml"]);
    double.slow_gate.add_permits(1);
    rig.passes(1).await;
    rig.stopped().await;
}

/// The report of a pass counts a flag set name once, also when the file that lost a key and the one that took the
/// name both have a state (semaphore serves one flag set per name).
#[rstest]
#[tokio::test]
async fn the_report_of_a_pass_counts_a_name_once() {
    let set = |name: &str, key: &str| {
        format!("name: {name}\napiKeys: [{key}]\nflags:\n  - key: f.yaml\n")
    };
    let double = Double::new(&set("a", "ka"), ONE);
    double.put("sets/y.yaml", &set("n", "ka"));
    double.put("sets/z.yaml", &set("n", "kn"));
    let mut hand = Hand::new(&[Arc::clone(&double)]);
    let lane = hand.lanes.get_mut(0).unwrap();
    let report = lane.marked_pass(&AtomicBool::new(false)).await;
    assert_eq!((report.sets, report.flags, report.failures), (2, 2, 0));
    // the published answer holds both files of the name: a failed listing counts it once too
    *double
        .list_fails
        .lock()
        .unwrap_or_else(PoisonError::into_inner) = Some(|| SourceError::Denied);
    let report = lane.marked_pass(&AtomicBool::new(false)).await;
    assert_eq!((report.sets, report.flags), (2, 2));
}

struct HeldContentCase {
    /// The new definition of the renamed file, which names the key of the other source.
    renamed: &'static str,
    /// The other source takes the key before the rename, else after the pass that follows it.
    held_before: bool,
    /// The lane of the renamed file cannot list once the other file is gone.
    listing_fails: bool,
    /// A pass of the renamed file is under way while the other source takes the key and gives it up.
    mid_pass: bool,
}

const FAILS: &str =
    "name: renamed\napiKeys: [$OTHER]\nflags:\n  - key: f.yaml\nsegments:\n  - key: missing.yaml\n";

const CUT: &str = "name: renamed\napiKeys: [$OTHER]\nflags:\n  - key: f.yaml\n  - key: h.yaml\n";

/// What a renamed file held is never served under a key of another file, also when that file goes before the next pass
/// of the lane (before the rename was followed, such a file served nothing).
#[rstest]
#[case::a_failed_build(HeldContentCase {
    renamed: FAILS,
    held_before: true,
    listing_fails: false,
    mid_pass: false,
})]
#[case::a_pass_cut_by_the_request_limit(HeldContentCase {
    renamed: CUT,
    held_before: true,
    listing_fails: false,
    mid_pass: false,
})]
#[case::the_listing_fails_afterwards(HeldContentCase {
    renamed: FAILS,
    held_before: true,
    listing_fails: true,
    mid_pass: false,
})]
#[case::the_key_is_taken_after_the_rename(HeldContentCase {
    renamed: FAILS,
    held_before: false,
    listing_fails: false,
    mid_pass: false,
})]
#[case::the_key_is_taken_during_a_pass(HeldContentCase {
    renamed: FAILS,
    held_before: false,
    listing_fails: false,
    mid_pass: true,
})]
#[tokio::test]
async fn held_content_of_a_renamed_file_never_reaches_a_key_of_another_file(
    #[case] case: HeldContentCase,
) {
    const BEFORE: &str = "name: z\napiKeys: [$KEY]\nflags:\n  - key: f.yaml\n";
    const HOLDER: &str = "name: holder\napiKeys: [$OTHER]\nflags:\n  - key: f.yaml\n";
    let text = |set: &str| {
        set.replace("$KEY", &word_of(SERVED_KEY))
            .replace("$OTHER", &word_of(OTHER_KEY))
    };
    let other = Double::new(
        "name: stays\napiKeys: [k-stays]\nflags:\n  - key: f.yaml\n",
        ONE,
    );
    if case.held_before {
        other.put("sets/y.yaml", &text(HOLDER));
    }
    let double = Double::new(&text(BEFORE), ONE);
    double.put("h.yaml", TWO);
    let mut hand = Hand::new(&[Arc::clone(&other), Arc::clone(&double)]);
    hand.read(0).await;
    hand.read(1).await;
    assert_eq!(hand.serves("z"), Some(1), "served");
    *double
        .refused_read
        .lock()
        .unwrap_or_else(PoisonError::into_inner) = Some("h.yaml");
    // the double versions a file by its length: the comment makes the new text another one
    double.put("sets/x.yaml", &format!("{}# renamed\n", text(case.renamed)));
    hand.read(1).await;
    let mid = if case.mid_pass {
        hand.pass(1).await
    } else {
        None
    };
    if !case.held_before {
        other.put("sets/y.yaml", &text(HOLDER));
        hand.read(0).await;
    }
    other.files().remove("sets/y.yaml");
    hand.read(0).await;
    hand.merge(1, mid);
    let under_the_key = |hand: &Hand| {
        let snapshot = hand.registry.load();
        let set = snapshot.resolve(&word_of(OTHER_KEY));
        set.map(|set| set.name.clone())
    };
    assert_eq!(under_the_key(&hand), None, "before a pass");
    if case.listing_fails {
        *double
            .list_fails
            .lock()
            .unwrap_or_else(PoisonError::into_inner) = Some(|| SourceError::Denied);
    }
    // as a lane does: what a merge told it is kept before its next pass
    hand.keep(1);
    hand.read(1).await;
    assert_eq!(under_the_key(&hand), None, "after a pass");
}

/// Of two files with one name the one that was served is put back, not the first of the name, which lost its key.
#[rstest]
#[tokio::test]
async fn the_put_back_takes_the_file_that_was_served_of_a_name() {
    let set = |name: &str, key: &str, flags: &str| {
        format!("name: {name}\napiKeys: [{key}]\nflags:\n  - key: {flags}\n")
    };
    let other = Double::new(&set("holder", "kn", "f.yaml"), ONE);
    let double = Double::new(&set("a", "ka", "f.yaml"), ONE);
    double.put("sets/y.yaml", &set("n", "ka", "f.yaml"));
    double.put("sets/z.yaml", &set("n", "kn", "g.yaml"));
    double.put("g.yaml", ONE);
    let mut hand = Hand::new(&[Arc::clone(&other), Arc::clone(&double)]);
    hand.read(0).await;
    hand.read(1).await;
    assert_eq!(hand.serves("n"), None, "lost to the other source");
    double.put("g.yaml", "one: [");
    let mid = hand.pass(1).await;
    other.put("sets/x.yaml", &set("holder", "kept", "f.yaml"));
    hand.read(0).await;
    assert_eq!(hand.serves("n"), Some(1), "released");
    hand.merge(1, mid);
    assert_eq!(hand.serves("n"), Some(1), "put back");
}

/// Segments that are kept through a revocation go with a rename, as the rest of the file does.
#[rstest]
#[tokio::test]
async fn segments_kept_through_a_revocation_follow_a_rename() {
    const SEGMENTED: &str =
        "name: x\npublic: true\nflags:\n  - key: f.yaml\nsegments:\n  - key: seg/s.yaml\n";
    let double = Double::new(SEGMENTED, ONE);
    double.put("seg/s.yaml", SEGMENTS);
    let rig = Rig::start(&[Arc::clone(&double)]);
    rig.passes(1).await;
    double.put(
        "sets/x.yaml",
        "name: x\napiKeys: [~]\nflags:\n  - key: f.yaml\n",
    );
    rig.schedule.tick();
    rig.passes(2).await;
    assert_eq!(rig.serves("x"), None, "revoked");
    double.put(
        "sets/x.yaml",
        &SEGMENTED.replace("name: x", "name: renamed"),
    );
    *double.denied.lock().unwrap_or_else(PoisonError::into_inner) = Some("seg/s.yaml");
    rig.schedule.tick();
    rig.passes(3).await;
    assert_eq!(rig.serves("renamed"), Some(1), "fixed and renamed");
    assert!(rig.segmented("renamed"), "with its segments");
    rig.stopped().await;
}

/// Where a copy of [`Panicking`] panics, once.
#[derive(Clone, Copy, PartialEq)]
enum CachePanic {
    Refused,
    OverLimit,
}

/// A copy that panics once outside its save, and counts the saves. Its first save fails, so that it is asked about its
/// limit.
struct Panicking {
    at: CachePanic,
    armed: AtomicBool,
    saves: watch::Sender<u64>,
}

impl Panicking {
    fn once(&self, at: CachePanic) {
        let fires = self.at == at && self.armed.swap(false, Ordering::SeqCst);
        assert!(!fires, "the copy panicked");
    }
}

impl SnapshotCache for Panicking {
    fn restore(&mut self) -> BoxFuture<'_, Vec<Arc<SetRecord>>> {
        Box::pin(async { Vec::new() })
    }

    fn refused(&self) -> bool {
        self.once(CachePanic::Refused);
        false
    }

    fn save<'a>(&'a mut self, _: &'a [Arc<SetRecord>]) -> BoxFuture<'a, bool> {
        let first = *self.saves.borrow() == 0;
        self.saves.send_modify(|n| *n = n.saturating_add(1));
        Box::pin(async move { !first })
    }

    fn over_limit(&self) -> bool {
        self.once(CachePanic::OverLimit);
        false
    }
}

/// A panic of the copy outside its save is told and the lanes go on: the next change is served and, where the copy is
/// still in use, saved.
// one thread: the captured log is that of the thread of the test
#[rstest]
#[case::over_limit("over_limit", CachePanic::OverLimit, true, 0)]
#[case::refused("refused", CachePanic::Refused, false, 1)]
#[tokio::test]
async fn a_panic_of_the_cache_writer_leaves_the_flags_loading(
    #[case] case: &str,
    #[case] at: CachePanic,
    #[case] saved_again: bool,
    #[case] told_off: usize,
) {
    // a subscriber for the line: a call site first hit without one stays off for the tests that count it
    let log = capture_logs();
    let a = Double::new(SET, ONE);
    let (saves, seen) = watch::channel(0);
    let cache = Panicking {
        at,
        armed: AtomicBool::new(true),
        saves,
    };
    let rig = Rig::start_from(&[Arc::clone(&a)], &[0], Some(Box::new(cache)), None);
    rig.passes(1).await;
    if saved_again {
        let reached = wait_until(Duration::from_millis(1), async || *seen.borrow() >= 1);
        assert!(reached.await, "{case}");
    }
    a.put("f.yaml", TWO);
    rig.tick_until(case, || rig.flags_of_x() == Some(2)).await;
    if saved_again {
        let reached = wait_until(Duration::from_millis(1), async || *seen.borrow() >= 2);
        assert!(reached.await, "{case}");
    }
    rig.stopped().await;
    // only the copy that cannot say whether it is in use is left alone until a restart
    let off =
        "the cache directory cannot say whether it is in use, nothing is saved until a restart";
    assert_eq!(log.lines_with(off), told_off);
}

/// A flag set of the files `keys`, public.
fn set_of(keys: &[&str]) -> String {
    use std::fmt::Write as _;
    keys.iter().fold(
        "name: x\npublic: true\nflags:\n".to_owned(),
        |mut set, key| {
            let _ = writeln!(set, "  - key: {key}");
            set
        },
    )
}

/// A request that the request limit refuses is no read: a flag set that was never served goes on waiting for the file.
#[rstest]
#[tokio::test(flavor = "multi_thread")]
async fn a_first_read_that_the_request_limit_refuses_keeps_the_set_waiting() {
    let a = Double::new(&set_of(&["f.yaml", "g.yaml", "k.yaml"]), ONE);
    a.put("g.yaml", &ONE.replace("one:", "other:"));
    a.put("k.yaml", &ONE.replace("one:", "third:"));
    *a.refused_read
        .lock()
        .unwrap_or_else(PoisonError::into_inner) = Some("g.yaml");
    // a read that fails as well ends the round of the limit, so that the next pass lists afresh
    a.unreadable
        .lock()
        .unwrap_or_else(PoisonError::into_inner)
        .push("k.yaml");
    let rig = Rig::start(&[Arc::clone(&a)]);
    rig.passes(1).await;
    assert_eq!(rig.serves("x"), None);
    // the next pass cannot ask for the key at all: the file is still one that was never read
    *a.denied.lock().unwrap_or_else(PoisonError::into_inner) = Some("g.yaml");
    rig.tick_until("the next pass", || *rig.status.subscribe().borrow() >= 2)
        .await;
    assert_eq!(rig.serves("x"), None);
    *a.denied.lock().unwrap_or_else(PoisonError::into_inner) = None;
    *a.refused_read
        .lock()
        .unwrap_or_else(PoisonError::into_inner) = None;
    a.unreadable
        .lock()
        .unwrap_or_else(PoisonError::into_inner)
        .clear();
    rig.tick_until("served whole", || rig.serves("x") == Some(3))
        .await;
    rig.stopped().await;
}

/// A rig with a time bound per read, past the start: the flag set file `set` arrives after the first pass.
async fn after_the_start(a: &Arc<Double>, set: &str, reads: &Arc<ManualWaiter>) -> Rig {
    a.files().remove("sets/x.yaml");
    let bound = Some(Arc::clone(reads));
    let rig = Rig::start_bounded(&[Arc::clone(a)], &[0], None, None, bound);
    rig.status.bootstrapped();
    rig.passes(1).await;
    a.put("sets/x.yaml", set);
    rig
}

/// Ticks the bound of a read until `passes` passes have ended: a tick before the wait is registered is lost.
async fn leave_reads(rig: &Rig, reads: &ManualWaiter, passes: u64) {
    let ended = wait_until(Duration::from_millis(1), async || {
        reads.tick();
        *rig.status.subscribe().borrow() >= passes
    });
    assert!(ended.await, "pass {passes} ends");
}

/// A read that was left running and ends refused by the request limit ends no wait.
#[rstest]
#[tokio::test(flavor = "multi_thread")]
async fn a_left_read_that_the_request_limit_refuses_ends_no_wait() {
    let a = Double::new(&set_of(&["f.yaml", "g.yaml"]), ONE);
    a.put("g.yaml", &ONE.replace("one:", "other:"));
    *a.slow_read.lock().unwrap_or_else(PoisonError::into_inner) = Some("g.yaml");
    let reads = Arc::new(ManualWaiter::new());
    let rig = after_the_start(&a, &set_of(&["f.yaml", "g.yaml"]), &reads).await;
    rig.ticks_until("the left read starts", || *a.parked.borrow() >= 1)
        .await;
    leave_reads(&rig, &reads, 2).await;
    assert_eq!(rig.serves("x"), None);

    *a.refused_read
        .lock()
        .unwrap_or_else(PoisonError::into_inner) = Some("g.yaml");
    a.slow_gate.add_permits(1);
    let ended = wait_until(Duration::from_millis(1), async || {
        rig.status.slow_reads() == 0
    });
    assert!(ended.await, "the left read ends");
    // the next pass cannot ask for the key at all, so what it knows of the file is what the left read gave
    *a.denied.lock().unwrap_or_else(PoisonError::into_inner) = Some("g.yaml");
    let before = *rig.status.subscribe().borrow();
    rig.tick_until("the next pass", || {
        *rig.status.subscribe().borrow() > before
    })
    .await;
    assert_eq!(rig.serves("x"), None);
    *a.denied.lock().unwrap_or_else(PoisonError::into_inner) = None;
    *a.refused_read
        .lock()
        .unwrap_or_else(PoisonError::into_inner) = None;
    rig.tick_until("served whole", || rig.serves("x") == Some(2))
        .await;
    rig.stopped().await;
}

struct FileEndedCase {
    name: &'static str,
    key: &'static str,
    error: fn() -> SourceError,
    /// Files of the prefix `d/`, which a second flag set names; none: no such set.
    folder: usize,
}

/// A file that a read found missing, or that failed before a listing which does not tell all of its prefix, does not
/// hold its flag set again when a later read of it hangs.
#[rstest]
#[case::a_read_that_found_no_object(FileEndedCase {
    name: "a read that found no object",
    key: "g.yaml",
    error: || SourceError::NotFound,
    folder: 0,
})]
#[case::a_hidden_file_under_a_listed_prefix(FileEndedCase {
    name: "a hidden file under a listed prefix",
    key: "d/.g.yaml",
    error: || SourceError::failed("down"),
    folder: 1,
})]
#[case::a_file_beyond_the_key_bound_of_a_listed_prefix(FileEndedCase {
    name: "a file beyond the key bound of a listed prefix",
    key: "d/zz.yaml",
    error: || SourceError::failed("down"),
    folder: 1001,
})]
#[tokio::test(flavor = "multi_thread")]
async fn a_file_that_ended_without_content_holds_its_set_no_more(#[case] case: FileEndedCase) {
    let a = Double::new(&set_of(&[case.key, "h.yaml"]), ONE);
    a.put(case.key, &ONE.replace("one:", "other:"));
    a.put("h.yaml", ONE);
    if case.folder > 0 {
        a.put(
            "sets/y.yaml",
            "name: y\npublic: true\nflags:\n  - prefix: d/\n",
        );
    }
    for n in 0..case.folder {
        a.put(
            &format!("d/a{n:04}.yaml"),
            &ONE.replace("one:", &format!("f{n}:")),
        );
    }
    *a.slow_read.lock().unwrap_or_else(PoisonError::into_inner) = Some("h.yaml");
    // the reads of the folder are not the ones under test
    *a.read_fails.lock().unwrap_or_else(PoisonError::into_inner) = Some(case.error);
    let reads = Arc::new(ManualWaiter::new());
    let rig = after_the_start(&a, &set_of(&[case.key, "h.yaml"]), &reads).await;
    rig.ticks_until(case.name, || *a.parked.borrow() >= 1).await;
    let failed = wait_until(Duration::from_millis(1), async || {
        a.answered
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
            .iter()
            .any(|key| key == case.key)
    });
    assert!(failed.await);
    leave_reads(&rig, &reads, 2).await;
    assert_eq!(rig.serves("x"), None);

    *a.read_fails.lock().unwrap_or_else(PoisonError::into_inner) = None;
    *a.hang_read.lock().unwrap_or_else(PoisonError::into_inner) = Some(case.key);
    rig.ticks_until(case.name, || *a.parked.borrow() >= 2).await;
    leave_reads(&rig, &reads, 3).await;
    a.slow_gate.add_permits(1);
    // the hung file does not end in this test: the set is served without it or not at all
    rig.tick_until(case.name, || rig.serves("x") == Some(1))
        .await;
    rig.stopped().await;
}

/// semaphore `yamlProblem`: a flag set file that does not decode is told by its line and the kind of the problem, never
/// by its text. The line is the reader's: for a text that does not parse, where the unfinished part starts, which for a
/// tab that indents a line is the line above.
#[rstest]
#[case::an_unknown_field("name: x\npublic: true\nnope: 1\n", "line 3: unknown field")]
#[case::a_wrong_type("name: x\npublic: true\nflags: 5\n", "line 3: wrong type")]
#[case::a_tab_indent("name: x\n\tpublic: true\n", "line 1: syntax error")]
#[case::an_open_list("name: x\npublic: true\nflags: [a\n", "line 3: syntax error")]
#[case::a_key_without_a_value("name: x\npublic\nflags:\n  - key: a\n", "line 2: syntax error")]
#[case::a_repeated_key("name: x\nname: y\n", "line 2: syntax error")]
#[tokio::test(flavor = "multi_thread")]
async fn a_flag_set_file_that_does_not_decode_is_told_by_its_kind(
    #[case] text: &str,
    #[case] told: &str,
) {
    let a = Double::new(text, ONE);
    let rig = Rig::start(&[Arc::clone(&a)]);
    rig.passes(1).await;
    let reasons = slow_of_info(&rig)[1].to_string();
    assert!(
        reasons.contains(&format!("not a flag set file: {told}\"")),
        "{told}: {reasons}"
    );
    rig.stopped().await;
}

/// A file that the start deadline cuts, not one that was left early, was never read: its flag set is not served
/// without it.
#[rstest]
#[tokio::test(flavor = "multi_thread")]
async fn a_file_that_the_start_deadline_cuts_keeps_its_set_back() {
    let a = Double::new(&set_of(&["f.yaml", "g.yaml"]), ONE);
    a.put("g.yaml", &ONE.replace("one:", "other:"));
    *a.hang_read.lock().unwrap_or_else(PoisonError::into_inner) = Some("g.yaml");
    let reads = Arc::new(ManualWaiter::new());
    let rig = Rig::start_bounded(&[Arc::clone(&a)], &[0], None, None, Some(reads));
    a.parked().await;
    rig.status.pass_start_deadline();
    rig.passes(1).await;
    assert_eq!(rig.serves("x"), None);
    rig.tick_until("served whole", || rig.serves("x") == Some(2))
        .await;
    rig.stopped().await;
}

/// What was told of a slow read leaves with its file: without that the relay would remember every removed file that was
/// slow once. So a file of the same name that comes back and reads well is not told to be read "again".
#[rstest]
#[tokio::test]
async fn a_slow_file_that_is_removed_is_not_remembered() {
    let logs = capture_logs();
    let a = Double::new(SET, ONE);
    let reads = Arc::new(ManualWaiter::new());
    let rig = Rig::start_bounded(
        &[Arc::clone(&a)],
        &[0],
        None,
        None,
        Some(Arc::clone(&reads)),
    );
    rig.status.bootstrapped();
    rig.passes(1).await;
    let set = naming("y", false, "flags", "g.yaml");
    a.put("g.yaml", ONE);
    a.put("sets/y.yaml", &set);
    rig.tick_until("the flag set y", || rig.serves("y").is_some())
        .await;

    *a.slow_read.lock().unwrap_or_else(PoisonError::into_inner) = Some("g.yaml");
    a.put("g.yaml", TWO);
    rig.schedule.tick();
    a.parked().await;
    let passes = *rig.status.subscribe().borrow();
    reads.tick();
    rig.passes(passes.saturating_add(1)).await;
    assert_eq!(
        logs.lines_with("the read of an object reached its time bound"),
        1
    );
    assert_eq!(slow_objects_of_info(&rig), serde_json::json!(1));

    a.files().remove("sets/y.yaml");
    rig.tick_until("y left", || rig.serves("y").is_none()).await;
    a.slow_gate.add_permits(1);
    // the answer that no pass asks for is dropped after a few passes, and the pass after that forgets the file
    for _ in 0..8 {
        let passes = *rig.status.subscribe().borrow();
        rig.schedule.tick();
        rig.passes(passes.saturating_add(1)).await;
    }

    assert_eq!(slow_objects_of_info(&rig), serde_json::Value::Null);

    a.put("sets/y.yaml", &set);
    rig.tick_until("y is back", || rig.serves("y") == Some(2))
        .await;
    assert_eq!(logs.lines_with("is read again"), 0);
    rig.stopped().await;
}

/// The same for files that a flag set names by their prefix, as dated files in a bucket: the prefix still covers the
/// name of a removed file, but its listing no longer gives it.
#[rstest]
#[tokio::test]
async fn slow_files_removed_from_under_a_named_prefix_are_not_remembered() {
    const FILES: usize = 200;
    let logs = capture_logs();
    let a = Double::new(BY_PREFIX, ONE);
    a.put("p/base.yaml", ONE);
    let reads = Arc::new(ManualWaiter::new());
    let rig = Rig::start_bounded(
        &[Arc::clone(&a)],
        &[0],
        None,
        None,
        Some(Arc::clone(&reads)),
    );
    rig.status.bootstrapped();
    rig.passes(1).await;
    rig.tick_until("the flag set x", || rig.serves("x") == Some(1))
        .await;

    // one flag of its own for each file
    let file = |n: usize| {
        (
            format!("p/slow-{n:03}.yaml"),
            ONE.replace("one:", &format!("k{n}:")),
        )
    };
    *a.slow_prefix.lock().unwrap_or_else(PoisonError::into_inner) = Some("p/slow-");
    for (parked, n) in (1_u64..).zip(0..FILES) {
        let (key, text) = file(n);
        a.put(&key, &text);
        rig.schedule.tick();
        a.parked_at(parked).await;
        let passes = *rig.status.subscribe().borrow();
        reads.tick();
        rig.passes(passes.saturating_add(1)).await;
        a.files().remove(&key);
        a.slow_gate.add_permits(1);
        // the answer that no pass asks for is dropped after a few passes, and the listing after that forgets the file
        for _ in 0..8 {
            let passes = *rig.status.subscribe().borrow();
            rig.schedule.tick();
            rig.passes(passes.saturating_add(1)).await;
        }
    }
    assert_eq!(
        logs.lines_with("the read of an object reached its time bound"),
        FILES
    );

    *a.slow_prefix.lock().unwrap_or_else(PoisonError::into_inner) = None;
    for (key, text) in (0..FILES).map(file) {
        a.put(&key, &text);
    }
    rig.tick_until("every file is back", || {
        rig.serves("x") == Some(FILES.saturating_add(1))
    })
    .await;
    assert_eq!(logs.lines_with("is read again"), 0);
    rig.stopped().await;
}

/// A flag set with the API key `key` (their words) and the one flag file `file`.
fn one_file_set(name: &str, key: &str, file: &str, padding: usize) -> String {
    // the double versions a file by its length: the padding makes each new text another one
    format!(
        "name: {name}\napiKeys: [{}]\nflags:\n  - key: {file}\n#{}\n",
        word_of(key),
        "#".repeat(padding)
    )
}

/// The flag sets that the two keys of a row read.
fn read_by_both(hand: &Hand) -> [Option<String>; 2] {
    let snapshot = hand.registry.load();
    [OTHER_KEY, THIRD_KEY].map(|key| {
        let set = snapshot.resolve(&word_of(key));
        set.map(|set| set.name.clone())
    })
}

/// A flag set file that loses a claim and changed its keys keeps nothing that a later change could serve again
/// (semaphore `dropChangedUnserved`). `sets/x.yaml` holds the name `x`; `sets/y.yaml` is served as `y` under
/// `OTHER_KEY` and then takes each step in turn. A step is its name, its key and whether its flag file is there.
#[rstest]
#[case::new_keys_with_the_clash_then_the_old_key(&[("x", THIRD_KEY, true), ("z", OTHER_KEY, false)])]
#[case::the_same_under_the_first_name(&[("x", THIRD_KEY, true), ("y", OTHER_KEY, false)])]
#[case::new_keys_without_a_flag_file(&[("x", THIRD_KEY, false), ("z", OTHER_KEY, false)])]
#[case::a_key_taken_by_last_good_content_then_left(
    &[("y", THIRD_KEY, false), ("x", OTHER_KEY, true), ("y", OTHER_KEY, false)]
)]
#[tokio::test]
async fn a_lost_name_with_other_keys_leaves_nothing(#[case] steps: &[(&str, &str, bool)]) {
    let double = Double::new(&one_file_set("x", SERVED_KEY, "f.yaml", 0), ONE);
    double.put("g.yaml", ONE);
    double.put("sets/y.yaml", &one_file_set("y", OTHER_KEY, "g.yaml", 0));
    let mut hand = Hand::new(&[Arc::clone(&double)]);
    hand.read(0).await;
    assert_eq!(read_by_both(&hand), [Some("y".to_owned()), None], "served");
    for (step, (name, key, there)) in steps.iter().enumerate() {
        if *there {
            double.put("g.yaml", ONE);
        } else {
            double.files().remove("g.yaml");
        }
        let text = one_file_set(
            name,
            key,
            "g.yaml",
            3_usize.saturating_mul(step.saturating_add(1)),
        );
        double.put("sets/y.yaml", &text);
        hand.read(0).await;
    }
    assert_eq!(read_by_both(&hand), [None, None]);
}

/// The same when the claim goes to a file of another source that appears together with the change.
#[rstest]
#[case::the_renamed_file_loses_its_key("moved", THIRD_KEY, "g.yaml")]
#[case::the_file_loses_its_key("y", THIRD_KEY, "g.yaml")]
#[case::the_renamed_file_loses_its_key_and_does_not_build("moved", THIRD_KEY, "missing.yaml")]
#[case::the_file_loses_its_key_and_does_not_build("y", THIRD_KEY, "missing.yaml")]
#[tokio::test]
async fn a_key_lost_to_another_source_leaves_nothing(
    #[case] name: &str,
    #[case] key: &str,
    #[case] file: &str,
) {
    let other = Double::new(&one_file_set("stays", SERVED_KEY, "f.yaml", 0), ONE);
    let double = Double::new(&one_file_set("y", OTHER_KEY, "g.yaml", 0), ONE);
    double.put("g.yaml", ONE);
    let mut hand = Hand::new(&[Arc::clone(&other), Arc::clone(&double)]);
    hand.read(0).await;
    hand.read(1).await;
    assert_eq!(read_by_both(&hand), [Some("y".to_owned()), None], "served");
    double.put("sets/x.yaml", &one_file_set(name, key, file, 3));
    other.put(
        "sets/holder.yaml",
        &one_file_set("holder", key, "f.yaml", 0),
    );
    hand.read(0).await;
    hand.read(1).await;
    let holder = Some("holder".to_owned());
    assert_eq!(read_by_both(&hand), [None, holder], "lost");
    // the winner goes and the file is back under its first key, with a flag file that is not there
    other.files().remove("sets/holder.yaml");
    double.files().remove("g.yaml");
    double.put("sets/x.yaml", &one_file_set(name, OTHER_KEY, "g.yaml", 6));
    // the file's place is read while the winner still stands, then the winner's
    hand.read(1).await;
    hand.read(0).await;
    hand.read(1).await;
    assert_eq!(read_by_both(&hand), [None, None]);
}

/// `/info` lists every unusable file of a flag set that is served (semaphore `fileProblem`). A flag set file none of
/// whose files can be read, or that only claims its keys, is listed once (`variantOf`, `pick`).
#[rstest]
#[case::served_beside_three_broken_files(
    "public: true",
    &["b1.yaml", "b2.yaml", "b3.yaml", "f.yaml"],
    &["c0/sets/x.yaml / flags c0/b1.yaml", "c0/sets/x.yaml / flags c0/b2.yaml", "c0/sets/x.yaml / flags c0/b3.yaml"]
)]
#[case::no_file_of_it_readable("public: true", &["b1.yaml", "b2.yaml", "b3.yaml"], &["c0/sets/x.yaml"])]
#[case::not_served_for_a_repeated_api_key(
    "apiKeys: [k, k]",
    &["b1.yaml", "b2.yaml", "f.yaml"],
    &["c0/sets/x.yaml"]
)]
#[tokio::test]
async fn every_unusable_file_of_a_flag_set_is_listed(
    #[case] keys: &str,
    #[case] files: &[&str],
    #[case] want: &[&str],
) {
    let double = Double::new(&set_of_files(keys, files), ONE);
    for file in ["b1.yaml", "b2.yaml", "b3.yaml"] {
        double.put(file, "one: [");
    }
    let mut hand = Hand::new(&[double]);
    hand.read(0).await;
    assert_listed(&hand, want);
}

/// The flag set file `x` that names `files` as its flag files.
fn set_of_files(keys: &str, files: &[&str]) -> String {
    let entries = ["  - key: ", &files.join("\n  - key: "), "\n"].concat();
    format!("name: x\n{keys}\nflags:\n{entries}")
}

/// `/info` lists exactly the files `want`.
fn assert_listed(hand: &Hand, want: &[&str]) {
    let report = hand.status.report();
    let told: Vec<&str> = report
        .place
        .invalid
        .iter()
        .map(|f| f.file.as_str())
        .collect();
    assert_eq!(
        (told.as_slice(), report.place.invalid_count),
        (want, want.len())
    );
}

/// The flag files that a row of the listing matrix breaks.
#[derive(Clone, Copy, PartialEq)]
enum Broken {
    /// New to the flag set: no content of them is held.
    New,
    /// Served before: their last good content stands in.
    Held,
}

/// The segments file of a row of the listing matrix.
#[derive(Clone, Copy, PartialEq)]
enum SegmentsFile {
    Absent,
    /// Served before and unchanged.
    Reads,
    /// New to the flag set and not valid: it never loaded.
    Broken,
}

/// What becomes of the build of a row of the listing matrix.
#[derive(Clone, Copy, PartialEq)]
enum Build {
    Whole,
    /// The API keys are not valid: the flag set claims them and serves nothing.
    ClaimsOnly,
    /// The request limit refuses the read of a third, new flag file.
    Cut,
}

const ONCE: &[&str] = &["c0/sets/x.yaml"];
const EACH: &[&str] = &[
    "c0/sets/x.yaml / flags c0/b1.yaml",
    "c0/sets/x.yaml / flags c0/b2.yaml",
];
const EACH_AND_THE_REFUSED: &[&str] = &[
    "c0/sets/x.yaml / flags c0/b1.yaml",
    "c0/sets/x.yaml / flags c0/b2.yaml",
    "c0/sets/x.yaml / flags c0/c.yaml",
];

/// `/info` lists the files of a flag set file one by one only when the version that is there now is built from
/// something that reads: else the flag set file once (semaphore `variantOf`, `pick`).
#[rstest]
#[case::new_alone(Broken::New, SegmentsFile::Absent, Build::Whole, ONCE)]
#[case::new_alone_claimed(Broken::New, SegmentsFile::Absent, Build::ClaimsOnly, ONCE)]
#[case::new_alone_cut(Broken::New, SegmentsFile::Absent, Build::Cut, ONCE)]
#[case::new_segments_read(Broken::New, SegmentsFile::Reads, Build::Whole, ONCE)]
#[case::new_segments_read_claimed(Broken::New, SegmentsFile::Reads, Build::ClaimsOnly, ONCE)]
#[case::new_segments_read_cut(Broken::New, SegmentsFile::Reads, Build::Cut, ONCE)]
#[case::new_segments_broken(Broken::New, SegmentsFile::Broken, Build::Whole, ONCE)]
#[case::new_segments_broken_claimed(Broken::New, SegmentsFile::Broken, Build::ClaimsOnly, ONCE)]
#[case::new_segments_broken_cut(Broken::New, SegmentsFile::Broken, Build::Cut, ONCE)]
#[case::held_alone(Broken::Held, SegmentsFile::Absent, Build::Whole, ONCE)]
#[case::held_alone_claimed(Broken::Held, SegmentsFile::Absent, Build::ClaimsOnly, ONCE)]
#[case::held_alone_cut(Broken::Held, SegmentsFile::Absent, Build::Cut, ONCE)]
#[case::held_segments_read(Broken::Held, SegmentsFile::Reads, Build::Whole, EACH)]
#[case::held_segments_read_claimed(Broken::Held, SegmentsFile::Reads, Build::ClaimsOnly, ONCE)]
#[case::held_segments_read_cut(Broken::Held, SegmentsFile::Reads, Build::Cut, EACH_AND_THE_REFUSED)]
#[case::held_segments_broken(Broken::Held, SegmentsFile::Broken, Build::Whole, ONCE)]
#[case::held_segments_broken_claimed(Broken::Held, SegmentsFile::Broken, Build::ClaimsOnly, ONCE)]
#[case::held_segments_broken_cut(Broken::Held, SegmentsFile::Broken, Build::Cut, ONCE)]
#[tokio::test]
async fn broken_flag_files_are_listed_as_the_version_is_built(
    #[case] broken: Broken,
    #[case] segments: SegmentsFile,
    #[case] build: Build,
    #[case] want: &[&str],
) {
    let entry = "segments:\n  - key: seg/s.yaml\n";
    let both = ["b1.yaml", "b2.yaml"];
    let first: &[&str] = match broken {
        Broken::New => &["f.yaml"],
        Broken::Held => &both,
    };
    let mut before = set_of_files("public: true", first);
    if segments == SegmentsFile::Reads {
        before.push_str(entry);
    }
    let double = Double::new(&before, ONE);
    for file in both {
        double.put(file, ONE);
    }
    double.put("seg/s.yaml", SEGMENTS);
    let mut hand = Hand::new(&[Arc::clone(&double)]);
    hand.read(0).await;
    assert_eq!(hand.serves("x"), Some(1), "served");

    for file in both {
        double.put(file, "one: [");
    }
    let mut files = both.to_vec();
    if build == Build::Cut {
        double.put("c.yaml", ONE);
        files.push("c.yaml");
        *double
            .refused_read
            .lock()
            .unwrap_or_else(PoisonError::into_inner) = Some("c.yaml");
    }
    let keys = if build == Build::ClaimsOnly {
        "apiKeys: ['']"
    } else {
        "public: true"
    };
    let mut after = set_of_files(keys, &files);
    if segments == SegmentsFile::Broken {
        double.put("seg/s.yaml", "segments: [");
    }
    if segments != SegmentsFile::Absent {
        after.push_str(entry);
    }
    double.put("sets/x.yaml", &after);
    hand.read(0).await;
    assert_listed(&hand, want);
}

/// A flag set file that lost a claim is listed once, also when an object key holds the text that separates a flag set
/// file from its files; the files of another flag set file whose key begins with that of the loser are listed still.
#[rstest]
#[case::the_loser_holds_the_separator("sets/team / x.yaml", None, &["c1/sets/team / x.yaml"])]
#[case::another_file_begins_with_the_loser(
    "sets/team.yaml",
    Some("sets/team.yaml / y.yaml"),
    &["c1/sets/team.yaml", "c1/sets/team.yaml / y.yaml / flags c1/b1.yaml"]
)]
#[tokio::test]
async fn a_lost_flag_set_file_takes_its_own_files_only(
    #[case] lost: &str,
    #[case] other: Option<&str>,
    #[case] want: &[&str],
) {
    let winner = Double::new(&keyed("x"), ONE);
    let loser = Double::new(SET, ONE);
    loser.files().remove("sets/x.yaml");
    loser.put("b1.yaml", "one: [");
    let set = |name: &str, key: &str| {
        let keys = format!("apiKeys: [{key}]");
        set_of_files(&keys, &["f.yaml", "b1.yaml"]).replacen('x', name, 1)
    };
    loser.put(lost, &set("z", &word_of(SERVED_KEY)));
    if let Some(other) = other {
        loser.put(other, &set("y", "k"));
    }
    let mut hand = Hand::new(&[winner, loser]);
    hand.read(0).await;
    hand.read(1).await;
    assert_listed(&hand, want);
}

struct AskedCase {
    seconds: u64,
    fail: bool,
    /// The least wait before the next pass.
    wait: u64,
}

/// The pass after a wait that a store asked for is not scheduled before its end (the backoff still applies when it is
/// longer), and a refresh is told of the wait unless the pass also failed for another reason.
#[rstest]
#[case::a_wait_longer_than_the_backoff(AskedCase { seconds: 86_400, fail: false, wait: 86_400 })]
#[case::a_wait_shorter_than_the_backoff(AskedCase { seconds: 1, fail: false, wait: 60 })]
#[case::another_failure_is_named(AskedCase { seconds: 86_400, fail: true, wait: 86_400 })]
#[tokio::test]
async fn a_wait_that_a_store_asked_for(#[case] case: AskedCase) {
    let logs = capture_logs();
    let double = Double::new(SET, ONE);
    let until = jiff::Timestamp::UNIX_EPOCH;
    *double.wait.lock().unwrap_or_else(PoisonError::into_inner) = Some(Asked {
        left: Duration::from_secs(case.seconds),
        until,
    });
    double.fail.store(case.fail, Ordering::SeqCst);
    let rig = Rig::start(&[Arc::clone(&double)]);
    rig.passes(1).await;
    let gate = rig.places.get(0).unwrap();
    let told = tokio::time::timeout(test_timeout(), gate.refresh_for(None))
        .await
        .unwrap();
    let want = if case.fail {
        RefreshError::Pass
    } else {
        RefreshError::Waiting { until }
    };
    assert_eq!(told, Err(want));
    let first = rig.schedule.delays()[0];
    assert!(first >= Duration::from_secs(case.wait), "{first:?}");
    // one line for the wait, however many passes meet it
    assert_eq!(
        logs.lines_with("flag source: waiting, as its store asked"),
        1
    );
}

/// A wait that ends after `startTimeout` is told as one that fails the start, and the next pass still waits for it.
#[rstest]
#[tokio::test]
async fn a_wait_past_the_start_deadline_is_told_as_one() {
    let logs = capture_logs();
    let double = Double::new(SET, ONE);
    let wait = Duration::from_hours(24);
    *double.wait.lock().unwrap_or_else(PoisonError::into_inner) = Some(Asked {
        left: wait,
        until: jiff::Timestamp::UNIX_EPOCH,
    });
    let reads = Arc::new(ManualWaiter::new());
    let rig = Rig::start_timed(&double, &reads);
    rig.passes(1).await;
    assert!(wait_until(Duration::from_millis(1), async || rig.schedule.waits() >= 1).await);
    assert_eq!(
        (
            logs.lines_with("past the start deadline"),
            rig.schedule.delays().first().copied()
        ),
        (1, Some(wait))
    );
}
