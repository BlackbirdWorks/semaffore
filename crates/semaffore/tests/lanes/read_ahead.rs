//! Files read ahead of the pass: how many at once, the byte budget, and slow or refused reads.

use super::Double;
use super::GUARD;
use super::ONE;
use super::Rig;
use super::SET;
use super::TWO;
use super::set_of;
use semaffore_core::SourceError;
use semaffore_testhelpers::ManualWaiter;
use semaffore_testhelpers::scaled;
use semaffore_testhelpers::wait_until;
use std::sync::Arc;
use std::sync::PoisonError;
use std::sync::atomic::Ordering;
use std::time::Duration;

/// Nothing is read ahead that no build of the pass reads: a file under a prefix that is hidden or not YAML, and every
/// file of a flag set file with a prefix over its bound.
#[tokio::test]
async fn only_what_the_pass_reads_is_read_ahead() {
    struct Case {
        name: &'static str,
        set: &'static str,
        files: &'static [&'static str],
        /// How many more files are put under `big/`.
        many: usize,
        want: &'static [&'static str],
    }
    let cases = [
        Case {
            name: "a prefix with a hidden file and one that is not YAML",
            set: "name: y\napiKeys: [k]\nflags:\n  - prefix: p/\n",
            files: &["p/.draft.yaml", "p/a.txt", "p/live.yaml"],
            many: 0,
            want: &["f.yaml", "p/live.yaml", "sets/x.yaml", "sets/y.yaml"],
        },
        Case {
            name: "a named file beside a prefix over its bound",
            set: "name: y\napiKeys: [k]\nflags:\n  - key: g.yaml\n  - prefix: big/\n",
            files: &["g.yaml"],
            many: 1001,
            want: &["f.yaml", "sets/x.yaml", "sets/y.yaml"],
        },
    ];
    for case in cases {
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
        assert_eq!(asked, case.want, "{}", case.name);
        rig.stopped().await;
    }
}

/// No more than 8 reads run at once, also with a file that was not read ahead, and the files of a flag set file that
/// takes a name over are read with the others.
#[tokio::test(flavor = "multi_thread")]
async fn a_file_that_was_not_read_ahead_waits_for_a_reader() {
    struct Case {
        name: &'static str,
        /// The flag set files before the eight others.
        first: &'static [(&'static str, &'static str)],
        /// A flag set file that a later pass finds, beside new versions of the files of the eight; none holds the files
        /// of the first pass.
        later: Option<(&'static str, &'static str)>,
    }
    let cases = [
        Case {
            // what is held was read under a key: a public flag set reads it again
            name: "a public file that names what another one holds under its key",
            first: &[(
                "sets/a.yaml",
                "name: a\napiKeys: [ka]\nflags:\n  - key: p/first/f.yaml\n",
            )],
            later: Some((
                "sets/b.yaml",
                "name: b\npublic: true\nflags:\n  - key: p/first/f.yaml\n",
            )),
        },
        Case {
            name: "the second file of a name that the first gives up",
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
        },
    ];
    for case in cases {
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
            let waiting = wait_until(Duration::from_millis(1), scaled(GUARD), async || {
                reads.waits() >= before.saturating_add(10)
            })
            .await;
            assert!(waiting, "{}: the readers are busy", case.name);
        } else {
            let mut parked = double.parked.subscribe();
            let waiting = tokio::time::timeout(scaled(GUARD), parked.wait_for(|n| *n >= 8))
                .await
                .is_ok_and(|waited| waited.is_ok());
            assert!(waiting, "{}: the readers are busy", case.name);
            let first = double
                .asked
                .lock()
                .unwrap_or_else(PoisonError::into_inner)
                .iter()
                .any(|key| key == "p/first/f.yaml");
            assert!(first, "{}: read with the others", case.name);
        }
        double.slow_gate.add_permits(100);
        rig.passes(if case.later.is_some() { 2 } else { 1 }).await;
        assert_eq!(double.most_held.load(Ordering::SeqCst), 8, "{}", case.name);
        rig.stopped().await;
    }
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

/// The files of one pass are read with up to 8 readers, as semaphore reads them (`polling.DefaultConcurrency`): all 8
/// are in flight together and never more.
#[tokio::test(flavor = "multi_thread")]
async fn a_pass_reads_up_to_eight_files_at_once() {
    struct Case {
        name: &'static str,
        /// The reads under this prefix are held.
        held: &'static str,
        /// The files are held on a pass after the start and not on the first.
        later: bool,
    }
    let cases = [
        Case {
            name: "flag set files at the start",
            held: "sets/",
            later: false,
        },
        Case {
            name: "flag files at the start",
            held: "flags/",
            later: false,
        },
        Case {
            name: "flag set files of a later pass",
            held: "sets/",
            later: true,
        },
        Case {
            name: "flag files of a later pass",
            held: "flags/",
            later: true,
        },
    ];
    for case in cases {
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
        let all = tokio::time::timeout(scaled(GUARD), parked.wait_for(|n| *n >= 8))
            .await
            .is_ok_and(|waited| waited.is_ok());
        assert!(all, "{}: 8 reads are in flight together", case.name);
        // the time bound of each counts from its start, not from when the pass comes to it
        let counting = wait_until(Duration::from_millis(1), scaled(GUARD), async || {
            reads.waits() >= 8
        })
        .await;
        assert!(counting, "{}: the bound of each read runs", case.name);
        // one read ends at a time, each making room for one more
        for released in 1..=12_u64 {
            double.slow_gate.add_permits(1);
            let next = released.saturating_add(8);
            let more = tokio::time::timeout(scaled(GUARD), parked.wait_for(|n| *n >= next))
                .await
                .is_ok_and(|waited| waited.is_ok());
            assert!(more, "{}: read {next}", case.name);
        }
        double.slow_gate.add_permits(8);
        rig.passes(if case.later { 2 } else { 1 }).await;
        assert_eq!(double.most_held.load(Ordering::SeqCst), 8, "{}", case.name);
        assert_eq!(rig.registry.load().sets().count(), 20, "{}", case.name);
        rig.stopped().await;
    }
}

/// What a pass serves and tells does not depend on the order in which the reads of its files end.
#[tokio::test(flavor = "multi_thread")]
async fn reads_at_once_give_the_results_of_one_at_a_time() {
    struct Case {
        name: &'static str,
        /// The reads under this prefix end only after the others.
        last: Option<&'static str>,
    }
    let cases = [
        Case {
            name: "as they come",
            last: None,
        },
        Case {
            name: "the winner of the key is read last",
            last: Some("sets/10"),
        },
    ];
    for case in cases {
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
            let held = tokio::time::timeout(scaled(GUARD), parked.wait_for(|n| *n >= 1))
                .await
                .is_ok_and(|waited| waited.is_ok());
            assert!(held, "{}: held", case.name);
            // a read that is not held answers as it is asked: all 20 asked are 19 ended
            let others = wait_until(Duration::from_millis(1), scaled(GUARD), async || {
                let asked = double.asked.lock().unwrap_or_else(PoisonError::into_inner);
                asked.len() >= 20
            })
            .await;
            assert!(others, "{}: the others are read", case.name);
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
        assert_eq!(served, want, "{}", case.name);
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
            ],
            "{}",
            case.name
        );
        rig.stopped().await;
    }
}

/// After the first read a pass downloads only the files whose listing entry changed, as semaphore decides it by the
/// marker of the listing (`polling.held`, `s3store`: `ETag/size`): the rest is known from the listing alone.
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

/// Runs every task that can run, on a current-thread runtime: what is not asked for afterwards is not started.
async fn run_until_idle() {
    for _ in 0..1000 {
        tokio::task::yield_now().await;
    }
}

/// Only a request that has not answered by the start bound is given up: an answer that was read ahead is taken.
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
    let answered = wait_until(Duration::from_millis(1), scaled(GUARD), async || {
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
    let all_ended = wait_until(Duration::from_millis(1), scaled(GUARD), async || {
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
const SET_FILE_BOUND: Duration = Duration::from_secs(30);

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

/// A flag set file that hangs at start is waited for until half of the start, also when every other flag set file has
/// answered, so a file that is only slow is served with the first ready answer. At the bound the 99 others are served.
#[tokio::test(flavor = "multi_thread")]
async fn one_hung_set_file_among_100_is_waited_for_to_its_bound() {
    struct Case {
        name: &'static str,
        hung: &'static str,
        answers_in_time: bool,
    }
    let case = |name, hung, answers_in_time| Case {
        name,
        hung,
        answers_in_time,
    };
    let cases = [
        case("the first file of the listing", "sets/100.yaml", false),
        case("a file in the middle", "sets/150.yaml", false),
        case("the last file", "sets/199.yaml", false),
        case("it answers before the bound", "sets/150.yaml", true),
    ];
    for case in cases {
        let name = case.name;
        let double = hundred_sets();
        *double
            .slow_read
            .lock()
            .unwrap_or_else(PoisonError::into_inner) = Some(case.hung);
        let reads = Arc::new(ManualWaiter::new());
        let rig = Rig::start_timed(&double, &reads);
        rig.status.bootstrapped();
        let others = wait_until(Duration::from_millis(1), scaled(GUARD), async || {
            answered_under(&double, "sets/") == 99 && !reads.delays().is_empty()
        });
        assert!(others.await, "{name}: the 99 others answer");
        run_until_idle().await;
        assert_eq!(reads.delays(), [SET_FILE_BOUND], "{name}");
        assert_eq!(rig.status.passes(), 0, "{name}");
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
}

/// How many reads of keys with `prefix` have ended.
fn answered_under(double: &Double, prefix: &str) -> usize {
    let answered = double
        .answered
        .lock()
        .unwrap_or_else(PoisonError::into_inner);
    answered
        .iter()
        .filter(|key| key.starts_with(prefix))
        .count()
}

/// A store that is slow for the flag set files loses no flag set from the first pass: the reads answer one after
/// another, within their bound, and every one of them is waited for.
#[tokio::test]
async fn flag_set_files_that_are_all_slow_are_waited_for() {
    let cases = [
        // one answers at once, listed before the slow ones
        ("all but one", "sets/1", 101),
        // every flag set file is slow
        ("all of them", "sets/", 100),
    ];
    for (name, slow, count) in cases {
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
        let full = wait_until(Duration::from_millis(1), scaled(GUARD), async || {
            double.held_reads.load(Ordering::SeqCst) == 8
        });
        assert!(full.await, "{name}: every reader is taken");
        for n in 1..=100 {
            run_until_idle().await;
            if rig.status.passes() > 0 {
                break;
            }
            double.slow_gate.add_permits(1);
            let one = wait_until(Duration::from_millis(1), scaled(GUARD), async || {
                answered_under(&double, slow) >= n
            });
            assert!(one.await, "{name}: read {n} answers");
        }
        rig.passes(1).await;
        assert_eq!(rig.registry.load().sets().count(), count, "{name}");
        rig.stopped().await;
    }
}

/// Two flag set files claim one name and one of them hangs at start: the other has the name until the hung one answers,
/// and then the first of the listing has it, as when both answer at once.
#[tokio::test(flavor = "multi_thread")]
async fn a_name_claimed_twice_is_decided_when_the_hung_file_answers() {
    struct Case {
        name: &'static str,
        hung: &'static str,
        /// The flags of the set while the file hangs.
        meanwhile: usize,
    }
    let cases = [
        Case {
            name: "the first of the listing hangs",
            hung: "sets/a.yaml",
            meanwhile: 2,
        },
        Case {
            name: "the second of the listing hangs",
            hung: "sets/b.yaml",
            meanwhile: 1,
        },
    ];
    for case in cases {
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
        let other = wait_until(Duration::from_millis(1), scaled(GUARD), async || {
            answered_under(&double, "sets/") == 1 && !reads.delays().is_empty()
        });
        assert!(other.await, "{}: the other file answers", case.name);
        reads.tick();
        rig.passes(1).await;
        assert_eq!(rig.serves("n"), Some(case.meanwhile), "{}", case.name);

        double.slow_gate.add_permits(1);
        let ended = wait_until(Duration::from_millis(1), scaled(GUARD), async || {
            rig.status.slow_reads() == 0
        });
        assert!(ended.await, "{}", case.name);
        // the pass that runs now may have begun before the answer: the one after it has it
        let after = rig.status.passes().saturating_add(2);
        rig.tick_until(case.name, || rig.status.passes() >= after)
            .await;
        assert_eq!(rig.serves("n"), Some(1), "{}", case.name);
        rig.stopped().await;
    }
}

/// After a pass has taken a refusal of the request limit it starts nothing more ahead, also not the files that it
/// queues afterwards.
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

/// A request that the request limit refuses is no read: a flag set that was never served goes on waiting for the file.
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
    rig.tick_until("the next pass", || rig.status.passes() >= 2)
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
    let ended = wait_until(Duration::from_millis(1), scaled(GUARD), async || {
        reads.tick();
        rig.status.passes() >= passes
    });
    assert!(ended.await, "pass {passes} ends");
}

/// A read that was left running and ends refused by the request limit ends no wait.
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
    let ended = wait_until(Duration::from_millis(1), scaled(GUARD), async || {
        rig.status.slow_reads() == 0
    });
    assert!(ended.await, "the left read ends");
    // the next pass cannot ask for the key at all, so what it knows of the file is what the left read gave
    *a.denied.lock().unwrap_or_else(PoisonError::into_inner) = Some("g.yaml");
    let before = rig.status.passes();
    rig.tick_until("the next pass", || rig.status.passes() > before)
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

/// A file that a read found missing, or that failed before a listing which does not tell all of its prefix, does not
/// hold its flag set again when a later read of it hangs.
#[tokio::test(flavor = "multi_thread")]
async fn a_file_that_ended_without_content_holds_its_set_no_more() {
    struct Case {
        name: &'static str,
        key: &'static str,
        error: fn() -> SourceError,
        /// Files of the prefix `d/`, which a second flag set names; none: no such set.
        folder: usize,
    }
    let cases = [
        Case {
            name: "a read that found no object",
            key: "g.yaml",
            error: || SourceError::NotFound,
            folder: 0,
        },
        Case {
            name: "a hidden file under a listed prefix",
            key: "d/.g.yaml",
            error: || SourceError::failed("down"),
            folder: 1,
        },
        Case {
            name: "a file beyond the key bound of a listed prefix",
            key: "d/zz.yaml",
            error: || SourceError::failed("down"),
            folder: 1001,
        },
    ];
    for case in cases {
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
        let failed = wait_until(Duration::from_millis(1), scaled(GUARD), async || {
            a.answered
                .lock()
                .unwrap_or_else(PoisonError::into_inner)
                .iter()
                .any(|key| key == case.key)
        });
        assert!(failed.await, "{}", case.name);
        leave_reads(&rig, &reads, 2).await;
        assert_eq!(rig.serves("x"), None, "{}", case.name);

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
}
