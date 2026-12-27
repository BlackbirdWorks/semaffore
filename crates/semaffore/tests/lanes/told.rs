//! What the lines and the report of the relay say of a flag set file.

use super::Double;
use super::Hand;
use super::KEYED_SET;
use super::ONE;
use super::Rig;
use super::SERVED_KEY;
use super::SET;
use super::TWO;
use super::asked;
use super::decoded;
use super::keyed;
use super::set_of;
use super::slow_of_info;
use semaffore_core::Readiness;
use semaffore_core::SetSource;
use semaffore_core::SourceError;
use semaffore_testhelpers::ManualWaiter;
use semaffore_testhelpers::capture_logs;
use std::sync::Arc;
use std::sync::PoisonError;
use std::sync::atomic::AtomicBool;

/// semaphore `notePublic`: a flag set served without a key is named, at the start and when a reload makes it public.
#[tokio::test]
async fn a_public_flag_set_is_named_at_the_start_and_when_it_becomes_public() {
    const TOLD: &str = "flag set is served without an API key (public)";
    struct Case {
        name: &'static str,
        public_at_first: bool,
        /// The reload changes the flag file too; without it only the flag set file changes.
        flags_change: bool,
    }
    let cases = [
        Case {
            name: "public at the start",
            public_at_first: true,
            flags_change: true,
        },
        Case {
            name: "made public by a reload",
            public_at_first: false,
            flags_change: true,
        },
        Case {
            name: "made public by a change of its keys alone",
            public_at_first: false,
            flags_change: false,
        },
    ];
    for case in cases {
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
        assert_eq!(logs.lines_with(TOLD), at_start, "{}: start", case.name);
        rig.schedule.tick();
        rig.passes(2).await;
        assert_eq!(logs.lines_with(TOLD), at_start, "{}: unchanged", case.name);
        double.put("sets/x.yaml", SET);
        if case.flags_change {
            double.put("f.yaml", TWO);
        }
        rig.schedule.tick();
        rig.passes(3).await;
        assert_eq!(
            logs.lines_with(TOLD),
            at_start.saturating_add(1),
            "{}: changed",
            case.name
        );
        let told = logs.text();
        let named = told.lines().filter(|line| line.contains(TOLD));
        for line in named {
            assert!(line.contains("c0/sets/x.yaml"), "{}: {line}", case.name);
            assert!(line.contains("flagSet=x"), "{}: {line}", case.name);
        }
        assert!(!told.contains(&decoded(SERVED_KEY)), "{}: a key", case.name);
        rig.stopped().await;
    }
}

/// semaphore `Readiness.state` and `/info` `invalidCount`: a refused flag set file is degraded, also when nothing else
/// is served.
#[tokio::test]
async fn a_refused_flag_set_file_is_degraded_and_counted() {
    struct Case {
        name: &'static str,
        set: &'static str,
        want: Readiness,
        invalid: usize,
        /// Two places hold the file.
        overlap: bool,
    }
    let cases = [
        Case {
            name: "served",
            set: SET,
            want: Readiness::Ready("serving"),
            invalid: 0,
            overlap: false,
        },
        Case {
            name: "neither keys nor public",
            set: KEYED_SET,
            want: Readiness::Ready("degraded"),
            invalid: 1,
            overlap: false,
        },
        Case {
            name: "one refused file in two places",
            set: KEYED_SET,
            want: Readiness::Ready("degraded"),
            invalid: 1,
            overlap: true,
        },
    ];
    for case in cases {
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
        assert_eq!(rig.status.readiness(), case.want, "{}", case.name);
        let report = rig.status.report();
        assert_eq!(report.place.invalid_count, case.invalid, "{}", case.name);
        rig.stopped().await;
    }
}

/// A file with a fault of its keys and another fault, in the order semaphore finds them: its reader goes past an unknown
/// field to `apiKeys` (`DecodeSetFile`), and it checks the name before the keys (`claimsOf`).
#[tokio::test]
async fn a_file_with_two_faults_is_judged_as_semaphore_judges_it() {
    struct Case {
        name: &'static str,
        edit: &'static str,
        kept: Option<usize>,
    }
    let cases = [
        Case {
            name: "an unknown key, then a bad entry",
            edit: "name: x\nnope: 1\napiKeys: [12]\nflags:\n  - key: f.yaml\n",
            kept: None,
        },
        Case {
            name: "a bad entry, then an unknown key",
            edit: "name: x\napiKeys: [12]\nnope: 1\nflags:\n  - key: f.yaml\n",
            kept: None,
        },
        Case {
            name: "an unknown key, then a bad public",
            edit: "name: x\nnope: 1\npublic: \"yes\"\nflags:\n  - key: f.yaml\n",
            kept: None,
        },
        Case {
            name: "a field twice beside a bad entry",
            edit: "name: x\napiKeys: [12]\nname: x\nflags:\n  - key: f.yaml\n",
            kept: Some(1),
        },
        Case {
            name: "an unknown key alone",
            edit: "name: x\npublic: true\nnope: 1\nflags:\n  - key: f.yaml\n",
            kept: Some(1),
        },
        Case {
            name: "a reserved name and neither keys nor public",
            edit: "name: default\nflags:\n  - key: f.yaml\n",
            kept: Some(1),
        },
    ];
    for case in cases {
        let double = Double::new(SET, ONE);
        let rig = Rig::start(&[Arc::clone(&double)]);
        rig.passes(1).await;
        double.put("sets/x.yaml", case.edit);
        rig.schedule.tick();
        rig.passes(2).await;
        assert_eq!(rig.serves("x"), case.kept, "{}", case.name);
        rig.stopped().await;
    }
}

/// semaphore `keyedOnlyOf`: a public flag set that names a file as a segments file does not name it as a flag file, and
/// one with a problem names nothing. What was read under keys alone is read again for a public one.
#[tokio::test]
async fn what_names_a_file_publicly_is_told_by_the_kind_of_naming() {
    let other = "other:\n  variations: {a: 1, b: 0}\n  defaultRule: {name: d, variation: a}\n";
    let keyed = "apiKeys: [set-x]\nflags:\n  - key: f.yaml\n";
    let public = |rest: &str| format!("name: z\npublic: true\nflags:\n  - key: g.yaml\n{rest}");
    let double = Double::new(keyed, ONE);
    double.put("g.yaml", other);
    double.put("sets/z.yaml", &public("segments:\n  - key: f.yaml\n"));
    let rig = Rig::start(&[Arc::clone(&double)]);
    rig.passes(1).await;
    let before = asked(&double, "f.yaml");
    double.put("sets/z.yaml", &public("  - key: f.yaml\n"));
    rig.schedule.tick();
    rig.passes(2).await;
    assert_eq!(rig.serves("z"), Some(2));
    assert_eq!(asked(&double, "f.yaml"), before + 1, "read again");
    rig.stopped().await;

    // a public flag set whose other entry cannot be listed: it is not given what a keyed one read
    let double = Double::new(keyed, ONE);
    double.put("g.yaml", other);
    double.put("sets/z.yaml", &public("  - key: f.yaml\n  - prefix: q/\n"));
    *double.denied.lock().unwrap_or_else(PoisonError::into_inner) = Some("q/");
    let rig = Rig::start(&[Arc::clone(&double)]);
    rig.passes(1).await;
    assert_eq!(asked(&double, "f.yaml"), 2, "read for each");
    rig.stopped().await;
}

/// The report of a pass counts a flag set name once, also when the file that lost a key and the one that took the
/// name both have a state (semaphore serves one flag set per name).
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

/// semaphore `yamlProblem`: a flag set file that does not decode is told by its line and the kind of the problem, never
/// by its text.
#[tokio::test(flavor = "multi_thread")]
async fn a_flag_set_file_that_does_not_decode_is_told_by_its_kind() {
    let cases = [
        ("name: x\npublic: true\nnope: 1\n", "line 3: unknown field"),
        ("name: x\npublic: true\nflags: 5\n", "line 3: wrong type"),
        ("name: x\n\tpublic: true\n", "line 2: syntax error"),
        ("name: x\npublic: true\nflags: [a\n", "line 4: syntax error"),
        (
            "name: x\npublic\nflags:\n  - key: a\n",
            "line 3: syntax error",
        ),
        ("name: x\nname: y\n", "line 2: syntax error"),
    ];
    for (text, told) in cases {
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
}

/// A file that the start deadline cuts, not one that was left early, was never read: its flag set is not served
/// without it.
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
