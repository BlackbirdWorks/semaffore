//! What the watcher of a connection asks: `watch_plan`, `meta_connections`, `watch_due`, `watch_probe`, `watch_overdue`,
//! `watch_pass_lines` and `refresh_held_by_connection`.

use std::sync::Arc;
use std::time::Duration;

use rstest::rstest;
use semaffore_core::{
    DEFAULT_VERSION_INTERVAL, Due, LookupSpec, PassLines, Plan, Segments, SnapshotSpec,
    SnapshotVersion,
};
use semaffore_testhelpers::{ManualTicker, MemoryStore};

use crate::snapshot;

struct Rig {
    store: Arc<MemoryStore>,
    segments: Segments,
    clock: Arc<ManualTicker>,
}

/// No segment yet, over a store that holds `alice`, as connection `v`.
fn rig() -> Rig {
    let store = Arc::new(MemoryStore::new());
    store.put_set("set", &["alice"]);
    let clock = Arc::new(ManualTicker::default());
    let mut segments = Segments::new(Arc::<ManualTicker>::clone(&clock), 0);
    segments.add_store("v", Arc::<MemoryStore>::clone(&store));
    Rig {
        store,
        segments,
        clock,
    }
}

fn held() -> LookupSpec {
    LookupSpec {
        hold: true,
        ..semaffore_testhelpers::lookup_spec("set".to_owned())
    }
}

fn keyed_snapshot() -> SnapshotSpec {
    SnapshotSpec {
        version: SnapshotVersion::Key("v-key".to_owned()),
        interval: Duration::from_secs(9),
        ..snapshot("v")
    }
}

fn versioned_lookup() -> LookupSpec {
    LookupSpec {
        version_key: Some("v-key".to_owned()),
        interval: Duration::from_secs(7),
        ..semaffore_testhelpers::lookup_spec("set".to_owned())
    }
}

#[rstest]
#[case::no_segment(None, None, Plan::default())]
#[case::a_snapshot_with_no_version(
    Some(snapshot("v")),
    None,
    Plan { snapshots: Some(DEFAULT_VERSION_INTERVAL), lookups: None }
)]
#[case::a_snapshot_with_a_version_key(
    Some(keyed_snapshot()),
    None,
    Plan { snapshots: Some(Duration::from_secs(9)), lookups: None }
)]
#[case::a_lookup_with_nothing_to_follow(
    None,
    Some(semaffore_testhelpers::lookup_spec("set".to_owned())),
    Plan::default()
)]
#[case::a_lookup_with_a_version_key(
    None,
    Some(versioned_lookup()),
    Plan { snapshots: None, lookups: Some(Duration::from_secs(7)) }
)]
fn watch_plan(
    #[case] snapshot: Option<SnapshotSpec>,
    #[case] lookup: Option<LookupSpec>,
    #[case] want: Plan,
) {
    let mut rig = rig();
    if let Some(spec) = snapshot {
        rig.segments.add_snapshot("n", spec);
    }
    if let Some(spec) = lookup {
        rig.segments.add_lookup("l", spec);
    }
    assert_eq!(rig.segments.watch_plan("v"), want);
}

#[rstest]
#[case::a_connection_with_something_to_follow(true, &["v"])]
#[case::one_with_nothing(false, &[])]
fn meta_connections(#[case] follows: bool, #[case] want: &[&str]) {
    let mut rig = rig();
    let spec = if follows {
        versioned_lookup()
    } else {
        semaffore_testhelpers::lookup_spec("set".to_owned())
    };
    rig.segments.add_lookup("l", spec);
    assert_eq!(rig.segments.meta_connections(), want);
}

// The first call is at 0 s, the second at `at`. `loaded`: whether the set was read in between. `want`: whether the
// snapshots are due at `at`: at the interval, or after a second while a set is not loaded.
#[rstest]
#[case::loaded_before_the_interval(true, 4, false)]
#[case::loaded_at_the_interval(true, 5, true)]
#[case::not_loaded_after_a_second(false, 1, true)]
#[case::not_loaded_at_once(false, 0, false)]
#[tokio::test]
async fn watch_due(#[case] loaded: bool, #[case] at: u64, #[case] want: bool) {
    let mut rig = rig();
    rig.segments.add_snapshot("n", snapshot("v"));
    let mut jitter = |_: Duration| Duration::ZERO;
    let first = rig.segments.watch_due("v", Duration::ZERO, &mut jitter);
    assert!(first.snapshots);
    if loaded {
        assert_eq!(rig.segments.refresh().await, 0);
    }
    let due = rig
        .segments
        .watch_due("v", Duration::from_secs(at), &mut jitter);
    assert_eq!(
        due,
        Due {
            snapshots: want,
            lookups: false
        }
    );
}

// The checks asked for at 0 s, then again at `at`: a store is not asked more than once a second.
#[rstest]
#[case::at_once(0, [1, 0])]
#[case::after_a_second(1, [1, 1])]
fn watch_probe(#[case] at: u64, #[case] want: [usize; 2]) {
    let mut rig = rig();
    rig.store.script_init([]);
    rig.segments.add_snapshot("n", snapshot("v"));
    let due = rig
        .segments
        .watch_due("v", Duration::ZERO, &mut |_| Duration::ZERO);
    assert!(due.snapshots);
    let asked = [0, at].map(|at| rig.segments.watch_probe("v", Duration::from_secs(at)).len());
    assert_eq!(asked, want);
}

// A set with a version key is overdue after more than three intervals of 9 s without a read. `want`: the snapshot segments in error.
#[rstest]
#[case::three_intervals(27, 0)]
#[case::longer(28, 1)]
#[tokio::test]
async fn watch_overdue(#[case] at: u64, #[case] want: usize) {
    let mut rig = rig();
    rig.segments.add_snapshot("n", keyed_snapshot());
    let due = rig
        .segments
        .watch_due("v", Duration::ZERO, &mut |_| Duration::ZERO);
    assert!(due.snapshots);
    assert_eq!(rig.segments.refresh().await, 0);
    // the first look notes when the set was last read
    rig.segments.watch_overdue("v");
    rig.clock.advance(Duration::from_secs(at));
    rig.segments.watch_overdue("v");
    assert_eq!(rig.segments.info().store_error, want);
}

// `want`: the segments that could not be read, and the warnings that the pass leaves to be written.
#[rstest]
#[case::the_store_answers(false, (0, 0))]
#[case::the_store_is_down(true, (1, 1))]
#[tokio::test]
async fn watch_pass_lines(#[case] down: bool, #[case] want: (usize, usize)) {
    let mut rig = rig();
    rig.segments.add_snapshot("n", snapshot("v"));
    rig.store.set_down(down);
    let mut lines = PassLines::default();
    let unread = rig
        .segments
        .watch_pass_lines("v", Due::ALL, None, &mut lines)
        .await;
    let log = semaffore_testhelpers::capture_all_logs();
    lines.write("v", false);
    assert_eq!((unread, log.lines_with(" WARN ")), want);
}

#[rstest]
#[case::the_store_answers(false, &[])]
#[case::the_store_is_down(true, &[("v", 1)])]
#[tokio::test]
async fn refresh_held_by_connection(#[case] down: bool, #[case] want: &[(&str, usize)]) {
    let mut rig = rig();
    rig.segments.add_lookup("l", held());
    rig.store.set_down(down);
    let failed = rig.segments.refresh_held_by_connection(None).await;
    let failed: Vec<(&str, usize)> = failed
        .iter()
        .map(|(connection, n)| (connection.as_str(), *n))
        .collect();
    assert_eq!(failed, want);
}
