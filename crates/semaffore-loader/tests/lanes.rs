//! What the lanes of the flag sources answer, and the merge of the answers.

use std::collections::{BTreeMap, BTreeSet};
use std::sync::Arc;

use rstest::rstest;
use semaffore_config::ApiKey;
use semaffore_core::{InProcess, PlaceReport, Registry, SetSource, Status};
use semaffore_eval::{Clock, Queries};
use semaffore_loader::{
    Coverage, Gather, LaneEntry, LaneKey, LaneOut, Listed, Listing, Missed, RestoredLane,
};

/// A clock that stands at the epoch.
struct Epoch;

impl Clock for Epoch {
    fn now(&self) -> jiff::Timestamp {
        jiff::Timestamp::UNIX_EPOCH
    }
}

fn place(prefix: &str) -> LaneKey {
    LaneKey::Source(SetSource {
        connection: "s".to_owned(),
        prefix: prefix.to_owned(),
    })
}

fn order(prefixes: &[&str]) -> Vec<(LaneKey, usize)> {
    prefixes
        .iter()
        .enumerate()
        .map(|(index, prefix)| (place(prefix), index))
        .collect()
}

fn gather(prefixes: &[&str]) -> (Gather, Arc<Registry>, Arc<Status>) {
    let (registry, status) = (Arc::new(Registry::default()), Arc::new(Status::new()));
    let made = Gather::new(
        Arc::clone(&registry),
        Arc::clone(&status),
        None,
        order(prefixes),
    );
    (made, registry, status)
}

/// The flag set `name`, with its name as its key.
fn entry(name: &str) -> Result<LaneEntry, Box<dyn std::error::Error>> {
    let flags: BTreeMap<_, _> = semaffore_testhelpers::flags(
        "a:\n  variations: {on: true}\n  defaultRule: {variation: on}\n",
    )?
    .0;
    let queries = Queries::for_flags(flags.values());
    let mut entry = LaneEntry::claim(name, &[]);
    entry.state = Some(semaffore_testhelpers::flag_set(
        name.to_owned(),
        vec![ApiKey::from(name.to_owned())],
        (flags, queries),
        "v".to_owned(),
        Arc::default(),
    ));
    entry.file = Some(("s".to_owned(), format!("{name}.yaml")));
    Ok(entry)
}

fn answer(names: &[&str]) -> Result<LaneOut, Box<dyn std::error::Error>> {
    let entries = names
        .iter()
        .map(|name| entry(name).map(Arc::new))
        .collect::<Result<Vec<_>, _>>()?;
    Ok(LaneOut {
        listed: Listed::Nothing,
        entries,
        modified: BTreeMap::new(),
        unread: false,
        degraded: false,
        incomplete: false,
        missed: Missed::Place,
        coverage: Coverage::All,
        listing: Listing::Read,
        set_files: None,
        skipped: BTreeSet::new(),
        twice: Vec::new(),
        report: PlaceReport::default(),
    })
}

/// Which of the flag sets `one` and `two` are served.
fn served(registry: &Registry) -> Vec<&'static str> {
    let snapshot = registry.load();
    ["one", "two"]
        .into_iter()
        .filter(|name| snapshot.told_set(name).is_some())
        .collect()
}

fn keys(names: &[&str]) -> Vec<ApiKey> {
    names
        .iter()
        .map(|&name| ApiKey::from(name.to_owned()))
        .collect()
}

#[rstest]
#[case::with_keys(&["k", "l"])]
#[case::public(&[])]
fn claim(#[case] names: &[&str]) {
    let got = LaneEntry::claim("one", &keys(names));
    assert_eq!(
        (got.name.as_str(), got.claim, got.state.is_some(), got.file),
        ("one", keys(names), false, None)
    );
}

#[rstest]
#[case::a_file(Some(("s", "a.yaml")))]
#[case::none(None)]
fn from_file(#[case] file: Option<(&str, &str)>) {
    let file = file.map(|(connection, key)| (connection.to_owned(), key.to_owned()));
    let got = LaneEntry::claim("one", &[]).from_file(file.clone());
    assert_eq!(got.file, file);
}

#[rstest]
#[case::no_key_and_no_state("one")]
#[case::whatever_the_name("")]
fn unserved(#[case] name: &str) {
    let got = LaneEntry::unserved(name);
    assert_eq!(
        (got.name.as_str(), got.claim.len(), got.state.is_some()),
        (name, 0, false)
    );
}

#[rstest]
#[case::every_place_is_waited_for(&["a/", "b/"], &["s/a/", "s/b/"])]
#[case::no_place(&[], &[])]
fn new(#[case] prefixes: &[&str], #[case] waiting: &[&str]) {
    let (_gather, _registry, status) = gather(prefixes);
    assert_eq!(status.report().place.waiting_for, waiting);
}

/// A flag set whose one flag holds an integer that in-process providers cannot read.
fn wide_answer() -> Result<LaneOut, Box<dyn std::error::Error>> {
    let flags: BTreeMap<_, _> = semaffore_testhelpers::flags(
        "a:\n  variations: {on: 3000000000, off: 0}\n  defaultRule: {variation: on}\n",
    )?
    .0;
    let queries = Queries::for_flags(flags.values());
    let mut out = answer(&["one"])?;
    let mut wide = entry("one")?;
    wide.state = Some(semaffore_testhelpers::flag_set(
        "one".to_owned(),
        Vec::new(),
        (flags, queries),
        "v".to_owned(),
        Arc::default(),
    ));
    out.entries = vec![Arc::new(wide)];
    Ok(out)
}

/// With in-process providers the applied change tells how many flags they get disabled; without, nothing is told.
#[rstest]
#[case::refused_flags_are_told(Some(Arc::new(InProcess::default())), 1)]
#[case::none(None, 0)]
fn with_in_process(
    #[case] in_process: Option<Arc<InProcess>>,
    #[case] want: usize,
) -> Result<(), Box<dyn std::error::Error>> {
    let logs = semaffore_testhelpers::capture_logs();
    let (gather, registry, _status) = gather(&["a/"]);
    let gather = gather.with_in_process(in_process);
    gather.publish(&place("a/"), wide_answer()?);
    assert_eq!(served(&registry), ["one"]);
    assert_eq!(
        logs.lines_with("flags_in_reloaded_flag_sets=1"),
        want,
        "lines on refused flags"
    );
    Ok(())
}

/// The clock dates the pass of a place in what `/info` reports.
#[rstest]
#[case::a_given_clock(Some(jiff::Timestamp::UNIX_EPOCH))]
#[case::none(None)]
fn with_clock(#[case] want: Option<jiff::Timestamp>) -> Result<(), Box<dyn std::error::Error>> {
    let (gather, _registry, status) = gather(&["a/"]);
    let clock: Option<Arc<dyn Clock + Send + Sync>> = match want {
        Some(_) => Some(Arc::new(Epoch)),
        None => None,
    };
    let gather = gather.with_clock(clock);
    gather.publish(&place("a/"), answer(&["one"])?);
    let dated: Vec<_> = status
        .report()
        .sources
        .iter()
        .map(|source| (source.passes, source.last_pass))
        .collect();
    assert_eq!(dated, [(1, want)]);
    Ok(())
}

#[rstest]
#[case::a_place_it_has("a/", &["one"])]
#[case::a_place_it_does_not_have("z/", &[])]
fn publish(#[case] prefix: &str, #[case] want: &[&str]) -> Result<(), Box<dyn std::error::Error>> {
    let (gather, registry, _status) = gather(&["a/"]);
    gather.publish(&place(prefix), answer(&["one"])?);
    assert_eq!(served(&registry), want);
    Ok(())
}

#[rstest]
#[case::a_restored_answer_is_served(&["one"], &["one"])]
#[case::nothing_restored(&[], &[])]
fn seed(
    #[case] restored: &[&str],
    #[case] want: &[&str],
) -> Result<(), Box<dyn std::error::Error>> {
    let (gather, registry, _status) = gather(&["a/"]);
    let out = answer(restored)?;
    let out = (!restored.is_empty()).then_some(out);
    gather.seed(
        &place("a/"),
        RestoredLane {
            out,
            ghosts: Vec::new(),
        },
    );
    gather.settle_empty();
    assert_eq!(served(&registry), want);
    Ok(())
}

#[rstest]
#[case::both_places_stay(&["a/", "b/"], &["one", "two"])]
#[case::a_place_is_gone(&["a/"], &["one"])]
fn reshape(#[case] next: &[&str], #[case] want: &[&str]) -> Result<(), Box<dyn std::error::Error>> {
    let (gather, registry, _status) = gather(&["a/", "b/"]);
    gather.publish(&place("a/"), answer(&["one"])?);
    gather.publish(&place("b/"), answer(&["two"])?);
    gather.reshape(order(next));
    gather.settle_empty();
    assert_eq!(served(&registry), want);
    Ok(())
}

#[rstest]
#[case::with_no_place_the_first_pull_is_complete(&[], true)]
#[case::a_place_not_yet_read_is_still_waited_for(&["a/"], false)]
fn settle_empty(#[case] prefixes: &[&str], #[case] complete: bool) {
    let (gather, registry, status) = gather(prefixes);
    assert!(!status.flag_sources_read());
    gather.settle_empty();
    assert_eq!(status.flag_sources_read(), complete);
    assert_eq!(served(&registry), Vec::<&str>::new());
}
