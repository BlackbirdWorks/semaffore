//! The queues of the change feed: the rows of semaphore `corehttp/streams_test.go` and `streams_pending_test.go`, and
//! a property of the merged difference.

use std::collections::BTreeMap;
use std::sync::Arc;

use base64::Engine as _;
use base64::engine::general_purpose::STANDARD;
use proptest::prelude::*;
use semaffore_config::ApiKey;
use semaffore_core::{
    Change, ChangeFeed, ChangeLane, FlagMap, FlagSetState, InProcess, PUBLIC_NAME, Registry,
    RuleFailureLog, Snapshot, Transport,
};
use semaffore_eval::{PreparedFlag, Queries};
use semaffore_testhelpers::proptest_config;

const ONE: &str = "{version: '1'}";
const TWO: &str = "{version: '2'}";
const THREE: &str = "{version: '3'}";
const SPANNED: &str = "{version: '1', spanAttributes: {requestHeaders: [x-a]}}";

/// The flags of a flag set: `(key, flag)`, the flag as YAML.
type Table<'a> = &'a [(&'a str, &'a str)];

#[cfg(test)]
fn flag(text: &str) -> Arc<PreparedFlag> {
    let mut flags = semaffore_testhelpers::flags(&format!("k: {text}"))
        .unwrap()
        .0;
    let flag = flags.remove("k").unwrap();
    Arc::new(PreparedFlag::new(flag, &Queries::default()))
}

/// A registry that tells a feed, with a flag set `a` that is served all the time.
struct Rig {
    registry: Registry,
    feed: Arc<ChangeFeed>,
    failures: Arc<RuleFailureLog>,
}

impl Rig {
    fn new() -> Self {
        let rig = Self {
            registry: Registry::new(),
            feed: Arc::new(ChangeFeed::new()),
            failures: Arc::default(),
        };
        rig.registry
            .tell_changes(Arc::<ChangeFeed>::clone(&rig.feed));
        rig
    }

    /// Serve these flag sets and no other; the name of a public one starts with `public`.
    fn serve(&self, sets: &[(&str, Table<'_>)]) {
        let sets = sets
            .iter()
            .map(|(name, flags)| {
                let flags: FlagMap = flags
                    .iter()
                    .map(|(key, text)| ((*key).to_owned(), flag(text).into()))
                    .collect();
                let keys = if name.starts_with("public") {
                    Vec::new()
                } else {
                    vec![ApiKey::from((*name).to_owned())]
                };
                FlagSetState::shared(
                    (*name).to_owned(),
                    keys,
                    (Arc::new(flags), Arc::default()),
                    "1".to_owned(),
                    Arc::clone(&self.failures),
                )
            })
            .collect();
        let previous = self.registry.load();
        self.registry.store(Snapshot::after(&previous, sets));
    }
}

/// The version of each flag of a change: `added:k=2`, `updated:k=1>3`, `deleted:k=1`.
fn effect(change: &Change) -> Vec<String> {
    let version = |flag: &PreparedFlag| flag.version.clone().unwrap_or_default();
    let difference = &change.difference;
    let added = difference
        .added
        .iter()
        .map(|(key, told)| format!("added:{key}={}", version(&told.flag)));
    let deleted = difference
        .deleted
        .iter()
        .map(|(key, told)| format!("deleted:{key}={}", version(&told.flag)));
    let updated = difference.updated.iter().map(|(key, update)| {
        let (before, after) = (version(&update.before.flag), version(&update.after.flag));
        format!("updated:{key}={before}>{after}")
    });
    added.chain(deleted).chain(updated).collect()
}

async fn drain(lane: &mut ChangeLane) -> Vec<(String, Vec<String>)> {
    let mut all = Vec::new();
    while lane.waiting() > 0 {
        let Some(change) = lane.next().await else {
            break;
        };
        all.push((change.flag_set.clone(), effect(&change)));
    }
    all
}

/// `TestStreams_MergeKeepsTheNetEffect`, `TestStreams_UndoneChangeStillTellsSSE` and
/// `TestStreams_RelayOnlyChangeIsNotTold`.
#[tokio::test]
async fn waiting_changes_merge_to_their_net_effect() {
    struct Case {
        name: &'static str,
        steps: &'static [Table<'static>],
        want: &'static [&'static str],
        sse: bool,
    }
    let cases = [
        Case {
            name: "added then updated",
            steps: &[&[], &[("k", ONE)], &[("k", TWO)]],
            want: &["added:k=2"],
            sse: true,
        },
        Case {
            name: "updated twice",
            steps: &[&[("k", ONE)], &[("k", TWO)], &[("k", THREE)]],
            want: &["updated:k=1>3"],
            sse: true,
        },
        Case {
            name: "updated then deleted",
            steps: &[&[("k", ONE)], &[("k", TWO)], &[]],
            want: &["deleted:k=1"],
            sse: true,
        },
        Case {
            name: "deleted then added",
            steps: &[&[("k", ONE)], &[], &[("k", TWO)]],
            want: &["updated:k=1>2"],
            sse: true,
        },
        Case {
            name: "added then deleted: undone",
            steps: &[&[], &[("k", ONE)], &[]],
            want: &[],
            sse: true,
        },
        Case {
            name: "updated and back: undone",
            steps: &[&[("k", ONE)], &[("k", TWO)], &[("k", ONE)]],
            want: &[],
            sse: true,
        },
        Case {
            name: "span attributes alone",
            steps: &[&[("k", ONE)], &[("k", SPANNED)]],
            want: &[],
            sse: false,
        },
        Case {
            name: "span attributes and another flag",
            steps: &[&[("k", ONE), ("m", ONE)], &[("k", SPANNED), ("m", TWO)]],
            want: &["updated:m=1>2"],
            sse: true,
        },
        Case {
            name: "span attributes, then a change that is seen",
            steps: &[&[("k", ONE)], &[("k", SPANNED)], &[("k", TWO)]],
            want: &["updated:k=1>2"],
            sse: true,
        },
    ];
    for case in cases {
        let rig = Rig::new();
        rig.serve(&[("x", case.steps[0])]);
        let mut sse = rig.feed.subscribe(Transport::Sse);
        let mut socket = rig.feed.subscribe(Transport::WebSocket);
        for step in &case.steps[1..] {
            rig.serve(&[("x", step)]);
        }
        rig.serve(&[
            ("marker", &[("m", ONE)]),
            ("x", case.steps[case.steps.len() - 1]),
        ]);
        let mut want: Vec<(String, Vec<String>)> = Vec::new();
        if !case.want.is_empty() {
            let flags = case.want.iter().map(|text| (*text).to_owned()).collect();
            want.push(("x".to_owned(), flags));
        }
        want.push(("marker".to_owned(), vec!["added:m=1".to_owned()]));
        assert_eq!(drain(&mut socket).await, want, "{}", case.name);
        let told: Vec<String> = drain(&mut sse)
            .await
            .into_iter()
            .map(|(set, _)| set)
            .collect();
        let want: &[&str] = if case.sse {
            &["x", "marker"]
        } else {
            &["marker"]
        };
        assert_eq!(told, want, "{}", case.name);
    }
}

/// `TestStreams_ManyFlagSetsWaitWithoutLoss` and `TestStreams_EveryFlagSetIsToldItsNewestState`.
#[tokio::test]
async fn every_flag_set_waits_once_and_is_told_its_newest_state() {
    const SETS: usize = 200;
    let rig = Rig::new();
    let mut lane = rig.feed.subscribe(Transport::WebSocket);
    let names: Vec<String> = (0..SETS).map(|at| format!("set-{at:04}")).collect();
    let all = |text: fn(usize) -> &'static str| {
        let tables: Vec<[(&str, &str); 1]> = (0..SETS).map(|at| [("k", text(at))]).collect();
        let sets: Vec<(&str, Table<'_>)> = names
            .iter()
            .zip(&tables)
            .map(|(name, table)| (name.as_str(), table.as_slice()))
            .collect();
        rig.serve(&sets);
        rig.registry.load().number()
    };
    let first = all(|_| ONE);
    let second = all(|at| if at % 2 == 0 { ONE } else { TWO });
    assert!(second > first);
    assert_eq!(lane.waiting(), SETS);
    for (at, name) in names.iter().enumerate() {
        let change = lane.next().await.unwrap();
        let (flags, number) = if at % 2 == 0 {
            ("added:k=1", first)
        } else {
            ("added:k=2", second)
        };
        assert_eq!(change.flag_set, *name, "in the order they began to wait");
        assert_eq!(effect(&change), [flags], "{name}");
        assert_eq!(change.identity.number, number, "{name}");
    }
    assert_eq!(lane.waiting(), 0);
}

/// `TestStreams_QueuedPublicChangesDieWithTheWithdrawal`.
#[tokio::test]
async fn waiting_public_changes_die_with_the_withdrawal() {
    let rig = Rig::new();
    let mut lane = rig.feed.subscribe(Transport::Sse);
    rig.serve(&[("other", &[("g", ONE)]), ("public-1", &[("old", ONE)])]);
    rig.serve(&[("other", &[("g", ONE)])]);
    rig.serve(&[("other", &[("g", ONE)]), ("public-2", &[("new", ONE)])]);
    let told: Vec<(String, Vec<String>)> = drain(&mut lane)
        .await
        .into_iter()
        .filter(|(name, _)| !name.starts_with("public-"))
        .collect();
    let want = [("other", "added:g=1"), (PUBLIC_NAME, "added:new=1")]
        .map(|(name, flag)| (name.to_owned(), vec![flag.to_owned()]));
    assert_eq!(told, want);
}

/// semaphore: a flag set that is created and withdrawn while its event waits nets to no event, so names that come and
/// go do not pile up in front of a reader that is not reading.
#[tokio::test]
async fn a_flag_set_that_came_and_went_unread_leaves_nothing_waiting() {
    for transport in [Transport::Sse, Transport::WebSocket] {
        let rig = Rig::new();
        rig.serve(&[("a", &[("k", ONE)])]);
        let mut lane = rig.feed.subscribe(transport);
        for at in 0..3 {
            let name = format!("set-{at}");
            rig.serve(&[("a", &[("k", ONE)]), (&name, &[("k", ONE)])]);
            rig.serve(&[("a", &[("k", ONE)])]);
        }
        assert_eq!(lane.waiting(), 0, "{transport:?}");
        // a flag set that was served before is still told that its flags are gone, and the order stays
        rig.serve(&[("a", &[("k", TWO)])]);
        rig.serve(&[]);
        let told = drain(&mut lane).await;
        let want = vec![("a".to_owned(), vec!["deleted:k=1".to_owned()])];
        assert_eq!(told, want, "{transport:?}");
    }
}

#[tokio::test]
async fn nothing_is_compared_while_nobody_listens() {
    let rig = Rig::new();
    let compared = || rig.registry.publications().differences;
    rig.serve(&[("x", &[("k", ONE)])]);
    assert_eq!(compared(), 0, "no lane yet");
    let lane = rig.feed.subscribe(Transport::Sse);
    rig.serve(&[("x", &[("k", TWO)])]);
    assert_eq!((compared(), lane.waiting()), (1, 1));
    drop(lane);
    rig.serve(&[("x", &[("k", ONE)])]);
    assert_eq!(compared(), 1, "the lane is gone");
}

#[tokio::test]
async fn a_reader_that_waits_is_woken_by_a_change_and_by_the_end() {
    let rig = Rig::new();
    let mut lane = rig.feed.subscribe(Transport::WebSocket);
    let (change, ()) = tokio::join!(biased; lane.next(), async {
        rig.serve(&[("x", &[("k", ONE)])]);
    });
    assert_eq!(effect(&change.unwrap()), ["added:k=1"]);
    let (end, ()) = tokio::join!(biased; lane.next(), async { rig.feed.close() });
    assert_eq!(end, None);
    assert_eq!(
        rig.feed.subscribe(Transport::Sse).next().await,
        None,
        "a lane of a closed feed ends at once"
    );
}

proptest! {
    #![proptest_config(proptest_config!(64))]

    /// The merged difference, applied to the first state, gives the last one.
    #[test]
    fn a_merged_difference_leads_from_the_first_state_to_the_last(
        states in prop::collection::vec(prop::collection::btree_map("[a-d]", 1_u8..4, 0..4), 2..7),
    ) {
        let rig = Rig::new();
        let serve = |state: &BTreeMap<String, u8>, marker: Table<'_>| {
            let texts: Vec<String> = state.values().map(|v| format!("{{version: '{v}'}}")).collect();
            let table: Vec<(&str, &str)> =
                state.keys().map(String::as_str).zip(texts.iter().map(String::as_str)).collect();
            rig.serve(&[("marker", marker), ("x", &table)]);
        };
        let (first, later) = states.split_first().unwrap();
        serve(first, &[]);
        let mut lane = rig.feed.subscribe(Transport::WebSocket);
        for state in later {
            serve(state, &[]);
        }
        let last = states.last().unwrap();
        // `x` waits before the marker, or has nothing to tell
        serve(last, &[("m", ONE)]);
        let runtime = tokio::runtime::Builder::new_current_thread().build().unwrap();
        let change = runtime.block_on(lane.next()).unwrap();
        let mut reached = first.clone();
        if change.flag_set == "x" {
            let version = |flag: &PreparedFlag| flag.version.as_deref().unwrap().parse::<u8>().unwrap();
            for (key, told) in &change.difference.deleted {
                prop_assert_eq!(reached.remove(key), Some(version(&told.flag)));
            }
            for (key, told) in &change.difference.added {
                prop_assert_eq!(reached.insert(key.clone(), version(&told.flag)), None);
            }
            for (key, update) in &change.difference.updated {
                let before = reached.insert(key.clone(), version(&update.after.flag));
                prop_assert_eq!(before, Some(version(&update.before.flag)));
            }
        }
        prop_assert_eq!(&reached, last);
    }
}

/// What an open stream keeps of its key asks every snapshot that its registry publishes, also one that was not made
/// from the snapshot before it; another registry has keys of its own.
#[test]
fn a_key_identifier_holds_for_the_publications_of_its_registry() {
    let decoded = STANDARD.decode("a2V5LW9mLWE=").expect("base64");
    let key = String::from_utf8(decoded).expect("text");
    let sets = || {
        vec![FlagSetState::shared(
            "a".to_owned(),
            vec![ApiKey::from(key.clone())],
            Default::default(),
            "1".to_owned(),
            Arc::new(RuleFailureLog::new(Arc::default())),
        )]
    };
    let registry = Registry::new();
    let id = registry.load().key_id(&key);
    let other = Registry::new();
    other.store(Snapshot::new(sets()));
    for (name, snapshot) in [
        ("made on its own", Snapshot::new(sets())),
        (
            "made from the one before",
            Snapshot::after(&registry.load(), sets()),
        ),
        ("made on its own again", Snapshot::new(sets())),
    ] {
        registry.store(snapshot);
        let published = registry.load();
        assert!(published.routes_to(id, "a"), "{name}");
        assert!(published.resolve(&key).is_some(), "{name}");
        assert!(!other.load().routes_to(id, "a"), "{name}: another registry");
    }
}

/// semaphore `ws_notice_refused_test.go` and `ws_notice_wide_test.go`: a side that an in-process client cannot
/// evaluate is in its refused form, without its rules, and the other side is the flag as it is.
#[tokio::test]
async fn a_side_that_an_in_process_client_cannot_evaluate_is_refused() {
    const PLAIN: &str = "{variations: {a: 1}, defaultRule: {variation: a}}";
    const SEGMENT: &str = "{variations: {a: 2}, targeting: [{query: 'targetingKey in segment(\"beta\")', variation: a}], defaultRule: {variation: a}}";
    const WIDE: &str = "{variations: {a: 5000000000}, defaultRule: {variation: a}}";
    struct Case {
        name: &'static str,
        before: &'static str,
        after: &'static str,
        refused: [bool; 2],
    }
    for case in [
        Case {
            name: "gains a segment",
            before: PLAIN,
            after: SEGMENT,
            refused: [false, true],
        },
        Case {
            name: "loses a segment",
            before: SEGMENT,
            after: PLAIN,
            refused: [true, false],
        },
        Case {
            name: "becomes wide",
            before: PLAIN,
            after: WIDE,
            refused: [false, true],
        },
        Case {
            name: "becomes narrow",
            before: WIDE,
            after: PLAIN,
            refused: [true, false],
        },
    ] {
        let rig = Rig::new();
        let serve = |text: &str| {
            let prepared = flag(text);
            let queries = Queries::for_flags([prepared.flag()]);
            let terms: BTreeMap<_, _> =
                std::iter::once(("k".to_owned(), queries.segment_terms(&prepared)))
                    .filter(|(_, terms)| !terms.is_empty())
                    .collect();
            let set = FlagSetState::shared(
                "a".to_owned(),
                vec![ApiKey::from("a".to_owned())],
                (
                    Arc::new(FlagMap::from([("k".to_owned(), prepared.into())])),
                    Arc::new(queries),
                ),
                "1".to_owned(),
                Arc::clone(&rig.failures),
            )
            .with_segments(terms, None);
            let previous = rig.registry.load();
            rig.registry.store(Snapshot::after(&previous, vec![set]));
        };
        serve(case.before);
        let mut lane = rig.feed.subscribe(Transport::WebSocket);
        serve(case.after);
        let change = lane.next().await.expect("a change");
        let update = change.difference.updated.get("k").expect(case.name);
        let shown = [&update.before, &update.after].map(|side| {
            let text = side
                .definition("k", &InProcess::default())
                .expect("JSON form");
            let text = String::from_utf8_lossy(&text).into_owned();
            assert!(!text.contains("segment(\\\"beta"), "{}: {text}", case.name);
            text.contains("semaphore_in_process_refused")
        });
        assert_eq!(shown, case.refused, "{}", case.name);
    }
}
