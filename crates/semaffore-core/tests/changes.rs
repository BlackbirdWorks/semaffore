//! The queues of the change feed: the rows of semaphore `corehttp/streams_test.go` and `streams_pending_test.go`, and
//! a property of the merged difference.

use parking_lot::Mutex;
use semaffore_testhelpers::prepare_flag;
use semaffore_testhelpers::snapshot_of;
use std::collections::BTreeMap;
use std::sync::Arc;

use proptest::prelude::{prop, prop_assert_eq, proptest};
use rstest::rstest;
use semaffore_config::ApiKey;
use semaffore_core::{
    Change, ChangeFeed, ChangeLane, Difference, FlagMap, FlagSetState, InProcess, PUBLIC_NAME,
    Registry, RuleFailureLog, Snapshot, Transport,
};
use semaffore_eval::{PreparedFlag, Queries};
use semaffore_testhelpers::proptest_config;
use semaffore_testhelpers::test_timeout;
use semaffore_testhelpers::word_of;

const ONE: &str = "{version: '1'}";
const TWO: &str = "{version: '2'}";
const THREE: &str = "{version: '3'}";
const SPANNED: &str = "{version: '1', spanAttributes: {requestHeaders: [x-a]}}";
const PLAIN: &str = "{variations: {a: 1}, defaultRule: {variation: a}}";
const SEGMENT: &str = "{variations: {a: 2}, targeting: [{query: 'targetingKey in segment(\"beta\")', variation: a}], defaultRule: {variation: a}}";
const WIDE: &str = "{variations: {a: 5000000000}, defaultRule: {variation: a}}";

/// The flags of a flag set: `(key, flag)`, the flag as YAML.
type Table<'a> = &'a [(&'a str, &'a str)];

#[cfg(test)]
fn flag(text: &str) -> Arc<PreparedFlag> {
    let mut flags = semaffore_testhelpers::flags(&format!("k: {text}"))
        .unwrap()
        .0;
    let flag = flags.remove("k").unwrap();
    Arc::new(prepare_flag(flag, &Queries::default()))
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
            registry: Registry::default(),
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
#[rstest]
#[case::added_then_updated(&[&[][..], &[("k", ONE)], &[("k", TWO)]], &["added:k=2"], true)]
#[case::updated_twice(&[&[("k", ONE)][..], &[("k", TWO)], &[("k", THREE)]], &["updated:k=1>3"], true)]
#[case::updated_then_deleted(&[&[("k", ONE)][..], &[("k", TWO)], &[]], &["deleted:k=1"], true)]
#[case::deleted_then_added(&[&[("k", ONE)][..], &[], &[("k", TWO)]], &["updated:k=1>2"], true)]
#[case::added_then_deleted_undone(&[&[][..], &[("k", ONE)], &[]], &[], true)]
#[case::updated_and_back_undone(&[&[("k", ONE)][..], &[("k", TWO)], &[("k", ONE)]], &[], true)]
#[case::span_attributes_alone(&[&[("k", ONE)][..], &[("k", SPANNED)]], &[], false)]
#[case::span_attributes_and_another_flag(&[&[("k", ONE), ("m", ONE)][..], &[("k", SPANNED), ("m", TWO)]], &["updated:m=1>2"], true)]
#[case::span_attributes_then_a_change_that_is_seen(&[&[("k", ONE)][..], &[("k", SPANNED)], &[("k", TWO)]], &["updated:k=1>2"], true)]
#[tokio::test]
async fn waiting_changes_merge_to_their_net_effect(
    #[case] steps: &[Table<'_>],
    #[case] net: &[&str],
    #[case] sse_told: bool,
) {
    let rig = Rig::new();
    rig.serve(&[("x", steps[0])]);
    let mut sse = rig.feed.subscribe(Transport::Sse);
    let mut socket = rig.feed.subscribe(Transport::WebSocket);
    for step in &steps[1..] {
        rig.serve(&[("x", step)]);
    }
    rig.serve(&[
        ("marker", &[("m", ONE)]),
        ("x", steps[steps.len().saturating_sub(1)]),
    ]);
    let mut want: Vec<(String, Vec<String>)> = Vec::new();
    if !net.is_empty() {
        let flags = net.iter().map(|text| (*text).to_owned()).collect();
        want.push(("x".to_owned(), flags));
    }
    want.push(("marker".to_owned(), vec!["added:m=1".to_owned()]));
    assert_eq!(drain(&mut socket).await, want);
    let told: Vec<String> = drain(&mut sse)
        .await
        .into_iter()
        .map(|(set, _)| set)
        .collect();
    let want: &[&str] = if sse_told {
        &["x", "marker"]
    } else {
        &["marker"]
    };
    assert_eq!(told, want);
}

/// `TestStreams_ManyFlagSetsWaitWithoutLoss` and `TestStreams_EveryFlagSetIsToldItsNewestState`.
#[rstest]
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
#[rstest]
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
#[rstest]
#[case::sse(Transport::Sse)]
#[case::web_socket(Transport::WebSocket)]
#[tokio::test]
async fn a_flag_set_that_came_and_went_unread_leaves_nothing_waiting(#[case] transport: Transport) {
    let rig = Rig::new();
    rig.serve(&[("a", &[("k", ONE)])]);
    let mut lane = rig.feed.subscribe(transport);
    for at in 0..3 {
        let name = format!("set-{at}");
        rig.serve(&[("a", &[("k", ONE)]), (&name, &[("k", ONE)])]);
        rig.serve(&[("a", &[("k", ONE)])]);
    }
    assert_eq!(lane.waiting(), 0);
    // a flag set that was served before is still told that its flags are gone, and the order stays
    rig.serve(&[("a", &[("k", TWO)])]);
    rig.serve(&[]);
    let told = drain(&mut lane).await;
    let want = vec![("a".to_owned(), vec!["deleted:k=1".to_owned()])];
    assert_eq!(told, want);
}

#[rstest]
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

#[rstest]
#[tokio::test]
async fn next() {
    let rig = Rig::new();
    let mut lane = rig.feed.subscribe(Transport::WebSocket);
    let change = tokio::time::timeout(test_timeout(), async {
        tokio::join!(biased; lane.next(), async {
            rig.serve(&[("x", &[("k", ONE)])]);
        })
        .0
    })
    .await
    .expect("the reader is woken by the change");
    assert_eq!(effect(&change.unwrap()), ["added:k=1"]);
    let end = tokio::time::timeout(test_timeout(), async {
        tokio::join!(biased; lane.next(), async { rig.feed.close() }).0
    })
    .await
    .expect("the reader is woken by the end");
    assert_eq!(end, None);
    let mut late = rig.feed.subscribe(Transport::Sse);
    let at_once = tokio::time::timeout(test_timeout(), late.next())
        .await
        .expect("a lane of a closed feed does not wait");
    assert_eq!(at_once, None, "a lane of a closed feed ends at once");
}

/// How many changes wait for a reader after these publications: one for each flag set that changed.
#[rstest]
#[case::nothing_published(&[], 0)]
#[case::one_flag_set(&[&[("x", ONE)][..]], 1)]
#[case::one_flag_set_changed_again(&[&[("x", ONE)][..], &[("x", TWO)]], 1)]
#[case::two_flag_sets(&[&[("x", ONE), ("y", ONE)][..]], 2)]
#[tokio::test]
async fn waiting(#[case] publications: &[&[(&str, &str)]], #[case] want: usize) {
    let rig = Rig::new();
    let lane = rig.feed.subscribe(Transport::Sse);
    for sets in publications {
        let tables: Vec<[(&str, &str); 1]> = sets.iter().map(|(_, text)| [("k", *text)]).collect();
        let sets: Vec<(&str, Table<'_>)> = sets
            .iter()
            .zip(&tables)
            .map(|((name, _), table)| (*name, table.as_slice()))
            .collect();
        rig.serve(&sets);
    }
    assert_eq!(lane.waiting(), want);
}

/// What a lane tells first after a change of `x`, with the feed closed or not around that change.
#[rstest]
#[case::not_closed(false, false, Some("x"))]
#[case::closed_with_the_change_waiting(false, true, None)]
#[case::closed_before_the_change(true, false, None)]
#[tokio::test]
async fn close(#[case] before: bool, #[case] after: bool, #[case] want: Option<&str>) {
    let rig = Rig::new();
    let mut lane = rig.feed.subscribe(Transport::Sse);
    if before {
        rig.feed.close();
    }
    rig.serve(&[("x", &[("k", ONE)])]);
    if after {
        rig.feed.close();
    }
    let told = tokio::time::timeout(test_timeout(), lane.next())
        .await
        .expect("a change or the end");
    assert_eq!(told.map(|change| change.flag_set).as_deref(), want);
}

/// The calls of `each` that ran to their end; the call for `panics` panics. The call for the last flag set closes the
/// feed, which ends `each`.
#[rstest]
#[case::no_call_panics(None, &["a", "b"])]
#[case::the_first_call_panics(Some("a"), &["b"])]
#[case::the_last_call_panics(Some("b"), &["a"])]
#[tokio::test]
async fn each(#[case] panics: Option<&'static str>, #[case] want: &[&str]) {
    let rig = Rig::new();
    let lane = rig.feed.subscribe(Transport::Sse);
    rig.serve(&[("a", &[("k", ONE)]), ("b", &[("k", ONE)])]);
    let done = Arc::new(Mutex::new(Vec::new()));
    let (told, feed) = (Arc::clone(&done), Arc::clone(&rig.feed));
    let all = lane.each("test", move |change| {
        let (told, feed) = (Arc::clone(&told), Arc::clone(&feed));
        async move {
            if change.flag_set == "b" {
                feed.close();
            }
            assert_ne!(Some(change.flag_set.as_str()), panics, "the call panics");
            told.lock().push(change.flag_set);
        }
    });
    tokio::time::timeout(test_timeout(), all)
        .await
        .expect("the end of the lane");
    assert_eq!(*done.lock(), want);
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
#[rstest]
fn a_key_identifier_holds_for_the_publications_of_its_registry() {
    let key = word_of("caller of a");
    let sets = || {
        vec![FlagSetState::shared(
            "a".to_owned(),
            vec![ApiKey::from(key.clone())],
            Default::default(),
            "1".to_owned(),
            Arc::new(RuleFailureLog::new(Arc::default())),
        )]
    };
    let registry = Registry::default();
    let id = registry.load().key_id(&key);
    let other = Registry::default();
    other.store(snapshot_of(sets()));
    for (name, snapshot) in [
        ("made on its own", snapshot_of(sets())),
        (
            "made from the one before",
            Snapshot::after(&registry.load(), sets()),
        ),
        ("made on its own again", snapshot_of(sets())),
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
#[rstest]
#[case::gains_a_segment(PLAIN, SEGMENT, [false, true])]
#[case::loses_a_segment(SEGMENT, PLAIN, [true, false])]
#[case::becomes_wide(PLAIN, WIDE, [false, true])]
#[case::becomes_narrow(WIDE, PLAIN, [true, false])]
#[tokio::test]
async fn a_side_that_an_in_process_client_cannot_evaluate_is_refused(
    #[case] before: &str,
    #[case] after: &str,
    #[case] refused: [bool; 2],
) {
    let rig = Rig::new();
    let serve = |text: &str| {
        let prepared = flag(text);
        let queries = Queries::for_flags([prepared.flag()]);
        let terms: BTreeMap<_, _> = std::iter::once((
            "k".to_owned(),
            Arc::<[_]>::from(queries.segment_terms(&prepared)),
        ))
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
    serve(before);
    let mut lane = rig.feed.subscribe(Transport::WebSocket);
    serve(after);
    let change = lane.next().await.expect("a change");
    let update = change.difference.updated.get("k").expect("updated");
    let shown = [&update.before, &update.after].map(|side| {
        let text = side
            .definition("k", &InProcess::default())
            .expect("JSON form");
        let text = String::from_utf8_lossy(&text).into_owned();
        assert!(!text.contains("segment(\\\"beta"), "{text}");
        text.contains("semaphore_in_process_refused")
    });
    assert_eq!(shown, refused);
}

/// A feed that was just made is open: its lane waits for a change, and ends only with the close.
#[rstest]
#[tokio::test]
async fn new() {
    let feed = ChangeFeed::new();
    let mut lane = feed.subscribe(Transport::Sse);
    let told = tokio::select! {
        biased;
        told = lane.next() => Some(told),
        () = std::future::ready(()) => None,
    };
    assert_eq!(told, None, "nothing to tell and not ended");
    feed.close();
    let end = tokio::time::timeout(test_timeout(), lane.next())
        .await
        .expect("the close ends the lane");
    assert_eq!(end, None);
}

/// A lane gets the changes from the time it is made, not those before.
#[rstest]
#[case::before_both_changes(0, 2)]
#[case::between_the_changes(1, 1)]
#[case::after_both_changes(2, 0)]
#[tokio::test]
async fn subscribe(#[case] after: usize, #[case] want: usize) {
    let rig = Rig::new();
    // a lane that listens all along, so that both publications are compared
    let _first = rig.feed.subscribe(Transport::Sse);
    let subscribed = |at: usize| (at == after).then(|| rig.feed.subscribe(Transport::WebSocket));
    let lane = subscribed(0);
    rig.serve(&[("x", &[("k", ONE)])]);
    let lane = lane.or_else(|| subscribed(1));
    rig.serve(&[("x", &[("k", ONE)]), ("y", &[("k", ONE)])]);
    let lane = lane.or_else(|| subscribed(2));
    assert_eq!(lane.map(|lane| lane.waiting()), Some(want));
}

#[rstest]
#[case::nothing_differs(&[("k", ONE)], &[("k", ONE)], true)]
#[case::a_flag_added(&[], &[("k", ONE)], false)]
#[case::a_flag_deleted(&[("k", ONE)], &[], false)]
#[case::a_flag_updated(&[("k", ONE)], &[("k", TWO)], false)]
#[tokio::test]
async fn difference_is_empty(
    #[case] before: Table<'_>,
    #[case] after: Table<'_>,
    #[case] want: bool,
) {
    let rig = Rig::new();
    rig.serve(&[("x", before)]);
    let mut lane = rig.feed.subscribe(Transport::WebSocket);
    rig.serve(&[("x", after)]);
    // nothing waits for a state that is served again: the difference is then the default one
    let difference = match lane.waiting() {
        0 => Difference::default(),
        _ => lane.next().await.unwrap().difference,
    };
    assert_eq!(difference.is_empty(), want);
}
