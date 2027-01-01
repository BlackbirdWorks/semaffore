//! The check of the store of a connection: `add_store`, `declare_uses`, `needs_probe`, `checks_of`, `ask_store`,
//! `awaiting_first_dial` and `health`.

use std::future::pending;
use std::sync::Arc;

use rstest::rstest;
use semaffore_config::MissingKey;
use semaffore_core::{
    BoxFuture, Command, DialState, Due, InitError, LookupSpec, Members, MetaRead, PassLines,
    ProbePlan, Reply, Segments, Store, StoreError, Trace,
};
use semaffore_testhelpers::{ManualTicker, MemoryStore};

/// A store that is as far with its first dial as it says, and answers nothing.
struct Dialing(DialState);

impl Store for Dialing {
    fn dial_state(&self) -> DialState {
        self.0
    }

    fn round_trip<'a>(
        &'a self,
        _commands: &'a [Command],
    ) -> BoxFuture<'a, Result<Vec<Result<Reply, StoreError>>, StoreError>> {
        Box::pin(pending())
    }

    fn members<'a>(&'a self, _key: &'a str) -> BoxFuture<'a, Result<Option<Members>, StoreError>> {
        Box::pin(pending())
    }

    fn size<'a>(&'a self, _key: &'a str) -> BoxFuture<'a, Result<Option<usize>, StoreError>> {
        Box::pin(pending())
    }

    fn metadata<'a>(
        &'a self,
        _keys: &'a [String],
    ) -> BoxFuture<'a, Result<Vec<MetaRead>, StoreError>> {
        Box::pin(pending())
    }

    fn version<'a>(&'a self, _key: &'a str) -> BoxFuture<'a, Result<Option<String>, StoreError>> {
        Box::pin(pending())
    }
}

/// The lookup segment `l` of the connection `v`, whose store is `store`.
fn over(store: Arc<dyn Store>) -> Segments {
    let mut segments = Segments::new(Arc::new(ManualTicker::default()), 0);
    segments.add_store("v", store);
    segments.add_lookup("l", semaffore_testhelpers::lookup_spec("set".to_owned()));
    segments
}

/// A store whose checks give `answers`, then pass.
fn checked(answers: impl IntoIterator<Item = Option<Result<(), InitError>>>) -> Arc<MemoryStore> {
    let store = Arc::new(MemoryStore::new());
    store.script_init(answers);
    store
}

#[rstest]
#[case::the_store_of_the_connection("v", 1)]
#[case::of_another_connection("w", 0)]
#[tokio::test]
async fn add_store(#[case] connection: &str, #[case] calls: u64) {
    let store = Arc::new(MemoryStore::new());
    let mut segments = Segments::new(Arc::new(ManualTicker::default()), 0);
    segments.add_store(connection, Arc::<MemoryStore>::clone(&store));
    segments.add_lookup("l", semaffore_testhelpers::lookup_spec("set".to_owned()));
    segments.prefetch_traced(&[("l", "u")], &Trace::off()).await;
    assert_eq!(store.calls(), calls);
}

// `want`: the set key that the store is told of, and whether it is also asked for with `EXISTS`.
#[rstest]
#[case::a_missing_set_is_no_member(MissingKey::NotMember, false)]
#[case::a_missing_set_is_unknown(MissingKey::Unknown, true)]
fn declare_uses(#[case] missing: MissingKey, #[case] exists: bool) {
    let store = Arc::new(MemoryStore::new());
    let mut segments = Segments::new(Arc::new(ManualTicker::default()), 0);
    segments.add_store("v", Arc::<MemoryStore>::clone(&store));
    let spec = semaffore_testhelpers::lookup_spec("set".to_owned());
    segments.add_lookup("l", LookupSpec { missing, ..spec });
    segments.declare_uses();
    let sets: Vec<_> = store
        .declared_plans()
        .into_iter()
        .map(|plan: ProbePlan| plan.sets)
        .collect();
    assert_eq!(sets, [vec![("set".to_owned(), exists)]]);
}

// `checks`: whether the store is one that is checked after the start.
#[rstest]
#[case::a_store_that_is_checked(true, "v", true)]
#[case::a_store_that_is_not(false, "v", false)]
#[case::a_connection_with_no_segment(true, "w", false)]
fn needs_probe(#[case] checks: bool, #[case] connection: &str, #[case] want: bool) {
    let store = if checks {
        checked([])
    } else {
        Arc::new(MemoryStore::new())
    };
    assert_eq!(over(store).needs_probe(connection), want);
}

#[rstest]
#[case::the_connection_of_the_segment("v", 1)]
#[case::another_connection("w", 0)]
fn checks_of(#[case] connection: &str, #[case] want: usize) {
    assert_eq!(over(checked([])).checks_of(connection).len(), want);
}

// `answers`: of the store, one for each time it is asked. `want`: what two asks in a row tell, and the times the store
// was asked: a failure is told once, and a check that passed is not asked again.
#[rstest]
#[case::it_passes(vec![Some(Ok(()))], [None, None], 1)]
#[case::it_fails_then_passes(
    vec![Some(Err(InitError::Unanswered)), Some(Ok(()))],
    [Some(InitError::Unanswered), None],
    2
)]
#[case::the_same_failure_twice(
    vec![Some(Err(InitError::Unanswered)), Some(Err(InitError::Unanswered))],
    [Some(InitError::Unanswered), None],
    2
)]
#[case::a_store_that_is_not_connected(vec![None, None], [Some(InitError::NotConnected), None], 2)]
#[tokio::test]
async fn ask_store(
    #[case] answers: Vec<Option<Result<(), InitError>>>,
    #[case] want: [Option<InitError>; 2],
    #[case] asked: usize,
) {
    let store = checked(answers);
    let segments = over(Arc::<MemoryStore>::clone(&store));
    let mut told = Vec::new();
    for _ in 0..2 {
        let checks = segments.checks_of("v");
        told.push(segments.ask_store("v", checks, None).await);
    }
    let want: Vec<Vec<InitError>> = want.into_iter().map(Vec::from_iter).collect();
    assert_eq!((told, store.init_plans().len()), (want, asked));
}

#[rstest]
#[case::connecting(DialState::Connecting, true)]
#[case::connected(DialState::Connected, false)]
#[case::failed(DialState::Failed, false)]
fn awaiting_first_dial(#[case] dial: DialState, #[case] want: bool) {
    assert_eq!(over(Arc::new(Dialing(dial))).awaiting_first_dial(), want);
}

// `want`: whether a lookup fails, the snapshot sets that fail, and the snapshot sets counted. The snapshot set `n` is
// loaded, then a pass of the watcher is made and `l` asked with the store down or not.
#[rstest]
#[case::the_store_answers(false, "v", (false, 0, 1))]
#[case::the_store_is_down(true, "v", (true, 1, 1))]
#[case::another_connection(true, "w", (false, 0, 0))]
#[tokio::test]
async fn health(#[case] down: bool, #[case] connection: &str, #[case] want: (bool, usize, usize)) {
    let store = Arc::new(MemoryStore::new());
    store.put_set("set", &["alice"]);
    let mut segments = over(Arc::<MemoryStore>::clone(&store));
    segments.add_snapshot("n", crate::snapshot("v"));
    segments.refresh().await;
    store.set_down(down);
    let mut lines = PassLines::default();
    segments
        .watch_pass_lines("v", Due::ALL, None, &mut lines)
        .await;
    segments.prefetch_traced(&[("l", "u")], &Trace::off()).await;
    assert_eq!(segments.health(connection), want);
}

// A snapshot set that was never loaded: not counted until a pass of the watcher fails to load it, then counted as
// failing. `want` is as for `health`.
#[rstest]
#[case::nothing_tried(false, (false, 0, 0))]
#[case::its_first_pass_failed(true, (true, 1, 1))]
#[tokio::test]
async fn health_before_the_first_load(#[case] passed: bool, #[case] want: (bool, usize, usize)) {
    let store = Arc::new(MemoryStore::new());
    store.set_down(true);
    let mut segments = over(Arc::<MemoryStore>::clone(&store));
    segments.add_snapshot("n", crate::snapshot("v"));
    if passed {
        let mut lines = PassLines::default();
        segments
            .watch_pass_lines("v", Due::ALL, None, &mut lines)
            .await;
    }
    assert_eq!(segments.health("v"), want);
}
