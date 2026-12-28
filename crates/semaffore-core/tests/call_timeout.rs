//! `segments.resolver.callTimeout` (semaphore `resolver.Options.CallTimeout`): one lookup call to a store ends at
//! the bound, and the segment then follows its `onError`.

use std::collections::{BTreeMap, HashSet};
use std::future::pending;
use std::sync::{Arc, Mutex, PoisonError};
use std::time::Duration;

use rstest::rstest;
use semaffore_core::{
    BoxFuture, CallBound, Class, Command, ConnStates, MetaRead, Reply, SegmentSetup, Store,
    StoreError, Trace, Waiter,
};
use semaffore_rules::SegmentLookup;
use semaffore_rules::SegmentState::{self, Member, NotMember};
use semaffore_testhelpers::{ManualTicker, SwitchStore};

/// A timer whose every wait is over at once; it records the delays asked of it.
#[derive(Default)]
struct Over(Mutex<Vec<Duration>>);

impl Waiter for Over {
    fn wait(&self, delay: Duration) -> BoxFuture<'_, ()> {
        self.0
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
            .push(delay);
        Box::pin(async {})
    }
}

// `configured`: `callTimeout`, if set. `seconds`: the bound that follows from it.
#[rstest]
#[case::default_bound("notMember", None, 2, NotMember)]
#[case::configured_bound("member", Some(Duration::from_secs(7)), 7, Member)]
#[tokio::test]
async fn a_lookup_on_a_silent_store_ends_at_the_call_timeout_and_follows_on_error(
    #[case] on_error: &str,
    #[case] configured: Option<Duration>,
    #[case] seconds: u64,
    #[case] want: SegmentState,
) {
    let timer = Arc::new(Over::default());
    let store: Arc<dyn Store> = Arc::new(SwitchStore::silent());
    let setup = SegmentSetup {
        states: ConnStates::default(),
        call: CallBound::new(configured, Arc::<Over>::clone(&timer)),
        stores: BTreeMap::from([("a".to_owned(), store)]),
        prefixes: BTreeMap::new(),
        clock: Arc::new(ManualTicker::default()),
        lru: None,
        max_id: 0,
        normalize: semaffore_core::Normalize::None,
    };
    let yaml = format!(
        "segments:\n  - {{name: s, connection: a, mode: lookup, onError: {}, lru: {{hold: false}}}}\n",
        on_error
    );
    let segments = setup.build(
        &semaffore_testhelpers::segments_document(&semaffore_testhelpers::segments_file(&yaml))
            .unwrap()
            .segments,
    );
    let out = segments.prefetch_traced(&[("s", "u")], &Trace::off()).await;
    let state = out.state("s", Some(&serde_json::json!("u")));
    assert_eq!(state, want);
    let tally = out.tally();
    assert_eq!(
        (tally.failed, tally.timed_out, tally.error_class),
        (true, true, Some(Class::Timeout))
    );
    assert_eq!(
        *timer.0.lock().unwrap_or_else(PoisonError::into_inner),
        // the drop is a backstop: a store that keeps the bound itself has answered by then
        [Duration::from_secs(seconds) + Duration::from_millis(100)]
    );
}

/// A store that answers each command with the next of its failures.
struct Failing([StoreError; 2]);

impl Store for Failing {
    fn round_trip<'a>(
        &'a self,
        commands: &'a [Command],
    ) -> BoxFuture<'a, Result<Vec<Result<Reply, StoreError>>, StoreError>> {
        let replies = self
            .0
            .iter()
            .take(commands.len())
            .cloned()
            .map(Err)
            .collect();
        Box::pin(async { Ok(replies) })
    }

    fn members<'a>(
        &'a self,
        _key: &'a str,
    ) -> BoxFuture<'a, Result<Option<HashSet<String>>, StoreError>> {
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

/// Go (`LookupError.Class` is the most severe class): a timeout of any command is the timeout of the call, whatever
/// failed before it.
#[rstest]
#[case::timeout_first([StoreError::Timeout, StoreError::Unavailable])]
#[case::timeout_last([StoreError::Unavailable, StoreError::Timeout])]
#[tokio::test]
async fn a_timeout_of_any_command_is_the_timeout_of_the_call(#[case] failures: [StoreError; 2]) {
    let store: Arc<dyn Store> = Arc::new(Failing(failures));
    let setup = SegmentSetup {
        states: ConnStates::default(),
        call: CallBound::default(),
        stores: BTreeMap::from([("a".to_owned(), store)]),
        prefixes: BTreeMap::new(),
        clock: Arc::new(ManualTicker::default()),
        lru: None,
        max_id: 0,
        normalize: semaffore_core::Normalize::None,
    };
    let yaml = "segments:\n  - {name: s, connection: a, mode: lookup, lru: {hold: false}}\n  - {name: t, connection: a, mode: lookup, lru: {hold: false}}\n";
    let segments = setup.build(
        &semaffore_testhelpers::segments_document(&semaffore_testhelpers::segments_file(yaml))
            .unwrap()
            .segments,
    );
    let tally = segments
        .prefetch_traced(&[("s", "u"), ("t", "u")], &Trace::off())
        .await
        .tally();
    assert_eq!(
        (tally.timed_out, tally.error_class),
        (true, Some(Class::Timeout))
    );
}
