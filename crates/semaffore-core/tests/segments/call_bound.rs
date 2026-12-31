//! `CallBound`: the bound of one lookup call (`segments.resolver.callTimeout`, semaphore
//! `resolver.Options.CallTimeout`), the breaker and the cap. A call that reaches the bound ends, and the segment then
//! follows its `onError`.

use std::collections::BTreeMap;
use std::future::Future;
use std::num::NonZeroUsize;
use std::pin::{Pin, pin};
use std::sync::{Arc, Mutex, PoisonError};
use std::time::Duration;

use rstest::rstest;
use semaffore_core::{
    Bindings, BoxFuture, BreakerTuning, CallBound, Class, SegmentSetup, Segments, Store,
    TimerWaiter, Trace, Waiter,
};
use semaffore_rules::SegmentLookup;
use semaffore_rules::SegmentState::{self, Member, NotMember};
use semaffore_testhelpers::SwitchStore;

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
async fn new(
    #[case] on_error: &str,
    #[case] configured: Option<Duration>,
    #[case] seconds: u64,
    #[case] want: SegmentState,
) {
    let timer = Arc::new(Over::default());
    let store: Arc<dyn Store> = Arc::new(SwitchStore::silent());
    let setup = SegmentSetup {
        call: CallBound::new(configured, Arc::<Over>::clone(&timer)),
        stores: BTreeMap::from([("a".to_owned(), store)]),
        ..semaffore_testhelpers::segment_setup()
    };
    let yaml = format!(
        "segments:\n  - {{name: s, connection: a, mode: lookup, onError: {on_error}, lru: {{hold: false}}}}\n"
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
        [Duration::from_secs(seconds).saturating_add(Duration::from_millis(100))]
    );
}

/// The segment `s`, held by no memory, with `over` added to its definition.
fn segment(call: CallBound, store: &Arc<SwitchStore>, over: &str) -> Segments {
    let shared: Arc<dyn Store> = Arc::<SwitchStore>::clone(store);
    let setup = SegmentSetup {
        call,
        stores: BTreeMap::from([("a".to_owned(), shared)]),
        ..semaffore_testhelpers::segment_setup()
    };
    let yaml = format!(
        "segments:\n  - {{name: s, connection: a, mode: lookup, lru: {{hold: false}}{over}}}\n"
    );
    let file = semaffore_testhelpers::segments_file(&yaml);
    setup.build(
        &semaffore_testhelpers::segments_document(&file)
            .unwrap()
            .segments,
    )
}

fn tuning(failures: i64) -> BreakerTuning {
    BreakerTuning::new(Some(failures), Some(Duration::from_secs(60)))
}

/// The breaker settings that `s` runs with.
fn in_force(segments: &Segments) -> Vec<Option<BreakerTuning>> {
    let mut bindings = Bindings::default();
    bindings.add(segments);
    bindings.lookups().iter().map(|seg| seg.breaker).collect()
}

// `over`: what the definition of the segment says of its breaker.
#[rstest]
#[case::settings(Some(3), "", Some(3))]
#[case::none_turns_it_off(None, "", None)]
#[case::none_keeps_the_default_settings_for_a_segment_that_turns_it_on(
    None,
    ", breaker: {enabled: true}",
    Some(0)
)]
#[case::a_segment_overrides_the_settings(Some(3), ", breaker: {failures: 7}", Some(7))]
fn with_breaker(#[case] set: Option<i64>, #[case] over: &str, #[case] want: Option<i64>) {
    let call = CallBound::default().with_breaker(set.map(tuning));
    let segments = segment(call, &Arc::new(SwitchStore::answering()), over);
    // 0 stands for the default settings; an override keeps the cool down that was set
    let want = want.map(|failures| match failures {
        0 => BreakerTuning::default(),
        failures => tuning(failures),
    });
    assert_eq!(in_force(&segments), [want]);
}

#[rstest]
#[case::it_is_off("", None)]
#[case::a_segment_that_turns_it_on_takes_the_settings(", breaker: {enabled: true}", Some(3))]
fn with_breaker_off(#[case] over: &str, #[case] want: Option<i64>) {
    let call = CallBound::default().with_breaker_off(tuning(3));
    let segments = segment(call, &Arc::new(SwitchStore::answering()), over);
    assert_eq!(in_force(&segments), [want.map(tuning)]);
}

/// Poll `wait` once: whether it is over.
async fn over<T>(wait: Pin<&mut impl Future<Output = T>>) -> bool {
    tokio::select! {
        biased;
        _ = wait => true,
        () = std::future::ready(()) => false,
    }
}

// `want`: whether the second of two calls at once is answered before the store answers, and the lookups refused.
#[rstest]
#[case::no_limit(None, (false, 0))]
#[case::under_the_limit(NonZeroUsize::new(2), (false, 0))]
#[case::over_the_limit(NonZeroUsize::new(1), (true, 1))]
#[tokio::test(start_paused = true)]
async fn with_concurrency(#[case] limit: Option<NonZeroUsize>, #[case] want: (bool, u64)) {
    let store = Arc::new(SwitchStore::gated());
    let call = CallBound::new(None, Arc::new(TimerWaiter)).with_concurrency(limit);
    let segments = Arc::new(segment(call, &store, ""));
    let trace = Trace::off();
    let mut first = pin!(segments.prefetch_traced(&[("s", "u")], &trace));
    assert!(!over(first.as_mut()).await);
    let mut second = pin!(segments.prefetch_traced(&[("s", "w")], &trace));
    let early = over(second.as_mut()).await;
    let counts = semaffore_core::connection_counts([&segments]);
    let refused = counts.get("a").map_or(0, |counts| counts.refused);
    assert_eq!((early, refused), want);
}
