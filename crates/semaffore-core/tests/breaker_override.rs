//! The `breaker` block of a segment definition: it overrides the settings of the breaker of that segment only.

use std::collections::BTreeMap;
use std::sync::Arc;
use std::sync::atomic::Ordering;
use std::time::Duration;

use rstest::rstest;
use semaffore_core::{
    Bindings, BreakerTuning, CallBound, ConnStates, FileId, SegmentSetup, Segments, Store,
    TimerWaiter, Trace, connection_counts,
};
use semaffore_testhelpers::{ManualTicker, SwitchStore};

/// No span: the calls of these rows are not traced.
static OFF: Trace = Trace::off();

/// The times, in seconds, at which each row asks each segment.
const TIMES: [u64; 7] = [0, 0, 0, 1, 9, 10, 10];

/// Two lookup segments of one connection with no cache; `over` is what follows the settings of `s`.
fn document(over: &str) -> String {
    format!(
        "segments:\n  - {{name: s, connection: c, mode: lookup, lru: {{enabled: false}}{over}}}\n  \
         - {{name: t, connection: c, mode: lookup, lru: {{enabled: false}}}}\n"
    )
}

struct Rig {
    clock: Arc<ManualTicker>,
    store: Arc<SwitchStore>,
    setup: SegmentSetup,
}

impl Rig {
    /// A connection whose store is down, under the default block `call` was given.
    fn new(call: impl FnOnce(CallBound) -> CallBound) -> Self {
        let clock = Arc::new(ManualTicker::default());
        let store = Arc::new(SwitchStore::answering());
        store.down.store(true, Ordering::SeqCst);
        let dynamic: Arc<dyn Store> = Arc::<SwitchStore>::clone(&store);
        let setup = SegmentSetup {
            stores: BTreeMap::from([("c".to_owned(), dynamic)]),
            prefixes: BTreeMap::new(),
            clock: Arc::<ManualTicker>::clone(&clock),
            lru: None,
            max_id: 0,
            normalize: semaffore_core::Normalize::None,
            states: ConnStates::default(),
            call: call(CallBound::new(None, Arc::new(TimerWaiter))),
        };
        Self {
            clock,
            store,
            setup,
        }
    }

    /// The segments of one segments file that holds [`document`], as a flag set takes them.
    fn load(&self, over: &str) -> Result<Segments, semaffore_config::ConfigError> {
        let body = semaffore_testhelpers::segments_file(&document(over));
        let file = Arc::new(semaffore_testhelpers::segments_document(&body)?);
        let files = [(
            FileId::new("audiences", "beta.yaml", body.as_bytes()),
            Arc::clone(&file),
        )];
        Ok(self
            .setup
            .build(&file.segments)
            .checked_by_object(&self.setup, &files))
    }

    /// `C` when the lookup of `name` went to the store, `r` when its breaker refused it.
    async fn ask(&self, segments: &Segments, name: &str) -> char {
        let before = self.store.calls.load(Ordering::SeqCst);
        segments.prefetch_traced(&[(name, "bob")], &OFF).await;
        if self.store.calls.load(Ordering::SeqCst) > before {
            'C'
        } else {
            'r'
        }
    }
}

fn defaults(failures: i64, cooldown: u64) -> BreakerTuning {
    BreakerTuning::new(Some(failures), Some(Duration::from_secs(cooldown)))
}

// `on`: whether the default block is on. `s`, `t`: the lookups of each segment at [`TIMES`]. The default block: 2
// failures, 10 s.
#[rstest]
#[case::no_override(true, "", "CCrrrCr", "CCrrrCr")]
#[case::failures_the_cool_down_falls_back(true, ", breaker: {failures: 1}", "CrrrrCr", "CCrrrCr")]
#[case::cool_down_the_failures_fall_back(true, ", breaker: {cooldown: 1s}", "CCrCCCr", "CCrrrCr")]
#[case::off_on_one_segment(true, ", breaker: {enabled: false, failures: 1}", "CCCCCCC", "CCrrrCr")]
#[case::on_for_one_segment_under_a_default_that_is_off(
    false,
    ", breaker: {enabled: true}",
    "CCrrrCr",
    "CCCCCCC"
)]
#[case::settings_under_a_default_that_is_off_do_not_turn_it_on(
    false,
    ", breaker: {failures: 1}",
    "CCCCCCC",
    "CCCCCCC"
)]
#[case::an_empty_block(true, ", breaker: {}", "CCrrrCr", "CCrrrCr")]
#[tokio::test]
async fn a_segment_override_changes_the_breaker_of_that_segment_only(
    #[case] on: bool,
    #[case] over: &str,
    #[case] s: &str,
    #[case] t: &str,
) {
    let rig = Rig::new(|call| {
        if on {
            call.with_breaker(Some(defaults(2, 10)))
        } else {
            call.with_breaker_off(defaults(2, 10))
        }
    });
    let segments = rig.load(over).unwrap();
    let mut got = [String::new(), String::new()];
    let mut now = 0;
    for at in TIMES {
        rig.clock.advance(Duration::from_secs(at - now));
        now = at;
        for (name, seen) in ["s", "t"].into_iter().zip(&mut got) {
            seen.push(rig.ask(&segments, name).await);
        }
    }
    assert_eq!(got, [s, t]);
}

// `want_s`: three lookups of `s` after the reload; the one of `t` is refused, its breaker opened before it.
#[rstest]
#[case::an_override_is_added("", ", breaker: {failures: 1}", "Crr")]
#[case::an_override_changes(", breaker: {failures: 1}", ", breaker: {failures: 3}", "CCC")]
#[case::an_override_turns_it_off("", ", breaker: {enabled: false}", "CCC")]
#[case::an_override_is_removed(", breaker: {enabled: false}", "", "CCr")]
#[case::the_settings_stay_the_open_breaker_stays_open(
    ", breaker: {failures: 1}",
    ", onError: member, breaker: {failures: 1}",
    "rrr"
)]
#[case::the_definition_changes_under_the_same_settings_closed_as_on_semaphore(
    ", breaker: {failures: 1}",
    ", missingKey: unknown, breaker: {failures: 1}",
    "Crr"
)]
#[case::a_default_written_out_the_same_definition(
    ", breaker: {failures: 1}",
    ", missingKey: notMember, layout: set, breaker: {failures: 1}",
    "rrr"
)]
#[tokio::test]
async fn a_reload_applies_a_changed_override_and_keeps_the_other_breakers(
    #[case] first_over: &str,
    #[case] second_over: &str,
    #[case] want_s: &str,
) {
    let rig = Rig::new(|call| call.with_breaker(Some(defaults(2, 10))));
    let first = rig.load(first_over).unwrap();
    for name in ["s", "s", "t", "t"] {
        rig.ask(&first, name).await;
    }
    // the earlier segments are still served while the new file is loaded
    let second = rig.load(second_over).unwrap();
    let mut s = String::new();
    for _ in 0..3 {
        s.push(rig.ask(&second, "s").await);
    }
    let t = rig.ask(&second, "t").await;
    assert_eq!((s.as_str(), t), (want_s, 'r'));
}

// two flag sets hold two contents of one file: the later content replaces the newest one, not any that matches
#[tokio::test]
async fn a_breaker_is_kept_from_the_newest_earlier_content_only() {
    let rig = Rig::new(|call| call.with_breaker(Some(defaults(2, 10))));
    let oldest = rig.load("").unwrap();
    rig.ask(&oldest, "s").await;
    rig.ask(&oldest, "s").await;
    let newer = rig.load(", breaker: {failures: 1}").unwrap();
    // the settings of the oldest content again
    let last = rig.load(", onError: member").unwrap();
    assert_eq!(rig.ask(&last, "s").await, 'C', "starts closed");
    assert_eq!(rig.ask(&oldest, "s").await, 'r', "the oldest stays open");
    drop(newer);
}

// one reconnect of the store is one early probe, whichever of the two contents sees it first
#[tokio::test]
async fn a_reconnect_probes_a_shared_breaker_once() {
    let rig = Rig::new(|call| call.with_breaker(Some(defaults(1, 10))));
    let first = rig.load("").unwrap();
    rig.ask(&first, "s").await;
    let second = rig.load(", onError: member").unwrap();
    for (reconnect, segments, other) in [(1, &second, &first), (2, &first, &second)] {
        rig.store.reconnects.store(reconnect, Ordering::SeqCst);
        assert_eq!(rig.ask(segments, "s").await, 'C', "reconnect {reconnect}");
        assert_eq!(rig.ask(other, "s").await, 'r', "reconnect {reconnect}");
    }
}

#[tokio::test]
async fn a_shared_breaker_is_counted_once() {
    let rig = Rig::new(|call| call.with_breaker(Some(defaults(1, 10))));
    let first = Arc::new(rig.load("").unwrap());
    rig.ask(&first, "s").await;
    rig.ask(&first, "t").await;
    let second = Arc::new(rig.load(", onError: member").unwrap());
    let counts = connection_counts([&first, &second]);
    assert_eq!(counts["c"].open, 2);
}

#[test]
fn the_settings_in_force_are_told_for_each_segment() {
    let rig = Rig::new(|call| call.with_breaker(Some(defaults(2, 10))));
    let told = |over| {
        let mut bindings = Bindings::default();
        bindings.add(&rig.load(over).unwrap());
        let mut lookups = bindings.lookups().to_vec();
        lookups.sort();
        lookups
            .into_iter()
            .map(|seg| (seg.name, seg.breaker))
            .collect::<Vec<_>>()
    };
    let of = |s, t: BreakerTuning| vec![("s".to_owned(), s), ("t".to_owned(), Some(t))];
    let plain = defaults(2, 10);
    assert_eq!(told(""), of(Some(plain), plain));
    assert_eq!(
        told(", breaker: {cooldown: 1s}"),
        of(Some(defaults(2, 1)), plain)
    );
    assert_eq!(told(", breaker: {enabled: false}"), of(None, plain));
}
