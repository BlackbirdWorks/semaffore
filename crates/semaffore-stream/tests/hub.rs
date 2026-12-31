//! The hub of the streams: the rows of semaphore `sse_newest_test.go`, `sse_window_test.go` and `sse_hub_test.go` that
//! need no response.

#![cfg(test)]

use semaffore_testhelpers::snapshot_of;
use std::sync::Arc;

use futures_util::FutureExt;
use jiff::Timestamp;
use rstest::rstest;
use semaffore_core::{Change, ChangeFeed, FlagSetState, Registry, Snapshot, Transport};
use semaffore_stream::hub::{self, Config, Hub, MAX_LAST_EVENT_ID, Message, Subscription};

fn config(etag: &str, snapshot: u64) -> Config {
    Config {
        etag: etag.to_owned(),
        stamp: None,
        modified: None,
        snapshot,
    }
}

/// What waits for the client: the event ids up to the heartbeat that is asked for here.
async fn waiting(hub: &Hub, client: &mut Subscription) -> Vec<String> {
    hub.beat();
    let mut ids = Vec::new();
    while let Some(Message::Event(event)) = client.next().await {
        ids.push(event.id.clone());
    }
    ids
}

/// The next message in words.
fn told(message: Option<Message>) -> String {
    match message {
        Some(Message::Event(event)) => event.id.clone(),
        Some(Message::Heartbeat) => "heartbeat".to_owned(),
        None => "gone".to_owned(),
    }
}

fn built(etag: &str, stamp: Option<i128>, modified: Option<i64>) -> Config {
    Config {
        stamp,
        modified,
        ..config(etag, 1)
    }
}

#[rstest]
#[case::no_date("3f", None, "3f")]
#[case::a_date_that_passed("3f", Some(36), "3f~10")]
#[case::a_date_without_a_tag("", Some(36), "")]
#[case::nothing("", None, "")]
fn id(#[case] etag: &str, #[case] stamp: Option<i128>, #[case] want: &str) {
    assert_eq!(built(etag, stamp, None).id(), want);
}

#[rstest]
#[case::tag_and_time(
    "3f",
    Some(7),
    r#"{"type":"refetchEvaluation","etag":"3f","lastModified":7}"#
)]
#[case::no_time("3f", None, r#"{"type":"refetchEvaluation","etag":"3f"}"#)]
#[case::a_time_of_zero_is_left_out("3f", Some(0), r#"{"type":"refetchEvaluation","etag":"3f"}"#)]
#[case::no_tag("", Some(7), r#"{"type":"refetchEvaluation","lastModified":7}"#)]
fn data(#[case] etag: &str, #[case] modified: Option<i64>, #[case] want: &str) {
    assert_eq!(built(etag, Some(36), modified).data(), want);
}

#[rstest]
#[case::the_newest_of_several(&[("a", 2), ("b", 3), ("c", 4)], &["c"], 2)]
#[case::an_older_one_after_a_newer_is_dropped(&[("b", 3), ("a", 2)], &["b"], 1)]
#[case::one_older_than_the_state_connected_at(&[("a", 0)], &[], 1)]
#[case::the_event_of_the_state_connected_at(&[("a", 1)], &["a"], 0)]
#[case::nothing_published(&[], &[], 0)]
#[case::one_of_the_same_order_replaces_the_one_that_waits(&[("a", 2), ("b", 2)], &["b"], 1)]
#[tokio::test]
async fn publish(#[case] published: &[(&str, u64)], #[case] want: &[&str], #[case] stale: u64) {
    let hub = Arc::new(Hub::default());
    let mut client = hub.subscribe("set", false);
    assert!(client.begin(&config("now", 1), None).is_none());
    for (etag, snapshot) in published {
        hub.publish("set", &config(etag, *snapshot));
    }
    assert_eq!(waiting(&hub, &mut client).await, want);
    assert_eq!(hub.stale(), stale);
}

/// An event that a newer one replaced is counted even when the client leaves without reading.
#[rstest]
#[case::nothing_published(false, 0, 0)]
#[case::one_waiting(false, 1, 0)]
#[case::two_replaced(false, 3, 2)]
#[case::replaced_after_a_read(true, 3, 2)]
#[tokio::test]
async fn stale(#[case] read_first: bool, #[case] published: u64, #[case] want: u64) {
    let hub = Arc::new(Hub::default());
    let mut client = hub.subscribe("set", false);
    if read_first {
        hub.publish("set", &config("first", 1));
        assert_eq!(waiting(&hub, &mut client).await, ["first"]);
    }
    for number in 0..published {
        hub.publish("set", &config("a", 2_u64.saturating_add(number)));
    }
    drop(client);
    assert_eq!(hub.stale(), want);
}

async fn keyed_and_anonymous_clients_and_late_ones_are_apart() {
    let hub = Arc::new(Hub::default());
    let mut keyed = hub.subscribe("set", false);
    hub.publish("set", &config("a", 1));
    let mut late = hub.subscribe("set", false);
    let mut anonymous = hub.subscribe("set", true);
    let mut other = hub.subscribe("other", false);
    assert_eq!(waiting(&hub, &mut keyed).await, ["a"]);
    // no event is replayed to a client that comes later
    assert_eq!(waiting(&hub, &mut late).await, Vec::<String>::new());
    assert_eq!(waiting(&hub, &mut anonymous).await, Vec::<String>::new());
    hub.publish("set", &config("b", 2));
    assert_eq!(waiting(&hub, &mut anonymous).await, ["b"]);
    assert_eq!(waiting(&hub, &mut other).await, Vec::<String>::new());
    assert_eq!(hub.stale(), 0);
}

/// What a client of `name` gets when `published` to `set` after it subscribed, and before that too.
async fn gets_of(name: &str, anonymous: bool) -> Vec<String> {
    let hub = Arc::new(Hub::default());
    hub.publish("set", &config("before", 1));
    let mut client = hub.subscribe(name, anonymous);
    hub.publish("set", &config("after", 2));
    waiting(&hub, &mut client).await
}

enum Subscribed {
    Apart,
    To(&'static str, bool, &'static [&'static str]),
}

#[rstest]
#[case::keyed_and_anonymous_clients_and_late_ones_are_apart(Subscribed::Apart)]
#[case::with_a_key(Subscribed::To("set", false, &["after"]))]
#[case::without_a_key(Subscribed::To("set", true, &["after"]))]
#[case::to_another_flag_set(Subscribed::To("other", false, &[]))]
#[tokio::test]
async fn subscribe(#[case] row: Subscribed) {
    match row {
        Subscribed::Apart => keyed_and_anonymous_clients_and_late_ones_are_apart().await,
        Subscribed::To(name, anonymous, want) => {
            assert_eq!(gets_of(name, anonymous).await, want);
        }
    }
}

async fn every_client_that_reconnects_at_once_is_counted_and_told_once() {
    let hub = Arc::new(Hub::default());
    for _ in 0..2 {
        let mut clients: Vec<Subscription> =
            (0..500).map(|_| hub.subscribe("set", false)).collect();
        assert_eq!(hub.clients(), 500);
        for client in &mut clients {
            assert!(client.begin(&config("b", 2), Some("a")).is_some());
        }
        hub.publish("set", &config("b", 2));
        for client in &mut clients {
            // the catch-up told of this event already
            assert_eq!(waiting(&hub, client).await, Vec::<String>::new());
        }
        drop(clients);
        assert_eq!(hub.clients(), 0);
    }
}

/// The id that a client holds when it connects again.
#[derive(Clone, Copy)]
enum Held {
    Behind,
    AtTheState,
    Nothing,
}

/// A date changes no publication number: the event of an earlier date that still waits is not sent after the state of a
/// later one was told.
async fn no_event_of_an_earlier_date_follows_the_state(
    held: Held,
    caught_up: bool,
    earlier_waits: bool,
) {
    let registry = Registry::default();
    let feed = Arc::new(ChangeFeed::new());
    registry.tell_changes(Arc::<ChangeFeed>::clone(&feed));
    registry.store(snapshot_of(Vec::new()));
    let mut lane = feed.subscribe(Transport::Sse);
    registry.store(snapshot_of(vec![dated().expect("flags")]));
    let change = lane.next().await.expect("a change");
    // between the two dates, and after both
    let (earlier, later) = (
        Timestamp::constant(1_000_000_000, 0),
        Timestamp::constant(2_000_000_000, 0),
    );
    let old = hub::config_of_change(&change, earlier);
    let new = hub::config_of(&registry.load(), "a", later).expect("served");
    assert_eq!(old.snapshot, new.snapshot);
    let last = match held {
        Held::Behind => Some("x".to_owned()),
        Held::AtTheState => Some(new.id()),
        Held::Nothing => None,
    };
    let queued: Vec<String> = earlier_waits.then(|| old.id()).into_iter().collect();
    let hub = Arc::new(Hub::default());
    let mut client = hub.subscribe("a", false);
    hub.publish("a", &old);
    let catch_up = client.begin(&new, last.as_deref());
    assert_eq!(catch_up.is_some(), caught_up);
    assert_eq!(waiting(&hub, &mut client).await, queued);
    assert_eq!(hub.stale(), u64::from(last.is_some()));
    // the date after it is told all the same
    hub.publish("a", &new);
    let want = if last.is_some() {
        Vec::new()
    } else {
        vec![new.id()]
    };
    assert_eq!(waiting(&hub, &mut client).await, want);
}

/// A flag set `a` with two scheduled steps, in 2000 and 2030.
fn dated() -> Result<FlagSetState, Box<dyn std::error::Error>> {
    dated_as("a")
}

/// The same flags under another name.
fn dated_as(name: &str) -> Result<FlagSetState, Box<dyn std::error::Error>> {
    let text = include_str!("fixtures/hub_flag.yaml");
    let flags = semaffore_testhelpers::flags(text)?;
    Ok(semaffore_testhelpers::flag_set(
        name.to_owned(),
        Vec::new(),
        (flags.0, semaffore_eval::Queries::default()),
        "1".to_owned(),
        Arc::default(),
    ))
}

/// semaphore `sse_window_test.go` and `sse_newest_test.go`: what is published after the client subscribed and before it
/// read the state it connects at is kept when it is of that state or newer, and dropped when it is older; an event with
/// no order is older than any state.
async fn an_event_that_waits_for_the_state(snapshot: u64, want: &[&str]) {
    let hub = Arc::new(Hub::default());
    let mut client = hub.subscribe("set", false);
    hub.publish("set", &config("waiting", snapshot));
    assert!(client.begin(&config("now", 2), None).is_none());
    assert_eq!(waiting(&hub, &mut client).await, want);
}

/// The id of the event that catches up a client that holds `last` when `etag` is served.
fn catch_up(etag: &str, last: Option<&str>) -> Option<String> {
    let hub = Arc::new(Hub::default());
    let mut client = hub.subscribe("set", false);
    client.begin(&config(etag, 1), last).map(|event| event.id)
}

enum Begin {
    CatchUp(&'static str, Option<&'static str>, Option<&'static str>),
    TooLong(usize, bool),
    ReconnectAtOnce,
    Resumed(Held, bool, bool),
    Waits(u64, &'static [&'static str]),
}

/// An id of `length` letters is held by a client of a flag set that serves it.
fn holds_a_long_id(length: usize, caught_up: bool) {
    let id = "a".repeat(length);
    assert_eq!(catch_up(&id, Some(&id)).is_some(), caught_up);
}

#[rstest]
#[case::a_client_that_did_not_resume(Begin::CatchUp("now", None, None))]
#[case::an_empty_id_is_none(Begin::CatchUp("now", Some(""), None))]
#[case::a_client_that_holds_what_is_served(Begin::CatchUp("now", Some("now"), None))]
#[case::a_client_that_is_behind(Begin::CatchUp("now", Some("old"), Some("now")))]
#[case::an_id_with_a_nul(Begin::CatchUp("a\0b", Some("a\0b"), Some("a\0b")))]
#[case::the_longest_id_that_is_read(Begin::TooLong(MAX_LAST_EVENT_ID, false))]
#[case::an_id_too_long_to_be_read(Begin::TooLong(MAX_LAST_EVENT_ID + 1, true))]
#[case::every_client_that_reconnects_at_once_is_counted_and_told_once(Begin::ReconnectAtOnce)]
#[case::resumed_behind(Begin::Resumed(Held::Behind, true, false))]
#[case::resumed_at_the_state(Begin::Resumed(Held::AtTheState, false, false))]
// nothing was told: the event is the only one the client may get
#[case::not_resumed(Begin::Resumed(Held::Nothing, false, true))]
#[case::no_order(Begin::Waits(0, &[]))]
#[case::older_than_the_state(Begin::Waits(1, &[]))]
#[case::the_swap_of_the_state_with_no_id_held(Begin::Waits(2, &["waiting"]))]
#[case::newer_than_the_state(Begin::Waits(3, &["waiting"]))]
#[tokio::test]
async fn begin(#[case] row: Begin) {
    match row {
        Begin::CatchUp(etag, last, want) => assert_eq!(catch_up(etag, last).as_deref(), want),
        Begin::TooLong(length, caught_up) => holds_a_long_id(length, caught_up),
        Begin::ReconnectAtOnce => {
            every_client_that_reconnects_at_once_is_counted_and_told_once().await;
        }
        Begin::Resumed(held, caught_up, earlier_waits) => {
            no_event_of_an_earlier_date_follows_the_state(held, caught_up, earlier_waits).await;
        }
        Begin::Waits(snapshot, want) => an_event_that_waits_for_the_state(snapshot, want).await,
    }
}

/// A client with a publication, a heartbeat, or both waiting: its next two messages.
#[rstest]
#[case::an_event_comes_before_a_heartbeat(&["a"], true, ["a", "heartbeat"])]
#[case::a_heartbeat_alone(&[], true, ["heartbeat", "waits"])]
#[case::only_the_newest_event(&["a", "b"], false, ["b", "waits"])]
#[case::nothing(&[], false, ["waits", "waits"])]
#[tokio::test]
async fn next(#[case] published: &[&str], #[case] beat: bool, #[case] want: [&str; 2]) {
    let hub = Arc::new(Hub::default());
    let mut client = hub.subscribe("set", false);
    // a dropped wait loses nothing
    assert!(client.next().now_or_never().is_none());
    for (snapshot, etag) in (1..).zip(published) {
        hub.publish("set", &config(etag, snapshot));
    }
    if beat {
        hub.beat();
    }
    let mut ask = || {
        client
            .next()
            .now_or_never()
            .map_or_else(|| "waits".to_owned(), told)
    };
    assert_eq!([ask(), ask()], want);
}

#[rstest]
#[case::no_client(0, 1)]
#[case::each_client_of_each_group(3, 1)]
#[case::beats_that_are_not_read_are_one(3, 4)]
#[tokio::test]
async fn beat(#[case] clients: usize, #[case] beats: usize) {
    let hub = Arc::new(Hub::default());
    let mut subscribed: Vec<Subscription> = (0..clients)
        .map(|number| hub.subscribe(["a", "b"][number % 2], number == 2))
        .collect();
    std::iter::repeat_with(|| hub.beat())
        .take(beats)
        .for_each(drop);
    let got: Vec<String> = subscribed
        .iter_mut()
        .flat_map(|client| {
            [(); 2].map(|()| {
                client
                    .next()
                    .now_or_never()
                    .map_or_else(|| "waits".to_owned(), told)
            })
        })
        .collect();
    assert_eq!(got, ["heartbeat", "waits"].repeat(clients));
}

#[rstest]
#[case::none(&[], 0, 0)]
#[case::one(&[("a", false)], 0, 1)]
#[case::of_each_group(&[("a", false), ("a", true), ("b", false), ("a", false)], 0, 4)]
#[case::one_that_left_is_not_counted(&[("a", false), ("b", true)], 1, 1)]
#[case::all_left(&[("a", false), ("a", false)], 2, 0)]
fn clients(#[case] groups: &[(&str, bool)], #[case] leave: usize, #[case] want: usize) {
    let hub = Arc::new(Hub::default());
    let mut subscribed: Vec<Subscription> = groups
        .iter()
        .map(|(name, anonymous)| hub.subscribe(name, *anonymous))
        .collect();
    subscribed.drain(..leave);
    assert_eq!((hub.clients(), subscribed.len()), (want, want));
}

/// A hub that recorded `failures` streams that ended early.
fn failed(failures: usize) -> Hub {
    let hub = Hub::default();
    std::iter::repeat_with(|| hub.count_start_failure())
        .take(failures)
        .for_each(drop);
    hub
}

#[rstest]
#[case::once(1, 1)]
#[case::each_time(3, 3)]
fn count_start_failure(#[case] failures: usize, #[case] want: u64) {
    let hub = failed(failures);
    assert_eq!(
        (hub.start_failures(), hub.clients(), hub.stale()),
        (want, 0, 0)
    );
}

#[rstest]
#[case::none(0, 0)]
#[case::two(2, 2)]
fn start_failures(#[case] failures: usize, #[case] want: u64) {
    assert_eq!(failed(failures).start_failures(), want);
}

/// What a flag set serves: nothing, or a configuration with this stamp.
#[derive(Debug, PartialEq, Eq)]
enum Serves {
    Nothing,
    Stamp(Option<i128>),
}

fn serves_at(name: &str, seconds: i64) -> Serves {
    let registry = Registry::default();
    registry.store(snapshot_of(vec![dated().expect("flags")]));
    let now = Timestamp::from_second(seconds).expect("time");
    hub::config_of(&registry.load(), name, now)
        .map_or(Serves::Nothing, |config| Serves::Stamp(config.stamp))
}

/// The nanoseconds of the date of the first step, 2000-01-01.
const FIRST_STEP: i128 = 946_684_800_000_000_000;
/// The nanoseconds of the date of the second step, 2030-01-01.
const SECOND_STEP: i128 = 1_893_456_000_000_000_000;

#[rstest]
#[case::a_flag_set_that_is_not_served("other", 0, Serves::Nothing)]
#[case::before_every_date("a", 0, Serves::Stamp(None))]
#[case::after_the_first_date("a", 1_000_000_000, Serves::Stamp(Some(FIRST_STEP)))]
#[case::after_every_date("a", 2_000_000_000, Serves::Stamp(Some(SECOND_STEP)))]
fn config_of(#[case] name: &str, #[case] seconds: i64, #[case] want: Serves) {
    assert_eq!(serves_at(name, seconds), want);
}

/// The change to the dated flag set, and the configuration of the registry after it.
async fn the_change() -> (Change, Config) {
    let registry = Registry::default();
    let feed = Arc::new(ChangeFeed::new());
    registry.tell_changes(Arc::<ChangeFeed>::clone(&feed));
    registry.store(snapshot_of(Vec::new()));
    let mut lane = feed.subscribe(Transport::Sse);
    registry.store(snapshot_of(vec![dated().expect("flags")]));
    let change = lane.next().await.expect("a change");
    let now = Timestamp::UNIX_EPOCH;
    let served = hub::config_of(&registry.load(), "a", now).expect("served");
    (change, served)
}

/// The publication that follows may be served before a change is told: the id names one configuration all the same.
async fn the_id_of_a_change_is_of_one_configuration() {
    let set = |date: &str| {
        let text = format!(
            "f:\n  variations: {{a: 1, b: 2}}\n  defaultRule: {{variation: a}}\n  scheduledRollout:\n    - date: {date}\n      defaultRule: {{variation: b}}\n"
        );
        let flags = semaffore_testhelpers::flags(&text).expect("flags");
        let queries = semaffore_eval::Queries::default();
        semaffore_testhelpers::flag_set(
            "a".to_owned(),
            Vec::new(),
            (flags.0, queries),
            date.to_owned(),
            Arc::default(),
        )
    };
    let registry = Registry::default();
    let feed = Arc::new(ChangeFeed::new());
    registry.tell_changes(Arc::<ChangeFeed>::clone(&feed));
    registry.store(snapshot_of(vec![set("2000-01-01T00:00:00Z")]));
    let mut lane = feed.subscribe(Transport::Sse);
    registry.store(snapshot_of(vec![set("2001-01-01T00:00:00Z")]));
    let change = lane.next().await.expect("a change");
    let now = Timestamp::from_second(2_000_000_000).expect("time");
    let want = hub::config_of(&registry.load(), "a", now).expect("served");
    registry.store(snapshot_of(vec![set("2002-01-01T00:00:00Z")]));
    assert_eq!(hub::config_of_change(&change, now), want);
}

enum Changed {
    IdOfOneConfiguration,
    At(i64, Option<i128>),
    Removed,
}

/// The change as the registry serves it, told at `seconds`; `removed` takes the served flag set out of it.
async fn of_the_change(seconds: i64, removed: bool) -> (Config, Config) {
    let (mut change, served) = the_change().await;
    if removed {
        change.served = None;
        change.removed = true;
    }
    let now = Timestamp::from_second(seconds).expect("time");
    (hub::config_of_change(&change, now), served)
}

#[rstest]
#[case::the_id_of_a_change_is_of_one_configuration(Changed::IdOfOneConfiguration)]
#[case::before_every_date(Changed::At(0, None))]
#[case::after_the_first_date(Changed::At(1_000_000_000, Some(FIRST_STEP)))]
#[case::a_removed_flag_set_has_no_date(Changed::Removed)]
#[tokio::test]
async fn config_of_change(#[case] row: Changed) {
    match row {
        Changed::IdOfOneConfiguration => the_id_of_a_change_is_of_one_configuration().await,
        Changed::At(seconds, stamp) => {
            let (got, served) = of_the_change(seconds, false).await;
            assert_eq!(got, Config { stamp, ..served });
        }
        Changed::Removed => {
            let (got, served) = of_the_change(1_000_000_000, true).await;
            assert_eq!(got, served);
        }
    }
}

async fn a_panic_in_the_publisher_does_not_stop_the_later_changes() {
    let registry = Registry::default();
    let feed = Arc::new(ChangeFeed::new());
    registry.tell_changes(Arc::<ChangeFeed>::clone(&feed));
    let serve = |version: &str| {
        let flags = semaffore_testhelpers::flags(&format!(
            "f: {{variations: {{v: {version}}}, defaultRule: {{variation: v}}}}"
        ));
        let set = semaffore_testhelpers::flag_set(
            "set".to_owned(),
            Vec::new(),
            (flags.expect("flags").0, semaffore_eval::Queries::default()),
            version.to_owned(),
            Arc::default(),
        );
        let previous = registry.load();
        registry.store(Snapshot::after(&previous, vec![set]));
    };
    serve("1");
    let hub = Arc::new(Hub::default());
    let mut client = hub.subscribe("set", false);
    let lane = feed.subscribe(Transport::Sse);
    let (called, mut calls) = tokio::sync::mpsc::unbounded_channel();
    let failed = std::sync::atomic::AtomicBool::new(false);
    let now = move || {
        // the receiver of the test lives as long as the publisher
        let _ = called.send(());
        assert!(
            failed.swap(true, std::sync::atomic::Ordering::Relaxed),
            "the clock of the test fails once"
        );
        Timestamp::UNIX_EPOCH
    };
    let publisher = tokio::spawn(hub::publish_changes(Arc::clone(&hub), lane, now));
    serve("2");
    assert!(calls.recv().await.is_some(), "the first change");
    serve("3");
    let wait = tokio::time::timeout(semaffore_testhelpers::test_timeout(), client.next());
    assert!(
        matches!(wait.await, Ok(Some(Message::Event(_)))),
        "the change after the panic is not told"
    );
    feed.close();
    assert!(publisher.await.is_ok());
}

/// What the client of a flag set got after its first event: `removed` takes the flag set away, else it stays as it
/// was, and the event of another one that follows shows that the publisher went past that change. With it, the events
/// counted as never got.
async fn published_by_the_feed(removed: bool) -> (bool, Vec<String>, u64) {
    let registry = Registry::default();
    let feed = Arc::new(ChangeFeed::new());
    registry.tell_changes(Arc::<ChangeFeed>::clone(&feed));
    registry.store(snapshot_of(Vec::new()));
    let hub = Arc::new(Hub::default());
    let mut client = hub.subscribe("a", false);
    let mut other = hub.subscribe("b", false);
    let lane = feed.subscribe(Transport::Sse);
    let publisher = tokio::spawn(hub::publish_changes(Arc::clone(&hub), lane, || {
        Timestamp::UNIX_EPOCH
    }));
    registry.store(snapshot_of(vec![dated_as("a").expect("flags")]));
    let limit = semaffore_testhelpers::test_timeout();
    let first = tokio::time::timeout(limit, client.next()).await;
    let first = matches!(first, Ok(Some(Message::Event(_))));
    let other_set = dated_as("b").expect("flags");
    if removed {
        registry.store(snapshot_of(Vec::new()));
        registry.store(snapshot_of(vec![other_set]));
    } else {
        registry.store(snapshot_of(vec![dated_as("a").expect("flags"), other_set]));
    }
    let second = tokio::time::timeout(limit, other.next()).await;
    assert!(matches!(second, Ok(Some(Message::Event(_)))), "{second:?}");
    feed.close();
    assert!(publisher.await.is_ok());
    let later = std::iter::from_fn(|| client.next().now_or_never().flatten())
        .map(|message| told(Some(message)))
        .collect();
    (first, later, hub.stale())
}

enum Publisher {
    Panics,
    Tells(bool),
}

#[rstest]
#[case::a_panic_in_the_publisher_does_not_stop_the_later_changes(Publisher::Panics)]
#[case::a_change_reaches_the_clients_of_its_flag_set(Publisher::Tells(false))]
#[case::a_removed_flag_set_is_not_told(Publisher::Tells(true))]
#[tokio::test]
async fn publish_changes(#[case] row: Publisher) {
    match row {
        Publisher::Panics => a_panic_in_the_publisher_does_not_stop_the_later_changes().await,
        Publisher::Tells(removed) => {
            assert_eq!(published_by_the_feed(removed).await, (true, Vec::new(), 0));
        }
    }
}
