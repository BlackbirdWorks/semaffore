//! The hub of the streams: the rows of semaphore `sse_newest_test.go`, `sse_window_test.go` and `sse_hub_test.go` that
//! need no response.

use std::sync::Arc;

use jiff::Timestamp;
use rstest::rstest;
use semaffore_core::{ChangeFeed, FlagSetState, Registry, Snapshot, Transport};
use semaffore_stream::hub::{
    Config, Hub, Message, Subscription, config_of, config_of_change, publish_changes,
};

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

#[rstest]
#[case::the_newest_of_several(&[("a", 2), ("b", 3), ("c", 4)], &["c"], 2)]
#[case::an_older_one_after_a_newer_is_dropped(&[("b", 3), ("a", 2)], &["b"], 1)]
#[case::one_older_than_the_state_connected_at(&[("a", 0)], &[], 1)]
#[case::the_event_of_the_state_connected_at(&[("a", 1)], &["a"], 0)]
#[tokio::test]
async fn a_client_gets_the_newest_event_and_never_an_older_one(
    #[case] published: &[(&str, u64)],
    #[case] want: &[&str],
    #[case] stale: u64,
) {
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
async fn a_client_that_leaves_counts_the_events_it_never_got(
    #[case] read_first: bool,
    #[case] published: u64,
    #[case] stale: u64,
) {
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
    assert_eq!(hub.stale(), stale);
}

#[tokio::test]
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

#[tokio::test]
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

/// The publication that follows may be served before a change is told: the id names one configuration all the same.
#[tokio::test]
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
    let registry = Registry::new();
    let feed = Arc::new(ChangeFeed::new());
    registry.tell_changes(Arc::<ChangeFeed>::clone(&feed));
    registry.store(Snapshot::new(vec![set("2000-01-01T00:00:00Z")]));
    let mut lane = feed.subscribe(Transport::Sse);
    registry.store(Snapshot::new(vec![set("2001-01-01T00:00:00Z")]));
    let change = lane.next().await.expect("a change");
    let now = Timestamp::from_second(2_000_000_000).expect("time");
    let want = config_of(&registry.load(), "a", now).expect("served");
    registry.store(Snapshot::new(vec![set("2002-01-01T00:00:00Z")]));
    assert_eq!(config_of_change(&change, now), want);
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
#[rstest]
#[case::resumed_behind(Held::Behind, true, Queued::None)]
#[case::resumed_at_the_state(Held::AtTheState, false, Queued::None)]
// nothing was told: the event is the only one the client may get
#[case::not_resumed(Held::Nothing, false, Queued::TheEarlier)]
#[tokio::test]
async fn no_event_of_an_earlier_date_follows_the_state_a_client_resumed_at(
    #[case] held: Held,
    #[case] caught_up: bool,
    #[case] queued: Queued,
) {
    let registry = Registry::new();
    let feed = Arc::new(ChangeFeed::new());
    registry.tell_changes(Arc::<ChangeFeed>::clone(&feed));
    registry.store(Snapshot::new(Vec::new()));
    let mut lane = feed.subscribe(Transport::Sse);
    registry.store(Snapshot::new(vec![dated().expect("flags")]));
    let change = lane.next().await.expect("a change");
    // between the two dates, and after both
    let (earlier, later) = (
        Timestamp::constant(1_000_000_000, 0),
        Timestamp::constant(2_000_000_000, 0),
    );
    let old = config_of_change(&change, earlier);
    let new = config_of(&registry.load(), "a", later).expect("served");
    assert_eq!(old.snapshot, new.snapshot);
    let last = match held {
        Held::Behind => Some("x".to_owned()),
        Held::AtTheState => Some(new.id()),
        Held::Nothing => None,
    };
    let queued = match queued {
        Queued::None => Vec::new(),
        Queued::TheEarlier => vec![old.id()],
    };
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

/// What still waits after the client began.
#[derive(Clone, Copy)]
enum Queued {
    None,
    TheEarlier,
}

/// A flag set `a` with two scheduled steps, in 2000 and 2030.
fn dated() -> Result<FlagSetState, Box<dyn std::error::Error>> {
    let text = "f:\n  variations: {a: 1, b: 2}\n  defaultRule: {variation: a}\n  scheduledRollout:\n    - date: 2000-01-01T00:00:00Z\n      defaultRule: {variation: b}\n    - date: 2030-01-01T00:00:00Z\n      defaultRule: {variation: a}\n";
    let flags = semaffore_testhelpers::flags(text)?;
    Ok(semaffore_testhelpers::flag_set(
        "a".to_owned(),
        Vec::new(),
        (flags.0, semaffore_eval::Queries::default()),
        "1".to_owned(),
        Arc::default(),
    ))
}

#[tokio::test]
async fn a_panic_in_the_publisher_does_not_stop_the_later_changes() {
    let registry = Registry::new();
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
    let publisher = tokio::spawn(publish_changes(Arc::clone(&hub), lane, now));
    serve("2");
    assert!(calls.recv().await.is_some(), "the first change");
    serve("3");
    let wait = tokio::time::timeout(std::time::Duration::from_secs(60), client.next());
    assert!(
        matches!(wait.await, Ok(Some(Message::Event(_)))),
        "the change after the panic is not told"
    );
    feed.close();
    assert!(publisher.await.is_ok());
}

/// semaphore `sse_window_test.go` and `sse_newest_test.go`: what is published after the client subscribed and before it
/// read the state it connects at is kept when it is of that state or newer, and dropped when it is older; an event with
/// no order is older than any state.
#[rstest]
#[case::no_order(0, &[])]
#[case::older_than_the_state(1, &[])]
#[case::the_swap_of_the_state_with_no_id_held(2, &["waiting"])]
#[case::newer_than_the_state(3, &["waiting"])]
#[tokio::test]
async fn an_event_that_waits_for_the_state_is_told_unless_the_state_is_newer(
    #[case] snapshot: u64,
    #[case] want: &[&str],
) {
    let hub = Arc::new(Hub::default());
    let mut client = hub.subscribe("set", false);
    hub.publish("set", &config("waiting", snapshot));
    assert!(client.begin(&config("now", 2), None).is_none());
    assert_eq!(waiting(&hub, &mut client).await, want);
}
