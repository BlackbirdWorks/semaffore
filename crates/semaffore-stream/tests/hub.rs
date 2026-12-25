//! The hub of the streams: the rows of semaphore `sse_newest_test.go`, `sse_window_test.go` and `sse_hub_test.go` that
//! need no response.

use std::sync::Arc;

use jiff::Timestamp;
use semaffore_core::changes::{ChangeFeed, Transport};
use semaffore_core::state::{FlagSetState, Registry, Snapshot};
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

/// The name, the events published as tag and number, the ids the client gets and the events counted as stale.
type Case<'a> = (&'a str, &'a [(&'a str, u64)], &'a [&'a str], u64);

#[tokio::test]
async fn a_client_gets_the_newest_event_and_never_an_older_one() {
    let cases: [Case; 4] = [
        (
            "the newest of several",
            &[("a", 2), ("b", 3), ("c", 4)],
            &["c"],
            2,
        ),
        (
            "an older one after a newer is dropped",
            &[("b", 3), ("a", 2)],
            &["b"],
            1,
        ),
        ("one older than the state connected at", &[("a", 0)], &[], 1),
        (
            "the event of the state connected at",
            &[("a", 1)],
            &["a"],
            0,
        ),
    ];
    for (name, published, want, stale) in cases {
        let hub = Arc::new(Hub::default());
        let mut client = hub.subscribe("set", false);
        assert!(client.begin(&config("now", 1), None).is_none(), "{name}");
        for (etag, snapshot) in published {
            hub.publish("set", &config(etag, *snapshot));
        }
        assert_eq!(waiting(&hub, &mut client).await, want, "{name}");
        assert_eq!(hub.stale(), stale, "{name}");
    }
}

/// An event that a newer one replaced is counted even when the client leaves without reading.
#[tokio::test]
async fn a_client_that_leaves_counts_the_events_it_never_got() {
    for (name, read_first, published, stale) in [
        ("nothing published", false, 0, 0),
        ("one waiting", false, 1, 0),
        ("two replaced", false, 3, 2),
        ("replaced after a read", true, 3, 2),
    ] {
        let hub = Arc::new(Hub::default());
        let mut client = hub.subscribe("set", false);
        if read_first {
            hub.publish("set", &config("first", 1));
            assert_eq!(waiting(&hub, &mut client).await, ["first"], "{name}");
        }
        for number in 0..published {
            hub.publish("set", &config("a", 2 + number));
        }
        drop(client);
        assert_eq!(hub.stale(), stale, "{name}");
    }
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

/// A date changes no publication number: the event of an earlier date that still waits is not sent after the state of a
/// later one was told.
#[tokio::test]
async fn no_event_of_an_earlier_date_follows_the_state_a_client_resumed_at() {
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
    for (name, last, caught_up, queued) in [
        ("resumed behind", Some("x".to_owned()), true, Vec::new()),
        ("resumed at the state", Some(new.id()), false, Vec::new()),
        // nothing was told: the event is the only one the client may get
        ("not resumed", None, false, vec![old.id()]),
    ] {
        let hub = Arc::new(Hub::default());
        let mut client = hub.subscribe("a", false);
        hub.publish("a", &old);
        let catch_up = client.begin(&new, last.as_deref());
        assert_eq!(catch_up.is_some(), caught_up, "{name}");
        assert_eq!(waiting(&hub, &mut client).await, queued, "{name}");
        assert_eq!(hub.stale(), u64::from(last.is_some()), "{name}");
        // the date after it is told all the same
        hub.publish("a", &new);
        let want = if last.is_some() {
            Vec::new()
        } else {
            vec![new.id()]
        };
        assert_eq!(waiting(&hub, &mut client).await, want, "{name}");
    }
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
#[tokio::test]
async fn an_event_that_waits_for_the_state_is_told_unless_the_state_is_newer() {
    for (name, snapshot, want) in [
        ("no order", 0, &[][..]),
        ("older than the state", 1, &[]),
        ("the swap of the state, with no id held", 2, &["waiting"]),
        ("newer than the state", 3, &["waiting"]),
    ] {
        let hub = Arc::new(Hub::default());
        let mut client = hub.subscribe("set", false);
        hub.publish("set", &config("waiting", snapshot));
        assert!(client.begin(&config("now", 2), None).is_none(), "{name}");
        assert_eq!(waiting(&hub, &mut client).await, want, "{name}");
    }
}
