//! The hub of the streams: the rows of semaphore `sse_newest_test.go`, `sse_window_test.go` and `sse_hub_test.go` that
//! need no response.

use std::sync::Arc;

use semaffore_stream::hub::{Config, Hub, Message, Subscription};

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
