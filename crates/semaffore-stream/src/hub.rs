//! The clients of the change streams: port of semaphore `stream.sseHub` and `resume.go`. No HTTP type.
//!
//! Each group (a flag set, with or without a key) has one channel that holds the newest event only, so a client that
//! reads slowly costs no memory of its own and skips the events in between: an event only tells a client to fetch
//! again. A publication never waits for a client.

use std::sync::Arc;
use std::sync::atomic::{AtomicU64, Ordering};

use dashmap::DashMap;
use jiff::Timestamp;
use semaffore_core::changes::{Change, ChangeLane};
use semaffore_core::scheduled::stamp_of;
use semaffore_core::state::Snapshot;
use tokio::sync::watch;

/// The longest `Last-Event-ID` that is read; a longer one is not one of ours.
pub const MAX_LAST_EVENT_ID: usize = 128;

/// The time between two heartbeats of a quiet stream.
pub const HEARTBEAT: std::time::Duration = std::time::Duration::from_secs(30);

/// What a change leads to, or what a flag set serves now.
///
/// ```
/// use semaffore_stream::hub::Config;
///
/// let config = Config { etag: "3f".to_owned(), stamp: Some(36), modified: None, snapshot: 1 };
/// assert_eq!(config.id(), "3f~10");
/// ```
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Config {
    /// The configuration tag.
    pub etag: String,
    /// The latest date of the flag set that has passed, in nanoseconds since the epoch; none for no date.
    pub stamp: Option<i128>,
    /// When the sources last changed, in seconds since the epoch.
    pub modified: Option<i64>,
    /// The number of the publication: a greater one is newer.
    pub snapshot: u64,
}

impl Config {
    /// The id of the event that announces the configuration: the tag, with `~` and the stamp once a date has passed.
    #[must_use]
    pub fn id(&self) -> String {
        match self.stamp {
            Some(date) if !self.etag.is_empty() => format!("{}~{}", self.etag, stamp_of(date)),
            Some(_) | None => self.etag.clone(),
        }
    }

    /// The data of the event, as semaphore `model.OFREPSSEEvent` writes it.
    ///
    /// ```
    /// use semaffore_stream::hub::Config;
    ///
    /// let config = Config { etag: "3f".to_owned(), stamp: None, modified: Some(7), snapshot: 1 };
    /// assert_eq!(config.data(), r#"{"type":"refetchEvaluation","etag":"3f","lastModified":7}"#);
    /// ```
    #[must_use]
    pub fn data(&self) -> String {
        let data = Data {
            kind: "refetchEvaluation",
            etag: &self.etag,
            last_modified: self.modified.unwrap_or(0),
        };
        serde_json::to_string(&data).unwrap_or_default()
    }
}

/// The place of a configuration in the order of what a flag set served: the publication, then the date that passed, for
/// a date changes what is served with no publication.
type Order = (u64, Option<i128>);

impl Config {
    const fn order(&self) -> Order {
        (self.snapshot, self.stamp)
    }
}

#[derive(serde::Serialize)]
struct Data<'a> {
    #[serde(rename = "type")]
    kind: &'static str,
    #[serde(skip_serializing_if = "str::is_empty")]
    etag: &'a str,
    #[serde(rename = "lastModified", skip_serializing_if = "is_zero")]
    last_modified: i64,
}

#[expect(clippy::trivially_copy_pass_by_ref, reason = "serde calls it so")]
const fn is_zero(number: &i64) -> bool {
    *number == 0
}

/// An event, made once for all the clients of a group.
#[derive(Debug, PartialEq, Eq)]
pub struct Event {
    /// The id a client resumes with.
    pub id: String,
    /// The data line.
    pub data: String,
    order: Order,
    /// The count of the events of the group, so a client knows how many it skipped.
    count: u64,
}

/// The flag set of a group and whether its clients have no key: semaphore closes those when public access ends.
type Group = (Arc<str>, bool);

/// The clients of the streams.
#[derive(Debug)]
pub struct Hub {
    groups: DashMap<Group, watch::Sender<Option<Arc<Event>>>>,
    beat: watch::Sender<()>,
    stale: AtomicU64,
    start_failures: AtomicU64,
}

impl Default for Hub {
    fn default() -> Self {
        Self {
            groups: DashMap::new(),
            beat: watch::Sender::new(()),
            stale: AtomicU64::new(0),
            start_failures: AtomicU64::new(0),
        }
    }
}

impl Hub {
    /// Subscribe a client of `flag_set`. It gets the events published from now on, none from before.
    ///
    /// ```
    /// use std::sync::Arc;
    ///
    /// use semaffore_stream::hub::{Config, Hub};
    ///
    /// let hub = Arc::new(Hub::default());
    /// let mut client = hub.subscribe("a", false);
    /// assert_eq!(hub.clients(), 1);
    /// let config = Config { etag: "1".to_owned(), stamp: None, modified: None, snapshot: 1 };
    /// hub.publish("a", &config);
    /// # let runtime = tokio::runtime::Builder::new_current_thread().build().unwrap();
    /// assert!(runtime.block_on(client.next()).is_some());
    /// drop(client);
    /// assert_eq!(hub.clients(), 0);
    /// ```
    #[must_use]
    pub fn subscribe(self: &Arc<Self>, flag_set: &str, anonymous: bool) -> Subscription {
        let group: Group = (Arc::from(flag_set), anonymous);
        // under the lock of the shard: neither the removal of an empty group nor a publication can come between, so the
        // count is the one of the event the receiver has seen
        let sender = self
            .groups
            .entry(group.clone())
            .or_insert_with(|| watch::Sender::new(None));
        let events = sender.subscribe();
        let seen = events.borrow().as_ref().map_or(0, |event| event.count);
        drop(sender);
        Subscription {
            hub: Arc::clone(self),
            group,
            events: Some(events),
            beat: self.beat.subscribe(),
            floor: (0, None),
            told: None,
            seen,
        }
    }

    /// Hand the event of `config` to the clients of `flag_set`, with a key or without. An event older than the one a
    /// group holds is dropped.
    pub fn publish(&self, flag_set: &str, config: &Config) {
        let name: Arc<str> = Arc::from(flag_set);
        for anonymous in [false, true] {
            let Some(group) = self.groups.get(&(Arc::clone(&name), anonymous)) else {
                continue;
            };
            let kept = group.send_if_modified(|held| {
                let (newest, count) = held
                    .as_ref()
                    .map_or(((0, None), 0), |event| (event.order, event.count));
                if config.order() < newest {
                    return false;
                }
                *held = Some(Arc::new(Event {
                    id: config.id(),
                    data: config.data(),
                    order: config.order(),
                    count: count.saturating_add(1),
                }));
                true
            });
            if !kept {
                self.stale.fetch_add(1, Ordering::Relaxed);
            }
        }
    }

    /// Ask every client for a heartbeat.
    pub fn beat(&self) {
        self.beat.send_replace(());
    }

    /// The number of subscribed clients.
    #[must_use]
    pub fn clients(&self) -> usize {
        self.groups.iter().map(|group| group.receiver_count()).sum()
    }

    /// Record a stream that ended before its first frames were handed to the connection.
    ///
    /// ```
    /// let hub = semaffore_stream::hub::Hub::default();
    /// hub.count_start_failure();
    /// assert_eq!(hub.start_failures(), 1);
    /// ```
    pub fn count_start_failure(&self) {
        self.start_failures.fetch_add(1, Ordering::Relaxed);
    }

    /// The streams that ended before their first frames were written: the client left, or its access ended (semaphore
    /// `StartWriteErrors`).
    ///
    /// ```
    /// assert_eq!(semaffore_stream::hub::Hub::default().start_failures(), 0);
    /// ```
    #[must_use]
    pub fn start_failures(&self) -> u64 {
        self.start_failures.load(Ordering::Relaxed)
    }

    /// How many events a client never got, because a newer one took their place.
    #[must_use]
    pub fn stale(&self) -> u64 {
        self.stale.load(Ordering::Relaxed)
    }
}

/// What a client has to be sent.
#[derive(Debug)]
pub enum Message {
    /// A change.
    Event(Arc<Event>),
    /// The comment that keeps a quiet stream open.
    Heartbeat,
}

/// The place of one client in its group; dropping it unsubscribes.
#[derive(Debug)]
pub struct Subscription {
    hub: Arc<Hub>,
    group: Group,
    /// Taken only by the drop.
    events: Option<watch::Receiver<Option<Arc<Event>>>>,
    beat: watch::Receiver<()>,
    floor: Order,
    told: Option<String>,
    seen: u64,
}

impl Subscription {
    /// Fix the state the client connected at, read after it subscribed: it gets no event of an older publication, and one
    /// that resumed none of an earlier date either. The event that
    /// catches up a client whose `last_event_id` is not the one served now is returned (semaphore `begin`).
    ///
    /// ```
    /// use std::sync::Arc;
    ///
    /// use semaffore_stream::hub::{Config, Hub};
    ///
    /// let hub = Arc::new(Hub::default());
    /// let now = Config { etag: "2".to_owned(), stamp: None, modified: None, snapshot: 4 };
    /// let mut client = hub.subscribe("a", false);
    /// assert!(client.begin(&now, Some("2")).is_none());
    /// let mut client = hub.subscribe("a", false);
    /// assert_eq!(client.begin(&now, Some("1")).map(|event| event.id.clone()), Some("2".to_owned()));
    /// assert!(hub.subscribe("a", false).begin(&now, None).is_none());
    /// ```
    pub fn begin(&mut self, current: &Config, last_event_id: Option<&str>) -> Option<Event> {
        self.floor = (current.snapshot, None);
        let last = last_event_id.filter(|id| !id.is_empty())?;
        // only a client that resumed was told a date: one that did not may have no other event of the change
        self.floor = current.order();
        let id = current.id();
        let behind = last.len() > MAX_LAST_EVENT_ID || last.contains('\0') || last != id;
        self.told = Some(id.clone());
        behind.then(|| Event {
            id,
            data: current.data(),
            order: current.order(),
            count: 0,
        })
    }

    /// The next message; none once the hub is gone. Dropping the future loses nothing.
    pub async fn next(&mut self) -> Option<Message> {
        loop {
            let events = self.events.as_mut()?;
            tokio::select! {
                biased;
                changed = events.changed() => {
                    changed.ok()?;
                    let Some(event) = events.borrow_and_update().clone() else {
                        continue;
                    };
                    let skipped = event.count.saturating_sub(self.seen).saturating_sub(1);
                    self.seen = event.count;
                    self.hub.stale.fetch_add(skipped, Ordering::Relaxed);
                    if event.order < self.floor {
                        self.hub.stale.fetch_add(1, Ordering::Relaxed);
                        continue;
                    }
                    // the catch-up, or the id the client holds, said this already; only the first event is compared
                    if self.told.take().is_some_and(|told| told == event.id) {
                        continue;
                    }
                    return Some(Message::Event(event));
                }
                beat = self.beat.changed() => {
                    beat.ok()?;
                    return Some(Message::Heartbeat);
                }
            }
        }
    }
}

impl Drop for Subscription {
    fn drop(&mut self) {
        // what a newer event replaced since the last read is counted here: nothing reads it later
        if let Some(events) = self.events.take() {
            let count = events.borrow().as_ref().map_or(0, |event| event.count);
            let replaced = count.saturating_sub(self.seen).saturating_sub(1);
            self.hub.stale.fetch_add(replaced, Ordering::Relaxed);
        }
        self.hub
            .groups
            .remove_if(&self.group, |_, group| group.receiver_count() == 0);
    }
}

/// What the flag set `name` of `snapshot` serves at `now`; none when the snapshot serves no such flag set.
///
/// ```
/// use semaffore_core::state::Snapshot;
/// use semaffore_stream::hub::config_of;
///
/// assert!(config_of(&Snapshot::default(), "a", jiff::Timestamp::UNIX_EPOCH).is_none());
/// ```
#[must_use]
pub fn config_of(snapshot: &Snapshot, name: &str, now: Timestamp) -> Option<Config> {
    let set = snapshot.told_set(name)?;
    let identity = snapshot.identity(set);
    Some(Config {
        etag: identity.tag.to_string(),
        stamp: set.last_date(now),
        modified: identity.modified.map(Timestamp::as_second),
        snapshot: identity.number,
    })
}

/// What `change` leads to, all of it read from the one publication the change is of: the registry may serve a newer one.
///
/// ```
/// use std::sync::Arc;
///
/// use semaffore_core::changes::{Change, ConfigIdentity, Difference};
/// use semaffore_stream::hub::config_of_change;
///
/// let change = Change {
///     flag_set: "a".to_owned(),
///     difference: Difference::default(),
///     identity: ConfigIdentity { number: 3, ..ConfigIdentity::default() },
///     served: None,
///     removed: false,
/// };
/// assert_eq!(config_of_change(&change, jiff::Timestamp::UNIX_EPOCH).snapshot, 3);
/// ```
#[must_use]
pub fn config_of_change(change: &Change, now: Timestamp) -> Config {
    let identity = change.identity;
    Config {
        etag: identity.tag.to_string(),
        stamp: change.served.as_ref().and_then(|set| set.last_date(now)),
        modified: identity.modified.map(Timestamp::as_second),
        snapshot: identity.number,
    }
}

/// Hand each change of `lane` to the clients of `hub`, until the feed is closed.
pub async fn publish_changes(hub: Arc<Hub>, lane: ChangeLane, now: impl Fn() -> Timestamp + Send) {
    lane.each("change publisher", move |change| {
        // a flag set that is gone has no stream left to tell: the publication that removed it ends them
        if !change.removed {
            hub.publish(&change.flag_set, &config_of_change(&change, now()));
        }
        std::future::ready(())
    })
    .await;
}
