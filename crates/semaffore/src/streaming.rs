//! The wiring of the change streams: the feed, the hub, and the tasks that publish, tick the schedule and keep quiet
//! streams open. With every stream off nothing of it exists.

use std::sync::Arc;

use jiff::Timestamp;
use semaffore_config::Bootstrap;
use semaffore_core::changes::{ChangeFeed, ChangeLane, Transport};
use semaffore_core::guard::{guarded, guarded_call};
use semaffore_core::poll::{TimerWaiter, Waiter};
use semaffore_core::ratelimit::Monotonic;
use semaffore_core::scheduled::{SCHEDULE_TICK, Schedule};
use semaffore_core::state::Registry;
use semaffore_core::trace::{Attr, Component, SharedTracer, SpanEnd};
use semaffore_eval::Clock;
use semaffore_http::server::Settings;
use semaffore_http::sse::{Advertised, SseSettings};
use semaffore_stream::hub::{HEARTBEAT, Hub, publish_changes};
use semaffore_stream::limiter::{Caps, Limiter, random_jitter};
use tokio::sync::watch;
use tokio::task::JoinHandle;

use crate::app::WallClock;

/// Set what the listeners need of the change streams. The hub, when a stream is served.
pub fn prepare(bootstrap: &Bootstrap, settings: &mut Settings) -> Option<Arc<Hub>> {
    let server = &bootstrap.server;
    // advertised whether or not the relay itself serves the stream, as in semaphore
    let event_stream = &server.ofrep_event_stream;
    settings.event_stream = event_stream
        .base_url()
        .map(|url| Arc::new(Advertised::new(url, event_stream.inactivity_delay_sec())));
    if !server.streams.sse_on() {
        return None;
    }
    let hub = Arc::new(Hub::default());
    let debug = bootstrap
        .observability
        .logging
        .as_ref()
        .and_then(|logging| logging.level)
        == Some(semaffore_config::LogLevel::Debug);
    settings.streams = Some(Arc::new(Limiter::new(
        Caps::from(&server.streams),
        Arc::new(Monotonic::start()),
        random_jitter(),
    )));
    settings.sse = Some(SseSettings {
        hub: Arc::clone(&hub),
        debug,
    });
    Some(hub)
}

/// What the tasks of the streams work on.
#[derive(Clone)]
struct Served {
    hub: Arc<Hub>,
    registry: Arc<Registry>,
    clock: Arc<dyn Clock + Send + Sync>,
    tracer: Option<SharedTracer>,
}

/// Start the tasks of the streams, when a stream is served; each ends once `stopped` says so. Called before the first
/// publication, so that no change is missed.
pub fn start(
    hub: Option<Arc<Hub>>,
    registry: &Arc<Registry>,
    tracer: Option<&SharedTracer>,
    stopped: &watch::Receiver<bool>,
) -> Vec<JoinHandle<()>> {
    let Some(hub) = hub else {
        return Vec::new();
    };
    let served = Served {
        hub,
        registry: Arc::clone(registry),
        clock: Arc::new(WallClock),
        tracer: tracer.cloned(),
    };
    let feed = Arc::new(ChangeFeed::new());
    registry.tell_changes(Arc::<ChangeFeed>::clone(&feed));
    let lane = feed.subscribe(Transport::Sse);
    vec![
        tokio::spawn(publish(served.clone(), (feed, lane), stopped.clone())),
        tokio::spawn(beat(Arc::clone(&served.hub), stopped.clone())),
        tokio::spawn(tick(served, stopped.clone())),
    ]
}

/// `feed` is held so that it lives as long as its reader.
async fn publish(
    served: Served,
    (feed, lane): (Arc<ChangeFeed>, ChangeLane),
    mut stopped: watch::Receiver<bool>,
) {
    let clock = served.clock;
    let publishing = publish_changes(served.hub, lane, served.registry, move || clock.now());
    tokio::select! {
        _ = stopped.wait_for(|stop| *stop) => {}
        _ = guarded("change publisher", publishing) => {}
    }
    drop(feed);
}

async fn beat(hub: Arc<Hub>, mut stopped: watch::Receiver<bool>) {
    loop {
        tokio::select! {
            _ = stopped.wait_for(|stop| *stop) => return,
            () = TimerWaiter.wait(HEARTBEAT) => {}
        }
        hub.beat();
    }
}

/// semaphore `runSchedule`: the first tick runs at once, and only a tick that found a change has a span.
async fn tick(served: Served, mut stopped: watch::Receiver<bool>) {
    let mut schedule = Schedule::default();
    loop {
        let now = served.clock.now();
        let tracer = served.tracer.as_ref();
        tick_once(&mut schedule, &served.registry, now, tracer);
        tokio::select! {
            _ = stopped.wait_for(|stop| *stop) => return,
            () = TimerWaiter.wait(SCHEDULE_TICK) => {}
        }
    }
}

/// One tick of the schedule at `now`. A tick that found a change has a root span `schedule tick`, any other none.
///
/// ```
/// use semaffore::streaming::tick_once;
/// use semaffore_core::scheduled::Schedule;
/// use semaffore_core::state::Registry;
///
/// let now = jiff::Timestamp::UNIX_EPOCH;
/// tick_once(&mut Schedule::default(), &Registry::new(), now, None);
/// ```
pub fn tick_once(
    schedule: &mut Schedule,
    registry: &Registry,
    now: Timestamp,
    tracer: Option<&SharedTracer>,
) {
    let told = guarded_call("schedule tick", || schedule.tick(registry, now));
    let Some(sets) = told.filter(|sets| *sets > 0) else {
        return;
    };
    if let Some(tracer) = tracer {
        let mut span = tracer.background(Component::Schedule, "tick");
        let count = i64::try_from(sets).unwrap_or(i64::MAX);
        span.set("semaphore.schedule.flagsets", Attr::Int(count));
        span.finish(SpanEnd::default());
    }
    tracing::debug!(flag_sets = sets, "scheduled changes took effect");
}
