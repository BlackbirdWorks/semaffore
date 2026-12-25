//! The wiring of the change streams: the feed, the hub, and the tasks that publish, tick the schedule and keep quiet
//! streams open. With every stream off nothing of it exists.

use std::sync::Arc;

use jiff::Timestamp;
use semaffore_config::Bootstrap;
use semaffore_core::changes::{ChangeFeed, Transport};
use semaffore_core::guard::{guarded, guarded_call};
use semaffore_core::inprocess::InProcess;
use semaffore_core::poll::{TimerWaiter, Waiter};
use semaffore_core::ratelimit::Monotonic;
use semaffore_core::scheduled::{SCHEDULE_TICK, Schedule};
use semaffore_core::segments::ConnStates;
use semaffore_core::state::Registry;
use semaffore_core::trace::{Attr, Component, SharedTracer, SpanEnd};
use semaffore_eval::Clock;
use semaffore_http::server::Settings;
use semaffore_http::sse::{Advertised, SseSettings};
use semaffore_http::ws::{self, Broadcaster, WsSettings};
use semaffore_otel::{RuntimeMetrics, StreamCounts, TransportCounts, WebSocketCounts};
use semaffore_stream::hub::{HEARTBEAT, Hub, publish_changes};
use semaffore_stream::limiter::{Caps, Limiter, random_jitter};
use tokio::sync::watch;
use tokio::task::JoinHandle;

use crate::app::WallClock;

/// The clients of the streams that are served.
#[derive(Debug, Clone)]
pub struct Clients {
    sse: Option<Arc<Hub>>,
    ws: Option<Arc<Broadcaster>>,
}

/// What follows the members of the snapshot segments.
#[derive(Debug, Clone, Default)]
pub struct Members {
    /// Set while in-process evaluation is on: the content of a flag set, and a WebSocket message, then hold the
    /// members.
    pub in_process: Option<Arc<InProcess>>,
    /// The segment connections, whose loads tell of new members.
    pub connections: ConnStates,
}

/// Set what the listeners need of the change streams. The clients, when a stream is served.
pub fn prepare(bootstrap: &Bootstrap, settings: &mut Settings) -> Option<Clients> {
    let server = &bootstrap.server;
    // advertised whether or not the relay itself serves the stream, as in semaphore
    let event_stream = &server.ofrep_event_stream;
    settings.event_stream = event_stream
        .base_url()
        .map(|url| Arc::new(Advertised::new(url, event_stream.inactivity_delay_sec())));
    let (sse, ws) = (server.streams.sse_on(), server.streams.websocket_on());
    if !sse && !ws {
        return None;
    }
    let clients = Clients {
        sse: sse.then(Arc::default),
        ws: ws.then(Arc::default),
    };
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
    settings.sse = clients.sse.as_ref().map(|hub| SseSettings {
        hub: Arc::clone(hub),
        debug,
    });
    settings.ws = clients.ws.as_ref().map(|broadcaster| WsSettings {
        broadcaster: Arc::clone(broadcaster),
        allowed_origins: server.streams.allowed_origins().to_vec(),
        debug,
    });
    Some(clients)
}

/// The counts of the clients of the streams go out with the metrics.
pub(crate) fn report(metrics: &RuntimeMetrics, clients: &Clients) {
    let clients = clients.clone();
    metrics.observe_stream_clients(Arc::new(move || counts(&clients)));
}

fn counts(clients: &Clients) -> StreamCounts {
    let of = |transport, registered: usize, stale| TransportCounts {
        transport,
        registered: u64::try_from(registered).unwrap_or(u64::MAX),
        stale,
    };
    let (sse, ws) = (clients.sse.as_deref(), clients.ws.as_deref());
    StreamCounts {
        transports: sse
            .map(|hub| of("sse", hub.clients(), hub.stale()))
            .into_iter()
            .chain(ws.map(|ws| of("websocket", ws.clients(), ws.stale())))
            .collect(),
        start_write_errors: sse.map(Hub::start_failures),
        websocket: ws.map(|ws| {
            let closed = ws.closed();
            WebSocketCounts {
                writes: ws.writes(),
                flag_sets: u64::try_from(ws.flag_sets()).unwrap_or(u64::MAX),
                queue_full: closed.queue_full,
                write_timeouts: closed.write_timeouts,
                write_errors: closed.write_errors,
            }
        }),
    }
}

/// What the tasks of the streams work on.
#[derive(Clone)]
struct Served {
    registry: Arc<Registry>,
    clock: Arc<dyn Clock + Send + Sync>,
    tracer: Option<SharedTracer>,
}

/// Start the tasks of the streams and of the snapshot members.
///
/// Those of the streams run when a stream is served, and with in-process evaluation on one follows the members,
/// streams or none. Each ends once `stopped` says so. Called before the first publication, so that no change is missed.
pub fn start(
    clients: Option<Clients>,
    members: Members,
    registry: &Arc<Registry>,
    tracer: Option<&SharedTracer>,
    stopped: &watch::Receiver<bool>,
) -> Vec<JoinHandle<()>> {
    // the change feed is told of before the members are followed, so the first publication that captures them is
    // compared
    let feed = clients.as_ref().map(|_| {
        let feed = Arc::new(ChangeFeed::new());
        registry.tell_changes(Arc::<ChangeFeed>::clone(&feed));
        feed
    });
    let mut tasks = Vec::new();
    if let Some(in_process) = &members.in_process {
        registry.follow_members(in_process.limits.clone());
        let task = retell(Arc::clone(registry), members.connections, stopped.clone());
        tasks.push(tokio::spawn(task));
    }
    let (Some(clients), Some(feed)) = (clients, feed) else {
        return tasks;
    };
    let served = Served {
        registry: Arc::clone(registry),
        clock: Arc::new(WallClock),
        tracer: tracer.cloned(),
    };
    if let Some(hub) = clients.sse {
        let lane = feed.subscribe(Transport::Sse);
        let clock = Arc::clone(&served.clock);
        let publishing = publish_changes(Arc::clone(&hub), lane, move || clock.now());
        tasks.push(tokio::spawn(publish(
            Arc::clone(&feed),
            publishing,
            stopped.clone(),
        )));
        tasks.push(tokio::spawn(beat(hub, stopped.clone())));
    }
    if let Some(broadcaster) = clients.ws {
        let lane = feed.subscribe(Transport::WebSocket);
        let publishing = ws::publish_changes(broadcaster, lane, members.in_process);
        tasks.push(tokio::spawn(publish(feed, publishing, stopped.clone())));
    }
    tasks.push(tokio::spawn(tick(served, stopped.clone())));
    tasks
}

/// `feed` is held so that it lives as long as its readers.
async fn publish(
    feed: Arc<ChangeFeed>,
    publishing: impl Future<Output = ()> + Send,
    mut stopped: watch::Receiver<bool>,
) {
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

/// semaphore `SnapshotChanged`: the streams are told of new snapshot members once a load has put them in place.
async fn retell(
    registry: Arc<Registry>,
    connections: ConnStates,
    mut stopped: watch::Receiver<bool>,
) {
    loop {
        tokio::select! {
            _ = stopped.wait_for(|stop| *stop) => return,
            () = connections.members_installed() => {}
        }
        // a publication hashes the members: off the runtime workers
        let registry = Arc::clone(&registry);
        let told = tokio::task::spawn_blocking(move || {
            guarded_call("snapshot members", || registry.retell_members());
        });
        if let Err(error) = told.await {
            tracing::debug!(%error, "snapshot members: the task did not run");
        }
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
