//! The lanes of the poll loop as tasks (semaphore `polling.laneSet`, `Source.Run`).
//!
//! Every place is looked at by a lane of its own, and a lane is its own spawned task: its pass, its wait with its own
//! jitter and backoff, its own failures. A lane that does CPU work (decoding a large flag file) or blocks its thread
//! holds no other lane, and the lanes run on all the worker threads of the runtime.
//!
//! The supervisor owns the [`JoinSet`] of the lanes. A lane delivers what its pass read over a bounded channel, the
//! supervisor merges the answers in the order of the configuration ([`Gather`]), and then lets the lane go on. A lane
//! that panics in a pass is caught inside its own task (Go `lane.guardedPass`): the pass is a failed pass of its place
//! and the lane goes on with the state it holds, so what it served stays served and its backoff grows. The stop reaches
//! every lane; they are joined within [`JOIN_BOUND`], what is left is aborted and given one more [`JOIN_BOUND`], and a
//! lane that still does not end (a blocked thread cannot be aborted) is left behind and counted: the stop is bounded.
//!
//! When the places change ([`LaneControl::reshape`]) the lanes of the places that are gone stop and are joined, the
//! lanes of new places start, and the lanes of unchanged places keep their state and run on: they look again at once
//! (`laneSet.follow`: `started.lane.wake()`), then their interval counts from that pass, as it does in Go.

use std::panic::AssertUnwindSafe;
use std::sync::Arc;
use std::sync::atomic::{AtomicU64, AtomicUsize, Ordering};
use std::time::Duration;

use futures_util::FutureExt;
use tokio::sync::{Notify, mpsc, oneshot, watch};
use tokio::task::{AbortHandle, Id, JoinError, JoinSet};

use crate::lanes::{Gather, LaneKey, LaneOut};
use crate::loader::{Loader, PassReport};
use crate::poll::{PollSettings, Spread, Waiter};
use crate::refresh::{Places, Refresher};

/// The longest the stop waits for the lanes to end before it aborts what is left.
pub const JOIN_BOUND: Duration = Duration::from_secs(5);

/// What every lane shares.
struct Env {
    settings: PollSettings,
    waiter: Arc<dyn Waiter>,
    bound: Arc<dyn Waiter>,
    places: Option<Arc<Places>>,
}

/// What a lane delivers at the end of a pass, with the way back to tell the lane it was merged.
struct Sent {
    key: LaneKey,
    out: LaneOut,
    merged: oneshot::Sender<()>,
}

/// What one lane task owns.
struct Tools {
    env: Arc<Env>,
    out: mpsc::Sender<Sent>,
    stop: watch::Receiver<bool>,
    nudge: Arc<Notify>,
}

/// How the pass of a lane ended.
enum Ended {
    Done(PassReport),
    /// The pass ran past its bound: a failed pass, the lane goes on at its next tick.
    Failed,
    /// The lane stops.
    Stopped,
}

/// Resolves when the stop is told (also when its sender is gone).
async fn halted(stop: &mut watch::Receiver<bool>) {
    let _ = stop.wait_for(|stopped| *stopped).await;
}

fn gate_of(lane: &Loader, env: &Env) -> Option<Refresher> {
    lane.lane_place()
        .and_then(|place| env.places.as_ref().and_then(|places| places.get(place)))
        .cloned()
}

/// One pass of a lane, bounded. A panic of the pass is a failed pass (Go `lane.guardedPass`): the loader stays with the
/// lane, so the flag sets it served stay served.
async fn bounded_pass(lane: &mut Loader, tools: &mut Tools) -> Ended {
    let limit = tools.env.settings.pass_timeout();
    tokio::select! {
        done = AssertUnwindSafe(Box::pin(lane.pass())).catch_unwind() => done.map_or_else(
            |_| {
                tracing::error!("a flag source pass panicked; the previous state stays");
                Ended::Failed
            },
            Ended::Done,
        ),
        () = tools.env.bound.wait(limit) => {
            tracing::warn!("a flag source pass was abandoned at its bound; the previous state stays");
            Ended::Failed
        }
        () = halted(&mut tools.stop) => Ended::Stopped,
    }
}

/// Hand the answer of the pass to the supervisor and wait until it is merged. False when the lane stops meanwhile.
async fn deliver(lane: &mut Loader, tools: &mut Tools) -> bool {
    let (Some(key), Some(out)) = (lane.lane_key().cloned(), lane.take_out()) else {
        return true;
    };
    let (merged, wait) = oneshot::channel();
    let sent = Sent { key, out, merged };
    tokio::select! {
        sent = tools.out.send(sent) => { if sent.is_err() { return false; } }
        () = halted(&mut tools.stop) => return false,
    }
    tokio::select! {
        _ = wait => true,
        () = halted(&mut tools.stop) => false,
    }
}

/// A pass of the lane told to its place. `None` when the lane stopped, else whether the pass had failures.
async fn gated_pass(
    lane: &mut Loader,
    tools: &mut Tools,
    gate: Option<&Refresher>,
) -> Option<bool> {
    if let Some(gate) = gate {
        gate.begin();
    }
    let failed = match bounded_pass(lane, tools).await {
        Ended::Done(report) => {
            if !deliver(lane, tools).await {
                if let Some(gate) = gate {
                    gate.stop();
                }
                return None;
            }
            report.failures > 0
        }
        Ended::Failed => true,
        Ended::Stopped => {
            if let Some(gate) = gate {
                gate.stop();
            }
            return None;
        }
    };
    if let Some(gate) = gate {
        gate.end(!failed);
    }
    Some(failed)
}

/// The task of one lane: a pass, then a wait, until it is told to stop.
async fn run_lane(mut lane: Loader, mut tools: Tools, mut spread: Spread) {
    let gate = gate_of(&lane, &tools.env);
    let mut failures: u32 = 0;
    loop {
        let Some(failed) = gated_pass(&mut lane, &mut tools, gate.as_ref()).await else {
            return;
        };
        failures = if failed {
            failures.saturating_add(1)
        } else {
            0
        };
        let delay = tools.env.settings.delay(failures, spread.next_unit());
        // The interval is counted from the end of the scheduled pass: an asked pass never pushes the deadline later, so
        // steady asks for this place cannot starve its own scheduled reads.
        let due = tokio::time::Instant::now()
            .checked_add(delay)
            .unwrap_or_else(tokio::time::Instant::now);
        let mut wait = delay;
        loop {
            tokio::select! {
                () = tools.env.waiter.wait(wait) => break,
                () = tools.nudge.notified() => break,
                () = async {
                    match &gate {
                        Some(gate) => gate.asked().await,
                        None => std::future::pending().await,
                    }
                } => {
                    if gate.as_ref().is_some_and(Refresher::is_asked)
                        && gated_pass(&mut lane, &mut tools, gate.as_ref()).await.is_none()
                    {
                        return;
                    }
                    wait = due.saturating_duration_since(tokio::time::Instant::now());
                }
                () = halted(&mut tools.stop) => return,
            }
        }
    }
}

/// A lane that runs, as the supervisor knows it.
struct Entry {
    key: LaneKey,
    stop: watch::Sender<bool>,
    nudge: Arc<Notify>,
    id: Id,
    abort: AbortHandle,
    gate: Option<Refresher>,
}

/// The count of the lanes, for a test or a metric.
#[derive(Debug, Clone, Default)]
pub struct LaneCount {
    live: Arc<AtomicUsize>,
    started: Arc<AtomicU64>,
}

impl LaneCount {
    /// The lanes that run now.
    #[must_use]
    pub fn live(&self) -> usize {
        self.live.load(Ordering::SeqCst)
    }

    /// The lane tasks that were spawned so far (a lane started again after a panic counts again).
    #[must_use]
    pub fn started(&self) -> u64 {
        self.started.load(Ordering::SeqCst)
    }
}

/// The way to change the places of lanes that run.
#[derive(Debug, Clone)]
pub struct LaneControl {
    tx: mpsc::Sender<(Loader, oneshot::Sender<()>)>,
    count: LaneCount,
}

/// The end of [`LaneControl`] that [`run_lanes`] listens to.
#[derive(Debug)]
pub struct LaneInbox {
    rx: mpsc::Receiver<(Loader, oneshot::Sender<()>)>,
    count: LaneCount,
}

/// A control for the lanes of one [`run_lanes`].
#[must_use]
pub fn lane_control() -> (LaneControl, LaneInbox) {
    let (tx, rx) = mpsc::channel(1);
    let count = LaneCount::default();
    (
        LaneControl {
            tx,
            count: count.clone(),
        },
        LaneInbox { rx, count },
    )
}

impl LaneControl {
    /// The places of `loader` are the places to look at from now on. Returns when the lanes follow; false when the lanes
    /// are not running any more.
    pub async fn reshape(&self, loader: Loader) -> bool {
        let (done, applied) = oneshot::channel();
        self.tx.send((loader, done)).await.is_ok() && applied.await.is_ok()
    }

    /// The count of the lanes.
    #[must_use]
    pub fn count(&self) -> LaneCount {
        self.count.clone()
    }
}

async fn next_control(inbox: &mut Option<LaneInbox>) -> Option<(Loader, oneshot::Sender<()>)> {
    match inbox {
        Some(inbox) => inbox.rx.recv().await,
        None => std::future::pending().await,
    }
}

struct Supervisor {
    env: Arc<Env>,
    spread: Spread,
    gather: Arc<Gather>,
    out: mpsc::Sender<Sent>,
    set: JoinSet<()>,
    running: Vec<Entry>,
    count: LaneCount,
}

impl Supervisor {
    fn spawn_lane(&mut self, lane: Loader) {
        let Some(key) = lane.lane_key().cloned() else {
            return;
        };
        let gate = gate_of(&lane, &self.env);
        let (stop, stopped) = watch::channel(false);
        let nudge = Arc::new(Notify::new());
        let tools = Tools {
            env: Arc::clone(&self.env),
            out: self.out.clone(),
            stop: stopped,
            nudge: Arc::clone(&nudge),
        };
        let spread = self.spread.fork();
        let abort = self.set.spawn(run_lane(lane, tools, spread));
        self.count.started.fetch_add(1, Ordering::SeqCst);
        self.running.push(Entry {
            key,
            stop,
            nudge,
            id: abort.id(),
            abort,
            gate,
        });
        self.count.live.store(self.running.len(), Ordering::SeqCst);
    }

    /// A lane task ended. The pass catches its own panics, so an end that is a panic is a fault outside a pass: it is
    /// logged, and the place is not read again (a restart would lose the state the lane holds).
    fn joined(&mut self, ended: Result<(Id, ()), JoinError>) {
        let (id, panicked) = match ended {
            Ok((id, ())) => (id, false),
            Err(error) => (error.id(), error.is_panic()),
        };
        let Some(position) = self.running.iter().position(|entry| entry.id == id) else {
            return;
        };
        let entry = self.running.remove(position);
        self.count.live.store(self.running.len(), Ordering::SeqCst);
        if panicked {
            tracing::error!("a flag source lane task panicked outside a pass and ended");
            if let Some(gate) = &entry.gate {
                gate.abandon();
            }
        }
    }

    /// Wait for the lanes with these ids to end, at most [`JOIN_BOUND`]; what is left is aborted and waited for one more
    /// [`JOIN_BOUND`]. A lane that is stuck on a blocked thread never reaches an await and is left behind: the number of
    /// lanes that did not stop is returned.
    async fn join(&mut self, mut pending: Vec<(Id, AbortHandle)>) -> usize {
        let bound = Arc::clone(&self.env.bound);
        let mut limit = bound.wait(JOIN_BOUND);
        let mut aborted = false;
        while !pending.is_empty() {
            tokio::select! {
                ended = self.set.join_next_with_id() => {
                    let Some(ended) = ended else { break };
                    let id = ended.as_ref().map_or_else(JoinError::id, |(id, ())| *id);
                    pending.retain(|(waited, _)| *waited != id);
                    self.joined(ended);
                }
                () = &mut limit => {
                    if aborted {
                        tracing::error!(left = pending.len(), "lanes did not stop after they were aborted; they are left behind");
                        return pending.len();
                    }
                    aborted = true;
                    tracing::warn!(left = pending.len(), "lanes did not end within the bound; they are aborted");
                    for (_, handle) in &pending {
                        handle.abort();
                    }
                    limit = bound.wait(JOIN_BOUND);
                }
            }
        }
        0
    }

    /// The places changed.
    async fn reshape(&mut self, loader: Loader) {
        let (_, lanes) = loader.into_lanes(Some(&self.gather));
        let keys: Vec<LaneKey> = lanes
            .iter()
            .filter_map(|lane| lane.lane_key().cloned())
            .collect();
        let mut gone = Vec::new();
        let mut kept = Vec::new();
        for entry in std::mem::take(&mut self.running) {
            if keys.contains(&entry.key) {
                kept.push(entry);
            } else {
                entry.stop.send_replace(true);
                gone.push((entry.id, entry.abort));
            }
        }
        // the lanes that gone are no more known: their end is not a panic to start again
        self.running = kept;
        self.count.live.store(self.running.len(), Ordering::SeqCst);
        let left = self.join(gone).await;
        if left > 0 {
            tracing::error!(left, "lanes of removed places are still stuck");
        }
        for entry in &self.running {
            entry.nudge.notify_one();
        }
        for lane in lanes {
            let known = lane
                .lane_key()
                .is_some_and(|key| self.running.iter().any(|entry| &entry.key == key));
            if !known {
                self.spawn_lane(lane);
            }
        }
        retire_idle(&loader, &self.env);
        if self.running.is_empty() {
            self.gather.settle_empty();
        }
    }

    /// The stop: tell every lane, join them within the bound.
    async fn finish(&mut self) {
        let mut pending = Vec::new();
        for entry in std::mem::take(&mut self.running) {
            entry.stop.send_replace(true);
            pending.push((entry.id, entry.abort));
        }
        let left = self.join(pending).await;
        self.count.live.store(left, Ordering::SeqCst);
    }
}

fn retire_idle(loader: &Loader, env: &Env) {
    if let Some(gate) = loader
        .idle_place()
        .and_then(|place| env.places.as_ref().and_then(|places| places.get(place)))
    {
        gate.retire();
    }
}

/// Run a lane for each place of `loader` until `stop` turns true; returns when every lane is gone.
///
/// `waits` is the waiter of the schedule and the waiter of the bound ([`PollSettings::pass_timeout`] and
/// [`JOIN_BOUND`]), so a test ends a hung pass without moving the schedule. `control` changes the places while the
/// lanes run ([`lane_control`]).
///
/// A pass of a place runs at once when a call of `places` asks for one: it wakes the lane of that place and no other.
/// The first pass and the passes of the schedule never wait for the interval of a place; an asked pass does not move
/// the next scheduled pass of its lane, which stays counted from the end of the last scheduled pass. What each lane
/// serves is merged in the order of the configuration, never in the order the lanes end.
pub async fn run_lanes(
    loader: Loader,
    settings: PollSettings,
    waits: (Arc<dyn Waiter>, Arc<dyn Waiter>),
    spread: Spread,
    mut stop: watch::Receiver<bool>,
    places: Option<Arc<Places>>,
    mut control: Option<LaneInbox>,
) {
    let (waiter, bound) = waits;
    let env = Arc::new(Env {
        settings,
        waiter,
        bound,
        places,
    });
    retire_idle(&loader, &env);
    let (gather, lanes) = loader.into_lanes(None);
    let (out, mut merged) = mpsc::channel(loader.places().max(1));
    let count = control
        .as_ref()
        .map_or_else(LaneCount::default, |inbox| inbox.count.clone());
    let mut supervisor = Supervisor {
        env,
        spread,
        gather,
        out,
        set: JoinSet::new(),
        running: Vec::new(),
        count,
    };
    for lane in lanes {
        supervisor.spawn_lane(lane);
    }
    if supervisor.running.is_empty() {
        // no place at all: nothing is waited for, so the relay is ready with nothing to serve (semaphore
        // `flagdata.Consumer`: the first pull is complete when no expected place is left unread)
        supervisor.gather.settle_empty();
    }
    loop {
        tokio::select! {
            () = halted(&mut stop) => break,
            sent = merged.recv() => {
                if let Some(Sent { key, out, merged }) = sent {
                    supervisor.gather.publish(&key, out);
                    let _ = merged.send(());
                }
            }
            ended = supervisor.set.join_next_with_id(), if !supervisor.set.is_empty() => {
                if let Some(ended) = ended {
                    supervisor.joined(ended);
                }
            }
            change = next_control(&mut control) => match change {
                Some((loader, done)) => {
                    supervisor.reshape(loader).await;
                    let _ = done.send(());
                }
                None => control = None,
            },
        }
    }
    supervisor.finish().await;
    if let Some(places) = &supervisor.env.places {
        places.stop();
    }
}
