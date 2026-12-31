//! The start and the supervision of the lanes.

use super::{
    Env, RESTART_WAIT, Schedule, Sent, Supervisor, changed_places, halted, in_use, retire_idle,
};
use crate::lanes::Coverage;
use crate::lanes::Gather;
use crate::lanes::LaneKey;
use crate::loader::Loader;
use crate::loader::RebuiltSets;
use crate::loader::Unconfirmed;
use crate::refresh::Places;
use futures_util::stream::FuturesUnordered;
use futures_util::{FutureExt, StreamExt};
use semaffore_core::BoxFuture;
use semaffore_core::LaneCount;
use semaffore_core::Monotonic;
use semaffore_core::ReloadedPlaces;
use semaffore_core::Restored;
use semaffore_core::SnapshotCache;
use semaffore_core::Watched;
use semaffore_core::guarded;
use semaffore_core::guarded_call;
use semaffore_core::pause;
use std::ops::ControlFlow;
use std::panic::AssertUnwindSafe;
use std::sync::Arc;
use std::time::Duration;
use tokio::sync::mpsc;
use tokio::sync::watch;
use tokio::task::JoinSet;

/// Run a lane for each place of `loader` until `stop` turns true; returns when every lane is gone.
///
/// `count` is told how many lanes run; without it the count of the [`Status`](semaffore_core::Status) of the loader is.
///
/// A pass of a place runs at once when a call of `places` asks for one: it wakes the lane of that place and no other.
/// The first pass and the passes of the schedule never wait for the interval of a place; an asked pass does not move
/// the next scheduled pass of its lane, which stays counted from the end of the last scheduled pass. What each lane
/// serves is merged in the order of the configuration, never in the order the lanes end.
pub async fn run_lanes(
    mut loader: Loader,
    schedule: Schedule,
    mut stop: watch::Receiver<bool>,
    places: Option<Arc<Places>>,
    count: Option<LaneCount>,
) {
    let Schedule {
        settings,
        waits,
        spread,
    } = schedule;
    let mut cache = loader.take_cache();
    let (registry, status) = loader.state_parts();
    let (waiter, bound) = waits;
    let reload = loader.take_reload();
    // place numbers are never used twice: a lane that stays keeps the number its checks are asked under
    let next = loader.places();
    let since_start = loader
        .take_start_clock()
        .unwrap_or_else(|| Arc::new(Monotonic::start()));
    let env = Arc::new(Env {
        settings,
        waiter,
        bound,
        places,
        since_start,
    });
    retire_idle(&loader, &env);
    let (gather, mut lanes) = loader.into_lanes();
    let restored = match cache.as_mut() {
        Some(cache) => {
            let (give_up, waiting) = watch::channel(false);
            // a panic of the copy is told and the relay starts without it: the lanes must still run. What could not be
            // restored is not known, so nothing is written over the copy.
            let caught =
                AssertUnwindSafe(restore_places(cache.as_mut(), &gather, &mut lanes, waiting))
                    .catch_unwind()
                    .map(|restored| restored.map_err(restore_panicked).ok());
            let mut restore = std::pin::pin!(caught);
            status.set_restoring(true);
            tokio::select! {
                restored = &mut restore => restored,
                // nothing restored is dropped: what is left is built without waiting for its segment store
                () = async {
                    tokio::select! {
                        () = env.bound.wait(settings.pass_timeout()) => {}
                        () = halted(&mut stop) => {}
                    }
                } => {
                    give_up.send_replace(true);
                    restore.await
                }
            }
        }
        None => Some(Restored::default()),
    };
    status.set_restoring(false);
    // a refused directory is not in use: there is nothing to write and `/info` does not say there is
    let cache = cache.filter(|cache| in_use(cache.as_ref()) && restored.is_some());
    let restored = restored.unwrap_or_default();
    let (out, mut merged) = mpsc::channel(loader.places().max(1));
    let count = count.unwrap_or_else(|| status.lanes().clone());
    let mut supervisor = Supervisor {
        env,
        spread,
        gather,
        out,
        set: JoinSet::new(),
        running: Vec::new(),
        count,
        restarts: FuturesUnordered::new(),
        restored: unconfirmed_of(&lanes),
    };
    for lane in lanes {
        supervisor.spawn_lane(lane);
    }
    if supervisor.running.is_empty() {
        // no place at all: nothing is waited for, so the relay is ready with nothing to serve (semaphore
        // `flagdata.Consumer`: the first pull is complete when no expected place is left unread)
        supervisor.gather.settle_empty();
    }
    // the writer of the cache directory runs beside the lanes in this task, so the one who joins the lanes joins it
    let (ended, writer_stop) = watch::channel(false);
    let writer_reload = reload.clone();
    let writer = async {
        if let Some(cache) = cache {
            cache
                .keep_saved(
                    registry,
                    status,
                    restored,
                    Watched {
                        stop: writer_stop,
                        reload: writer_reload,
                    },
                )
                .await;
        }
    };
    let lanes = async {
        supervise(supervisor, &loader, reload, (next, &mut stop), &mut merged).await;
        // the last save comes after the last change of the lanes: a source list followed at the stop is saved too
        ended.send_replace(true);
    };
    tokio::join!(lanes, writer);
}

/// Hand the restored flag sets to the lanes and serve them at once.
pub(super) async fn restore_places(
    cache: &mut dyn SnapshotCache,
    gather: &Gather,
    lanes: &mut [Loader],
    give_up: watch::Receiver<bool>,
) -> Restored {
    let records = cache.restore().await;
    let mut built = RebuiltSets::until(give_up);
    let mut refused = Vec::new();
    for lane in lanes {
        if let Some(LaneKey::Default(block)) = lane.lane_key() {
            refused = block.refused_copies(&records);
        }
        let restored = Box::pin(lane.restore(&records, &mut built)).await;
        if let Some(key) = lane.lane_key() {
            gather.seed(key, restored);
        }
    }
    Restored {
        saved: records,
        refused,
    }
}

/// Tells of a restore that panicked; the payload is not read.
pub(super) fn restore_panicked(payload: Box<dyn std::any::Any + Send>) {
    semaffore_core::discard_panic(payload);
    tracing::error!(
        "the restore from the cache directory panicked, nothing is saved until a restart"
    );
}

/// What the restore gave each lane that waits for a listing.
pub(super) fn unconfirmed_of(lanes: &[Loader]) -> Vec<(LaneKey, Unconfirmed)> {
    lanes
        .iter()
        .filter_map(|lane| Some((lane.lane_key()?.clone(), lane.unconfirmed())))
        .collect()
}

/// How long after a panic of a change of the places it is applied again.
pub(super) const FOLLOW_RETRY: Duration = Duration::from_secs(1);

/// Merge what the lanes deliver and follow the source list until the stop. Each message is guarded on its own.
pub(super) async fn supervise(
    mut supervisor: Supervisor,
    loader: &Loader,
    mut reload: Option<watch::Receiver<ReloadedPlaces>>,
    (mut next, stop): (usize, &mut watch::Receiver<bool>),
    merged: &mut mpsc::Receiver<Sent>,
) {
    let mut again: Option<BoxFuture<'static, ()>> = None;
    loop {
        // what the loop holds is borrowed, so a panic outside the guarded parts starts its next turn with it
        let turn = async {
            tokio::select! {
                () = halted(stop) => return ControlFlow::Break(()),
                next_places = changed_places(reload.as_mut()) => match next_places {
                    Some(places) => {
                        let follow = supervisor.follow(loader, places, &mut next);
                        // a follow that panicked may be half done: it is applied again from what the supervisor knows,
                        // because an equal reload is not sent twice
                        if guarded("flag source supervisor", follow).await.is_none() {
                            let bound = Arc::clone(&supervisor.env.bound);
                            again = Some(Box::pin(async move {
                                pause("flag source supervisor", bound.as_ref(), FOLLOW_RETRY).await;
                            }));
                        }
                    }
                    None => reload = None,
                },
                () = async {
                    match again.as_mut() {
                        Some(wait) => wait.await,
                        None => std::future::pending().await,
                    }
                } => {
                    again = None;
                    if let Some(places) = reload.as_mut() {
                        places.mark_changed();
                    }
                }
                sent = merged.recv() => {
                    // a lane that was stopped waits for no answer. What it left in the channel is dropped: a lane started
                    // since then may have the same key
                    if let Some(Sent { key, out, failed, merged }) = sent.filter(|sent| !sent.merged.is_closed()) {
                        let whole = out.coverage == Coverage::All;
                    if whole && !(failed || out.incomplete || out.unread) {
                            supervisor.read_well(&key);
                        }
                        // a publication that panics drops `merged`: the lane goes on and publishes at its next pass
                        guarded_call("flag source supervisor", || {
                            let gather = &supervisor.gather;
                            let _ = merged.send(if failed {
                                gather.publish_failed(&key, out)
                            } else {
                                gather.publish(&key, out)
                            });
                            supervisor.forget_confirmed();
                        });
                    }
                }
                Some(place) = supervisor.restarts.next(), if !supervisor.restarts.is_empty() => {
                    // nothing else would start it: a start that panics is tried again
                    if guarded_call("flag source supervisor", || supervisor.restart(loader, place)).is_none() {
                        supervisor.queue_restart(place, RESTART_WAIT);
                    }
                }
                ended = supervisor.set.join_next_with_id(), if !supervisor.set.is_empty() => {
                    if let Some(ended) = ended {
                        guarded_call("flag source supervisor", || supervisor.joined(ended));
                    }
                }
            }
            ControlFlow::Continue(())
        };
        match guarded("flag source supervisor", turn).await {
            Some(ControlFlow::Break(())) => break,
            Some(ControlFlow::Continue(())) => {}
            None => {
                let bound = Arc::clone(&supervisor.env.bound);
                tokio::select! {
                    () = pause("flag source supervisor", bound.as_ref(), FOLLOW_RETRY) => {}
                    () = halted(stop) => break,
                }
            }
        }
    }
    // a panic of the join must not keep the places from being told of the stop; the lanes left are aborted with the set
    guarded("flag source supervisor", supervisor.finish()).await;
    if let Some(places) = &supervisor.env.places {
        places.stop();
    }
}
