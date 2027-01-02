//! The holder: reads again the held sets of lookup segments.

use std::collections::{BTreeMap, HashSet};
use std::sync::Arc;
use std::time::Duration;
use tokio_util::sync::CancellationToken;

use futures_util::StreamExt;
use futures_util::stream::FuturesUnordered;

use crate::served::{Gathered, Resting, bindings, connection_down};
use semaffore_core::{BoxFuture, Registry, Segments, Waiter};

/// How often the holder looks for a held set that is due (semaphore wakes its poll loop every 100 ms).
const HOLD_STEP: Duration = Duration::from_millis(100);

/// The round of the holder on one connection, and the bindings whose read panicked in it.
struct HeldPass {
    connection: String,
    panicked: Vec<Arc<Segments>>,
}

/// The connections with due held sets and no round running, each with its bindings, the longest waiting one first.
/// Each binding is guarded on its own.
fn held_work(
    served: &[Arc<Segments>],
    busy: &HashSet<String>,
    resting: &mut Resting,
) -> BTreeMap<String, Vec<(Duration, Arc<Segments>)>> {
    let mut work: BTreeMap<String, Vec<(Duration, Arc<Segments>)>> = BTreeMap::new();
    for set in served {
        if resting.holds(set) {
            continue;
        }
        let Some(due_sets) = semaffore_core::guarded_call("segment holder", || set.held_due())
        else {
            resting.add(set);
            continue;
        };
        for (connection, due) in due_sets {
            if busy.contains(connection) {
                continue;
            }
            let sets = work.entry(connection.to_owned()).or_default();
            match sets.iter_mut().find(|(_, held)| Arc::ptr_eq(held, set)) {
                Some((first, _)) => *first = (*first).min(due),
                None => sets.push((due, Arc::clone(set))),
            }
        }
    }
    for sets in work.values_mut() {
        sets.sort_by_key(|(due, _)| *due);
    }
    work
}

/// One round of the holder on one connection. Each binding is guarded on its own.
async fn hold_round(
    connection: String,
    sets: Vec<(Duration, Arc<Segments>)>,
    registry: Arc<Registry>,
    tracer: Option<semaffore_core::SharedTracer>,
) -> HeldPass {
    let mut failed = 0_usize;
    let mut news = false;
    let mut panicked = Vec::new();
    for (_, set) in sets {
        let read = set.refresh_held_of(&connection, tracer.as_ref());
        let Some((unread, silent, new)) = semaffore_core::guarded("segment holder", read).await
        else {
            panicked.push(set);
            continue;
        };
        failed = failed.saturating_add(unread);
        news |= new;
        if silent {
            break;
        }
    }
    // detail for the connections that are down, as every failure of a pass is (semaphore `reportErrors`)
    if news {
        let snapshot = registry.load();
        if connection_down(&connection, bindings(&snapshot)) {
            tracing::debug!(
                failed,
                "held segment sets could not be read, the last set keeps answering until its ttl"
            );
        } else {
            tracing::warn!(
                failed,
                "held segment sets could not be read, the last set keeps answering until its ttl"
            );
        }
    }
    HeldPass {
        connection,
        panicked,
    }
}

/// Read again the held sets of lookup segments until `stop` is cancelled.
///
/// Each set is read when it is due, and each connection has its own round (semaphore polls each binding apart), so a
/// store that does not answer delays no other connection; its round ends at that call. Cancelling `stop` drops the
/// rounds that run. A step that fails is retried at the next due time; the failure is logged once until a round reads all it
/// asks, with no names or ids.
///
/// When `tracer` is set, a round starts one `segments hold refresh` root span for each binding (the segments of one
/// segments file, which the flag sets that list the file share) that has due held sets on the round's connection.
/// A round whose store does not answer ends at that call, so the bindings after it get no span in that round.
pub async fn run_holder_traced(
    registry: Arc<Registry>,
    waiter: &dyn Waiter,
    stop: CancellationToken,
    tracer: Option<semaffore_core::SharedTracer>,
) {
    let mut resting = Resting::default();
    let mut gathered = Gathered::default();
    let mut busy: HashSet<String> = HashSet::new();
    let mut rounds: FuturesUnordered<BoxFuture<'static, HeldPass>> = FuturesUnordered::new();
    let mut due = true;
    let mut tick = waiter.wait(HOLD_STEP);
    loop {
        if due {
            due = false;
            resting.round();
            // a set whose read panicked is still due, and is read again after its rest
            semaffore_core::guarded_call("segment holder", || {
                let served = gathered.of(&registry.load());
                for (connection, sets) in held_work(served, &busy, &mut resting) {
                    busy.insert(connection.clone());
                    let round = hold_round(connection, sets, Arc::clone(&registry), tracer.clone());
                    rounds.push(Box::pin(round));
                }
            });
        }
        tokio::select! {
            () = &mut tick => {
                tick = waiter.wait(HOLD_STEP);
                due = true;
            }
            () = stop.cancelled() => {}
            Some(pass) = rounds.next(), if !rounds.is_empty() => {
                busy.remove(&pass.connection);
                for set in &pass.panicked {
                    resting.add(set);
                }
            }
        }
        if stop.is_cancelled() {
            return;
        }
    }
}
