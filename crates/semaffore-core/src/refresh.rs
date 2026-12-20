//! Checks of the flag sources that clients ask for, and the shortest time between two of them
//! (`server.configSync.minInterval`).
//!
//! Port of the throttle of semaphore's `flagsource/polling` (`Source.RefreshFiles`, `askFree`, `askInTurn`, `askPlace`,
//! `waitSlot`): a call that finds the interval running waits for its end, and the calls that wait for the same end
//! share one pass. The pass that answers a call starts after the call arrived. The first call, and any call after a
//! full interval, asks at once; the passes of the poll loop and the first pull never wait for the interval and do not
//! count towards it. A pass through a rate-limited source fails when the limit refuses it, as any other pass does.
//!
//! semaphore keeps one slot for each place (a lane); this relay reads all its sources in one pass, so there is one
//! slot for the relay.

use std::sync::{Arc, Mutex, PoisonError};
use std::time::Duration;

use tokio::sync::{Notify, watch};

use crate::poll::Waiter;
use crate::ratelimit::Elapsed;

/// Why a requested check gave no answer.
#[derive(Debug, Clone, Copy, PartialEq, Eq, thiserror::Error)]
pub enum RefreshError {
    /// The pass that answers the call failed.
    #[error("refresh: the pass failed")]
    Pass,
    /// The poll loop stopped before the pass ended.
    #[error("refresh: stopped")]
    Stopped,
}

#[derive(Debug, Default)]
struct State {
    /// When a call last asked for a pass.
    asked_at: Option<Duration>,
    /// The number of the pass that answers the call of `asked_at`.
    asked_need: u64,
    /// Passes begun.
    started: u64,
    /// Passes ended.
    finished: u64,
    /// Whether the last pass ended without a failure.
    last_ok: bool,
    stopped: bool,
}

struct Inner {
    interval: Duration,
    clock: Arc<dyn Elapsed>,
    waiter: Arc<dyn Waiter>,
    wake: Notify,
    state: Mutex<State>,
    progress: watch::Sender<()>,
}

/// The gate of the checks that clients ask for. Cloning shares the gate.
#[derive(Clone)]
pub struct Refresher(Arc<Inner>);

impl std::fmt::Debug for Refresher {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("Refresher")
            .field("interval", &self.0.interval)
            .finish_non_exhaustive()
    }
}

impl Refresher {
    /// A gate with the shortest time between two asked passes; zero asks without a limit. `clock` measures the
    /// interval, `waiter` waits for the end of the one that runs.
    #[must_use]
    pub fn new(interval: Duration, clock: Arc<dyn Elapsed>, waiter: Arc<dyn Waiter>) -> Self {
        let (progress, _) = watch::channel(());
        Self(Arc::new(Inner {
            interval,
            clock,
            waiter,
            wake: Notify::new(),
            state: Mutex::new(State::default()),
            progress,
        }))
    }

    fn state(&self) -> std::sync::MutexGuard<'_, State> {
        self.0.state.lock().unwrap_or_else(PoisonError::into_inner)
    }

    /// Ask for a pass and wait for its end: a pass that starts after this call.
    ///
    /// # Errors
    /// [`RefreshError::Pass`] when the pass had failures, [`RefreshError::Stopped`] when the poll loop stopped.
    pub async fn refresh(&self) -> Result<(), RefreshError> {
        let need = self.ask_in_turn().await?;
        let mut progress = self.0.progress.subscribe();
        loop {
            {
                let state = self.state();
                if state.finished >= need {
                    return if state.last_ok {
                        Ok(())
                    } else {
                        Err(RefreshError::Pass)
                    };
                }
                if state.stopped {
                    return Err(RefreshError::Stopped);
                }
            }
            if progress.changed().await.is_err() {
                return Err(RefreshError::Stopped);
            }
        }
    }

    /// `askInTurn`: ask now when no interval runs, else wait for its end and ask, or share the ask of a call that
    /// waited for the same end.
    async fn ask_in_turn(&self) -> Result<u64, RefreshError> {
        let slot = match self.ask_if_free()? {
            Ok(need) => return Ok(need),
            Err(slot) => slot,
        };
        let delay = slot.saturating_sub(self.0.clock.elapsed());
        self.0.waiter.wait(delay).await;
        let mut state = self.state();
        if state.stopped {
            return Err(RefreshError::Stopped);
        }
        if state.asked_at.is_none_or(|at| at < slot) {
            let now = self.0.clock.elapsed().max(slot);
            return Ok(self.ask(&mut state, now));
        }
        Ok(state.asked_need)
    }

    /// `askFree`: ask now when no interval runs (the number of the pass), else the end of the interval.
    #[expect(
        clippy::significant_drop_tightening,
        reason = "the check of the interval and the ask are one step under the lock, so two callers cannot both find it free"
    )]
    fn ask_if_free(&self) -> Result<Result<u64, Duration>, RefreshError> {
        let mut state = self.state();
        if state.stopped {
            return Err(RefreshError::Stopped);
        }
        let now = self.0.clock.elapsed();
        let next = state
            .asked_at
            .and_then(|at| at.checked_add(self.0.interval))
            .filter(|next| *next > now);
        Ok(next.map_or_else(|| Ok(self.ask(&mut state, now)), Err))
    }

    /// `askPlace`: the pass that answers is the next one to begin; the poll loop wakes for it.
    fn ask(&self, state: &mut State, now: Duration) -> u64 {
        state.asked_at = Some(now);
        state.asked_need = state.started.saturating_add(1);
        self.0.wake.notify_one();
        state.asked_need
    }

    /// Resolves when a call asked for a pass (for the poll loop: run one now).
    pub async fn asked(&self) {
        self.0.wake.notified().await;
    }

    /// The poll loop begins a pass.
    pub fn begin(&self) {
        let mut state = self.state();
        state.started = state.started.saturating_add(1);
    }

    /// The poll loop ended a pass; `ok` tells that it had no failure.
    pub fn end(&self, ok: bool) {
        {
            let mut state = self.state();
            state.finished = state.finished.saturating_add(1);
            state.last_ok = ok;
        }
        self.0.progress.send_replace(());
    }

    /// The poll loop stopped: waiting calls end with [`RefreshError::Stopped`].
    pub fn stop(&self) {
        self.state().stopped = true;
        self.0.progress.send_replace(());
    }
}
