use std::sync::Arc;
use std::sync::atomic::AtomicBool;

use semaffore_core::LoaderStats;
use semaffore_loader::{Gather, Loader, PassReport};

/// The lanes of a loader, stepped by a test.
///
/// Each place has a lane of its own and the [`Gather`] merges what they read, as the relay runs them, but a pass runs
/// when the test asks for it and the lanes take turns in the order of the configuration. After each pass every lane
/// keeps what the merge now serves of its builds, as a lane that waits in the relay does when a pass of another place
/// releases one.
///
/// What differs from the relay: lanes never run at the same time, a pass has no time bound and its panic is not caught,
/// nothing is restored from or written to the cache directory, and changed places of a reload are not followed.
///
/// ```
/// use std::collections::BTreeMap;
/// use std::sync::Arc;
///
/// use semaffore_loader::{Loader, LoaderConfig};
/// use semaffore_core::{Readiness, Registry, Status};
/// use semaffore_testhelpers::Steps;
///
/// let cfg = LoaderConfig {
///     unusable: BTreeMap::new(),
///     set_sources: Vec::new(),
///     default_set: None,
/// };
/// let status = Arc::new(Status::new());
/// let loader = Loader::new(cfg, BTreeMap::new(), Arc::new(Registry::default()), Arc::clone(&status));
/// let mut steps = Steps::new(loader);
/// let runtime = tokio::runtime::Builder::new_current_thread().build().unwrap();
/// assert_eq!(runtime.block_on(steps.pass()).failures, 0);
/// assert_eq!(status.readiness(), Readiness::Ready("empty"));
///
/// // one lane alone: there is none for a place that no source names
/// assert!(runtime.block_on(steps.pass_of(0)).is_none());
/// assert_eq!(steps.stats().documents_parsed, 0);
///
/// // the same places under a changed loader, whose lanes start anew
/// let steps = steps.with(|loader| loader);
/// assert_eq!(steps.loader().stats().flag_parses_held, 0);
/// let loader: Loader = steps.into_loader();
/// assert_eq!(loader.stats().flag_parses_held, 0);
/// ```
#[derive(Debug)]
pub struct Steps {
    loader: Loader,
    gather: Arc<Gather>,
    lanes: Vec<Loader>,
}

impl Steps {
    /// The lanes of `loader`; nothing is read yet.
    #[must_use]
    pub fn new(loader: Loader) -> Self {
        let (gather, lanes) = loader.into_lanes();
        Self {
            loader,
            gather,
            lanes,
        }
    }

    /// The same places with the loader that `change` makes of this one. The lanes start anew, so call it before the
    /// first pass.
    #[must_use]
    pub fn with(self, change: impl FnOnce(Loader) -> Loader) -> Self {
        Self::new(change(self.loader))
    }

    /// The merge of the lanes, for a test that publishes without a pass.
    #[must_use]
    pub const fn gather(&self) -> &Arc<Gather> {
        &self.gather
    }

    /// The loader the lanes were made from.
    #[must_use]
    pub const fn loader(&self) -> &Loader {
        &self.loader
    }

    /// The loader the lanes were made from, for a test that lets the relay run it.
    #[must_use]
    pub fn into_loader(self) -> Loader {
        self.loader
    }

    /// One pass of the lane at `at`, then every lane keeps what the merge now serves of it.
    async fn step(&mut self, at: usize) -> Option<PassReport> {
        let report = step(self.lanes.get_mut(at)?, &self.gather).await;
        // the relay wakes the lane whose build was released; keeping in the others does nothing
        for lane in &mut self.lanes {
            lane.keep(&self.gather);
        }
        Some(report)
    }

    /// One pass of every lane: each is merged and kept before the next one starts. The report is the sum of what the
    /// lanes say, before the merge decides who has a claim.
    pub async fn pass(&mut self) -> PassReport {
        if self.lanes.is_empty() {
            self.gather.settle_empty();
        }
        let mut sum = PassReport::default();
        for at in 0..self.lanes.len() {
            let Some(report) = self.step(at).await else {
                continue;
            };
            sum.sets = sum.sets.saturating_add(report.sets);
            sum.flags = sum.flags.saturating_add(report.flags);
            sum.failures = sum.failures.saturating_add(report.failures);
        }
        sum
    }

    /// One pass of the lane of `place` and of no other; none when no lane looks at it.
    pub async fn pass_of(&mut self, place: usize) -> Option<PassReport> {
        let at = self
            .lanes
            .iter()
            .position(|lane| lane.lane_place() == Some(place))?;
        self.step(at).await
    }

    /// What the lanes counted, together.
    #[must_use]
    pub fn stats(&self) -> LoaderStats {
        // every lane reads the one registry: its parses are counted once, not once a lane
        let mut sum = LoaderStats {
            flag_parses_held: self.loader.stats().flag_parses_held,
            ..LoaderStats::default()
        };
        for lane in &self.lanes {
            let LoaderStats {
                queries_parsed,
                documents_parsed,
                flag_parses_held: _,
                set_files_held,
                segment_providers_held,
                entry_lists_held,
                flag_merges,
            } = lane.stats();
            for (total, count) in [
                (&mut sum.queries_parsed, queries_parsed),
                (&mut sum.documents_parsed, documents_parsed),
                (&mut sum.set_files_held, set_files_held),
                (&mut sum.segment_providers_held, segment_providers_held),
                (&mut sum.entry_lists_held, entry_lists_held),
                (&mut sum.flag_merges, flag_merges),
            ] {
                *total = total.saturating_add(count);
            }
        }
        sum
    }
}

/// A pass of one lane as the supervisor runs it: read, merged by the gather, and kept by the lane once it is served.
async fn step(lane: &mut Loader, gather: &Gather) -> PassReport {
    lane.keep(gather);
    let report = lane.marked_pass(&AtomicBool::new(false)).await;
    if let (Some(key), Some(out)) = (lane.lane_key().cloned(), lane.take_out())
        && let Some(merged) = gather.publish(&key, out)
    {
        lane.answered(&merged);
    }
    lane.keep(gather);
    report
}
