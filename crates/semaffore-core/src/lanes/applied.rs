//! The line of an applied change of what is served (semaphore `flagruntime/reloadlog.go` `logApplied`): counts and
//! names of states only, never a key or a flag.

use std::sync::Arc;
use std::time::Duration;

use crate::report::LoadReport;
use crate::state::{FlagMap, Snapshot};

#[derive(Default)]
struct Changes {
    created: usize,
    updated: usize,
    deleted: usize,
}

fn flags_of(old: &FlagMap, new: &FlagMap, flags: &mut Changes) {
    for (key, flag) in new {
        match old.get(key) {
            None => flags.created = flags.created.saturating_add(1),
            Some(held) if !Arc::ptr_eq(held, flag) && held != flag => {
                flags.updated = flags.updated.saturating_add(1);
            }
            Some(_) => {}
        }
    }
    let gone = old.keys().filter(|key| !new.contains_key(*key)).count();
    flags.deleted = flags.deleted.saturating_add(gone);
}

/// Write the line of the change from `old` to `new`, which `report` describes.
pub(super) fn tell(old: &Snapshot, new: &Snapshot, report: &LoadReport, took: Duration) {
    if !tracing::enabled!(tracing::Level::INFO) {
        return;
    }
    let (mut sets, mut flags) = (Changes::default(), Changes::default());
    let none = FlagMap::new();
    let mut held: std::collections::BTreeMap<&str, _> =
        old.sets().map(|set| (set.name.as_str(), set)).collect();
    for set in new.sets() {
        match held.remove(set.name.as_str()) {
            None => {
                sets.created = sets.created.saturating_add(1);
                flags_of(&none, &set.flags, &mut flags);
            }
            Some(before) if !Arc::ptr_eq(before, set) => {
                sets.updated = sets.updated.saturating_add(1);
                flags_of(&before.flags, &set.flags, &mut flags);
            }
            Some(_) => {}
        }
    }
    for set in held.values() {
        sets.deleted = sets.deleted.saturating_add(1);
        flags_of(&set.flags, &none, &mut flags);
    }
    let place = &report.place;
    let stale = place.invalid.iter().filter(|f| f.kept_previous).count();
    let rejected: usize = place.objects.iter().map(|object| object.rejected).sum();
    tracing::info!(
        outcome = "applied",
        code = "applied",
        generation = report.tally.generation,
        snapshot = report.tally.generation,
        flagsets.created = sets.created,
        flagsets.updated = sets.updated,
        flagsets.deleted = sets.deleted,
        flags.created = flags.created,
        flags.updated = flags.updated,
        flags.deleted = flags.deleted,
        objects.ok = place.objects.len(),
        objects.stale = stale,
        objects.missing = 0_usize,
        objects.pending = 0_usize,
        objects.invalid = place.invalid_count.saturating_sub(stale),
        rejected,
        duration = ?took,
        "runtime reload"
    );
}
