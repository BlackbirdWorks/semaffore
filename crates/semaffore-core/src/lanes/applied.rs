//! The line of an applied change of what is served (semaphore `flagruntime/reloadlog.go` `logApplied`): counts and
//! names of states only, never a key or a flag.

use std::sync::Arc;
use std::time::Duration;

use crate::inprocess::{InProcess, refused_count};
use crate::report::LoadReport;
use crate::state::{FlagMap, FlagSetState, Snapshot};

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
            Some(held)
                if !Arc::ptr_eq(&held.prepared, &flag.prepared)
                    && held.prepared != flag.prepared =>
            {
                flags.updated = flags.updated.saturating_add(1);
            }
            Some(_) => {}
        }
    }
    let gone = old.keys().filter(|key| !new.contains_key(*key)).count();
    flags.deleted = flags.deleted.saturating_add(gone);
}

/// The metadata key that a flag refused to in-process providers carries.
const REFUSED_METADATA: &str = "semaphore_in_process_refused";

/// Write the line of the change from `old` to `new`, which `report` describes, and with `in_process` on the line that
/// counts the flags of the changed flag sets that are refused to in-process providers (semaphore
/// `logInProcessRefused`).
pub(super) fn tell(
    old: &Snapshot,
    new: &Snapshot,
    report: &LoadReport,
    took: Duration,
    in_process: Option<&InProcess>,
) {
    let told = tracing::enabled!(tracing::Level::INFO);
    let in_process = in_process.filter(|_| tracing::enabled!(tracing::Level::WARN));
    if !told && in_process.is_none() {
        return;
    }
    let (mut sets, mut flags) = (Changes::default(), Changes::default());
    let mut refused = 0_usize;
    let mut count = |set: &FlagSetState| {
        if let Some(shown) = in_process {
            refused = refused.saturating_add(refused_count(set, shown));
        }
    };
    let none = FlagMap::new();
    let mut held: std::collections::BTreeMap<&str, _> =
        old.sets().map(|set| (set.name.as_str(), set)).collect();
    for set in new.sets() {
        match held.remove(set.name.as_str()) {
            None => {
                sets.created = sets.created.saturating_add(1);
                flags_of(&none, &set.flags, &mut flags);
                count(set);
            }
            Some(before) if !Arc::ptr_eq(before, set) => {
                sets.updated = sets.updated.saturating_add(1);
                flags_of(&before.flags, &set.flags, &mut flags);
                count(set);
            }
            Some(_) => {}
        }
    }
    for set in held.values() {
        sets.deleted = sets.deleted.saturating_add(1);
        flags_of(&set.flags, &none, &mut flags);
    }
    let place = &report.place;
    let states = place.states;
    let rejected: usize = place.objects.iter().map(|object| object.rejected).sum();
    if told {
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
            objects.ok = place.objects.len().saturating_sub(states.kept),
            objects.stale = states.stale,
            objects.missing = states.missing,
            objects.pending = 0_usize,
            objects.invalid = states.invalid,
            rejected,
            duration = ?took,
            "runtime reload"
        );
    }
    if refused > 0 {
        tracing::warn!(
            flags_in_reloaded_flag_sets = refused,
            metadata = REFUSED_METADATA,
            "flags that use segments or hold integers outside the 32-bit range are served disabled to in-process providers; they are evaluated on the relay only"
        );
    }
}
