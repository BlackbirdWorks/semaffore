//! What the first pull still waits for, as the merge accounts it (semaphore `Consumer.decide`, `startCauses`).

use std::borrow::Cow;

use super::{LaneKey, LaneOut, MAX_WAITING, Slots, place_name, waiting_for};
use crate::{state::StartCause, state::StartPlaces};

/// Whether the place keeps the first pull open (semaphore `Consumer.decide`): a place that has not answered; a flag set
/// source that was never read; the `flags` block, which is in no never-read list, only while its first look runs (what
/// was restored for it is served, and a pass that panicked or was abandoned ends the look).
pub(super) fn holds_start(key: &LaneKey, out: Option<&LaneOut>) -> bool {
    out.is_none_or(|out| out.unread && (matches!(key, LaneKey::Source(_)) || !out.degraded))
}

/// What the start bound asks: the flag set sources that were never read and the `flags` block that has not answered.
pub(super) fn start_places(slots: &Slots) -> StartPlaces {
    let sources = slots.order.iter().zip(&slots.outs);
    let sources = sources.filter(|((key, _), _)| matches!(key, LaneKey::Source(_)));
    let never_read = waiting_for(sources.map(|((key, _), out)| {
        // semaphore `Consumer.decide`: a source of a connection that the cache directory brought back is not one that
        // was never read, whatever its passes did
        let cached =
            matches!(key, LaneKey::Source(source) if slots.cached.contains(&source.connection));
        (key, cached || out.as_ref().is_some_and(|out| !out.unread))
    }));
    // the block while its first look runs: nothing answered, or only what was restored for it is served
    let block = slots
        .order
        .iter()
        .zip(&slots.outs)
        .find_map(|((key, _), out)| match key {
            LaneKey::Default(block) => holds_start(key, out.as_ref()).then_some((block, out)),
            LaneKey::Source(_) => None,
        });
    let block_restored = block
        .and_then(|(_, out)| out.as_ref())
        .map_or(0, |out| out.entries.len());
    let block_waiting = block.and_then(|(block, _)| {
        block.sources.first().map(|entry| {
            format!(
                "flags {}/{}",
                entry.connection.as_deref().unwrap_or(&block.connection),
                entry
                    .key
                    .as_deref()
                    .or(entry.prefix.as_deref())
                    .unwrap_or_default()
            )
        })
    });
    // the same places as `never_read`, each with its cause
    let causes = start_causes(
        slots
            .order
            .iter()
            .zip(&slots.outs)
            .filter(|((key, _), _)| {
                !matches!(key, LaneKey::Source(source) if slots.cached.contains(&source.connection))
            })
            .map(|((key, _), out)| (key, out.as_ref())),
    );
    StartPlaces {
        never_read,
        causes,
        block_waiting,
        block_restored,
        block_cut: slots.cut.clone(),
    }
}

/// semaphore `startCauses`: each flag set source that was never read with what its last pass told (the listing that
/// failed, or the flag set files of which none could be read), else the read that the bound cuts. At most [`MAX_WAITING`].
fn start_causes<'a>(
    places: impl Iterator<Item = (&'a LaneKey, Option<&'a LaneOut>)>,
) -> Vec<StartCause> {
    places
        .filter(|(_, out)| out.is_none_or(|out| out.unread))
        .filter_map(|(key, out)| match key {
            LaneKey::Source(source) => Some((place_name(source), out)),
            LaneKey::Default(_) => None,
        })
        .take(MAX_WAITING)
        .map(|(name, out)| {
            let told = out.and_then(|out| {
                let incomplete = &out.report.incomplete;
                incomplete
                    .iter()
                    .find(|part| part.source.trim_end_matches('/') == name.trim_end_matches('/'))
                    .or_else(|| incomplete.first())
            });
            if let Some(part) = told.filter(|part| part.code != "timeout") {
                return StartCause {
                    source: name,
                    reason: part.code,
                    detail: Cow::Owned(part.detail.clone()),
                };
            }
            match out.and_then(|out| out.report.unread_files.as_ref()) {
                Some(unread) => StartCause {
                    source: name,
                    reason: unread.code,
                    detail: Cow::Owned(format!(
                        "no flag set file of the place could be read: {}",
                        unread.reason
                    )),
                },
                None => StartCause::cut(name),
            }
        })
        .collect()
}
