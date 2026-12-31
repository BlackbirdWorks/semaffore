//! [`Gather`] over a change of the places, and the merge of what the lanes serve.

use super::claims::resolve;
use super::claims::tell_lost;
use super::start::holds_start;
use super::start::start_places;
use super::{
    Claim, Gather, Holder, LaneEntry, LaneKey, LaneOut, Listing, Merged, Move, Slots, applied,
    failed_while_unread, holders, public_file, saved_under, served_of, source_name, tell_moves,
    tell_public, trouble_of, waiting_for,
};
use crate::Loader;
use crate::loader::UnknownFields;
use semaffore_core::FlagSetState;
use semaffore_core::IncompleteSource;
use semaffore_core::InvalidFile;
use semaffore_core::MAX_PROBLEMS;
use semaffore_core::PlaceReport;
use semaffore_core::ServedObject;
use semaffore_core::Snapshot;
use semaffore_core::SourceReport;
use std::collections::BTreeMap;
use std::collections::BTreeSet;
use std::collections::HashSet;
use std::sync::Arc;
use std::sync::PoisonError;
use std::time::Duration;

impl Gather {
    /// Take the places of a changed source list (semaphore `laneSet.follow`): a place that stays keeps its answer, what
    /// a removed place served goes at once unless a new place covers its flag set file.
    pub fn reshape(&self, order: Vec<(LaneKey, usize)>) {
        let mut slots = self.inner.lock().unwrap_or_else(PoisonError::into_inner);
        let mut before: Vec<_> = std::mem::take(&mut slots.order)
            .into_iter()
            .zip(std::mem::take(&mut slots.outs))
            .zip(std::mem::take(&mut slots.held))
            .map(Some)
            .collect();
        let mut outs: Vec<Option<LaneOut>> = Vec::with_capacity(order.len());
        let mut held: Vec<Vec<(Arc<LaneEntry>, Option<jiff::Timestamp>)>> =
            Vec::with_capacity(order.len());
        for (key, _) in &order {
            let kept = before.iter_mut().find_map(|slot| {
                slot.take_if(|((known, _), _)| known.0 == *key)
                    .map(|((_, out), held)| (out, held))
            });
            let (out, kept_held) = kept.unwrap_or_default();
            outs.push(out);
            held.push(kept_held);
        }
        for ((_, out), gone_held) in before.into_iter().flatten() {
            for (entry, date) in served_of(out).chain(gone_held) {
                let owner = entry.file.as_ref().and_then(|file| {
                    order.iter().position(|(key, _)| match key {
                        LaneKey::Source(source) => source.covers(&file.0, &file.1),
                        LaneKey::Default(_) => false,
                    })
                });
                if let Some(owner) = owner
                    && outs.get(owner).is_some_and(Option::is_none)
                    && let Some((LaneKey::Source(place), _)) = order.get(owner)
                    && let Some(list) = held.get_mut(owner)
                {
                    list.push((saved_under(entry, &place.prefix), date));
                }
            }
        }
        let readers = slots.readers.take();
        let ghosts = std::mem::take(&mut slots.ghosts);
        let cached = std::mem::take(&mut slots.cached);
        // a `flags` block that is gone takes its cut read with it
        let cut = slots.cut.take().filter(|_| {
            order
                .iter()
                .any(|(key, _)| matches!(key, LaneKey::Default(_)))
        });
        let counter = std::mem::take(&mut slots.counter);
        let told_unknown = std::mem::take(&mut slots.told_unknown);
        let told_lost = std::mem::take(&mut slots.told_lost);
        let told_public = slots.told_public;
        let told_restored = std::mem::take(&mut slots.told_restored);
        let lost_files = std::mem::take(&mut slots.lost_files);
        let mut stood = std::mem::take(&mut slots.stood);
        // a place that is gone takes nothing any more
        stood.retain(|stood| order.iter().any(|(_, of)| *of == stood.place));
        let mut forfeited = std::mem::take(&mut slots.forfeited);
        forfeited.retain(|(place, _)| order.iter().any(|(_, of)| of == place));
        let mut notices = std::mem::take(&mut slots.notices);
        notices.retain(|place, _| order.iter().any(|(_, of)| of == place));
        let claimed = std::mem::take(&mut slots.claimed);
        let claim_moves = slots.claim_moves;
        let mut restarted = std::mem::take(&mut slots.restarted);
        restarted.retain(|known| order.iter().any(|(key, _)| key == known));
        let sources = std::mem::take(&mut slots.sources);
        *slots = Slots {
            order,
            outs,
            held,
            readers,
            ghosts,
            cached,
            restarted,
            cut,
            counter,
            sources,
            told_unknown,
            told_lost,
            told_public,
            told_restored,
            stood,
            forfeited,
            lost_files,
            notices,
            claimed,
            claim_moves,
        };
        Self::confirm(&mut slots);
        self.store(&mut slots, None);
        drop(slots);
    }

    /// No place is looked at: serve nothing and tell the readiness that the first pull is complete.
    pub fn settle_empty(&self) {
        let mut slots = self.inner.lock().unwrap_or_else(PoisonError::into_inner);
        self.store(&mut slots, None);
        drop(slots);
    }

    /// Merge what the places answered and publish it, when [`Snapshot::follow`] finds a change. `open` says that the
    /// claims that moved are tracked, with whether the first pull is open (none: a restored answer, which moves
    /// nothing). `announce` gets the generation and the public flag sets, before the snapshot is published. Returns
    /// whether nothing is served by a complete read, whether a flag set file is invalid, the claims that moved and the
    /// flag set files that lost a claim.
    pub(super) fn serve(
        &self,
        slots: &mut Slots,
        open: Option<bool>,
        started: Option<jiff::Timestamp>,
        announce: impl FnOnce(&mut Slots, u64, Vec<(String, String)>),
    ) -> (bool, bool, Vec<Move>, Vec<(String, InvalidFile)>) {
        let previous = self.registry.load();
        let (
            (followed, empty),
            where_is,
            ((mut lost, losers), (served, files), public),
            (stood, claimed),
        ) = Self::merge(slots, &previous, open.unwrap_or(false));
        slots.serve(stood);
        slots.forfeit(&losers);
        let moved = open.map_or_else(Vec::new, |_| Self::track_claims(slots, claimed));
        let mut losers = losers;
        for (name, file) in slots.outs.iter().flatten().flat_map(|out| &out.twice) {
            lost.insert(name.clone());
            losers.push((name.clone(), file.clone()));
        }
        // semaphore, `Readiness.state`: an invalid flag set file, one that lost a claim included, is `degraded`,
        // before `empty`. The cut read of the `flags` block is such a file until the block is read
        let invalid = !lost.is_empty()
            || slots.cut.is_some()
            || slots
                .outs
                .iter()
                .flatten()
                .any(|out| !out.report.invalid.is_empty());
        let snapshot = followed.next.as_ref().unwrap_or(&previous);
        let kept = followed.next.is_none();
        let listed: Vec<InvalidFile> = losers.iter().map(|(_, file)| file.clone()).collect();
        slots.lost_files = Arc::new(listed.iter().map(|file| file.file.clone()).collect());
        let before = slots.counter.generation();
        let generation = self.report(slots, (snapshot, kept), (served, files), listed);
        if generation != before {
            let report = self.status.report();
            // the change is dated when it is applied: no second reading of the clock
            let took = report
                .tally
                .last_applied
                .zip(started)
                .map(|(applied, from)| {
                    let elapsed = applied.duration_since(from);
                    Duration::try_from(elapsed).unwrap_or_default()
                });
            applied::tell(
                &previous,
                snapshot,
                &report,
                took.unwrap_or_default(),
                self.in_process.as_deref(),
            );
        }
        announce(slots, generation, public);
        self.registry.advance(followed);
        if let Some(map) = &self.place_map {
            map.replace(where_is);
        }
        (empty, invalid, moved, losers)
    }

    /// Publish the merge of what the places answered and tell the readiness. A place that has not answered yet makes
    /// the relay unready only before the first pull is complete (semaphore: once ready, always ready).
    pub(super) fn store(&self, slots: &mut Slots, started: Option<jiff::Timestamp>) {
        // semaphore `firstPullOpen`: asked before this merge is told to the readiness
        let open = !self.status.flag_sources_read();
        // semaphore `Consumer.apply`: at the first public flag set and at each change of what is served
        let (empty, invalid, moved, lost) = self.serve(
            slots,
            Some(open),
            started,
            |slots, generation, mut public| {
                if !public.is_empty() && slots.told_public != Some(generation) {
                    slots.told_public = Some(generation);
                    public.retain(|(_, name)| !slots.told_restored.contains(name));
                    tell_public(public);
                }
            },
        );
        // before the readiness is told, so that the start bound never sees a pass without its places
        self.status.publish_start_places(start_places(slots));
        let unread = !self.status.flag_sources_read()
            && slots
                .order
                .iter()
                .zip(&slots.outs)
                .any(|((key, _), out)| holds_start(key, out.as_ref()));
        // a place that the start bound left unread keeps the relay `degraded` until it is read
        let late = self.status.ended_at_bound();
        let degraded = invalid
            || slots.outs.iter().any(|slot| {
                slot.as_ref()
                    .is_none_or(|out| out.degraded || late && out.unread)
            });
        if open && !unread {
            tell_moves(moved);
        }
        // semaphore `noteInvalid`: told against a complete read only, nothing before the first pull is over
        if !unread {
            let incomplete: Vec<IncompleteSource> = slots
                .outs
                .iter()
                .flatten()
                .flat_map(|out| out.report.incomplete.iter().cloned())
                .collect();
            tell_lost(lost, &incomplete, &mut slots.told_lost);
        }
        // a pass that did not read its place says it was degraded, or that it listed it; what was only restored says
        // neither, and semaphore names no failure for it
        self.status.unread_only_waits(!failed_while_unread(slots));
        self.status.pass_done(unread, degraded, empty && !invalid);
        // against a read of every place only; a place that failed later keeps what it read last. The `flags` block
        // that the start bound cut is not waited for: it is unread until a read works, which may be never
        let cut = slots.cut.is_some();
        if slots.order.iter().zip(&slots.outs).all(|((key, _), slot)| {
            cut && matches!(key, LaneKey::Default(_))
                || slot.as_ref().is_some_and(|out| !out.unread)
        }) {
            // the start is over: a restored public set is named again at the next change, as any other
            slots.told_restored.clear();
            Self::tell_unknown(slots);
        }
    }

    /// The flag set files that lost a claim, over the places and inside one, as `/info` lists them.
    pub(crate) fn lost_files(&self) -> Vec<InvalidFile> {
        let slots = self.inner.lock().unwrap_or_else(PoisonError::into_inner);
        let (_, _, ((_, mut losers), _, _), _) = Self::merge(&slots, &self.registry.load(), false);
        losers.extend(
            slots
                .outs
                .iter()
                .flatten()
                .flat_map(|out| out.twice.clone()),
        );
        drop(slots);
        losers.into_iter().map(|(_, file)| file).collect()
    }

    pub(super) fn now(&self) -> Option<jiff::Timestamp> {
        self.clock.as_ref().map(|clock| clock.now())
    }

    /// Publish what `/info` says about the loader, before the snapshot and the readiness tell of the pass. The flag
    /// says that the snapshot is the one that is served already. Returns the generation of what is published.
    pub(super) fn report(
        &self,
        slots: &mut Slots,
        snapshot: (&Snapshot, bool),
        (served, files): (Vec<ServedObject>, BTreeMap<String, String>),
        losers: Vec<InvalidFile>,
    ) -> u64 {
        let mut place = PlaceReport {
            objects: served,
            ..PlaceReport::default()
        };
        // semaphore `waitingFor`: the `flags` block is named, first, while its first look runs, once another place has
        // reported and until the start bound cuts its read
        let reported = slots
            .order
            .iter()
            .zip(&slots.outs)
            .any(|((key, _), out)| matches!(key, LaneKey::Source(_)) && out.is_some());
        let block_named = reported && slots.cut.is_none() && !self.status.ended_at_bound();
        let mut places: Vec<_> = slots
            .order
            .iter()
            .zip(&slots.outs)
            .map(|((key, _), out)| {
                let answered = match key {
                    LaneKey::Source(_) => out.is_some(),
                    LaneKey::Default(_) => !(block_named && holds_start(key, out.as_ref())),
                };
                (key, answered)
            })
            .collect();
        places.sort_by_key(|(key, _)| matches!(key, LaneKey::Source(_)));
        place.waiting_for = waiting_for(places.into_iter());
        place.restored_unconfirmed = slots.ghosts.len();
        place.start_claim_moves = slots.claim_moves;
        let silent: Vec<(String, usize)> = slots
            .outs
            .iter()
            .flatten()
            .filter_map(|out| out.report.start_cut.as_ref())
            .flatten()
            .cloned()
            .collect();
        place.start_cut = Some(silent).filter(|silent| !silent.is_empty());
        for out in slots.outs.iter().flatten() {
            let states = out.report.states;
            place.states.kept = place.states.kept.saturating_add(states.kept);
            place.states.stale = place.states.stale.saturating_add(states.stale);
            place.states.missing = place.states.missing.saturating_add(states.missing);
            place.states.invalid = place.states.invalid.saturating_add(states.invalid);
            place.invalid.extend(out.report.invalid.iter().cloned());
            place
                .incomplete
                .extend(out.report.incomplete.iter().cloned());
            let entries = out.report.incomplete_entries.iter().cloned();
            place.incomplete_entries.extend(entries);
            place.cut_told |= out.report.cut_told;
            let unread = out.report.unread_connections.iter().cloned();
            place.unread_connections.extend(unread);
        }
        // semaphore `Source.Stats`: the error of the lane that failed last, the later one of equal times
        let places = slots.order.iter().zip(&slots.outs);
        place.latest_trouble = places
            .filter_map(|((key, _), out)| {
                let trouble = trouble_of(&out.as_ref()?.report)?;
                let source = slots.sources.get(&source_name(key));
                Some((source.and_then(|source| source.last_error_at), trouble))
            })
            .max_by_key(|(at, _)| *at)
            .map(|(_, trouble)| trouble);
        // semaphore `Consumer.apply`: the files are in the order of their names, and the first ones are listed
        // semaphore: a file is one flag set file, whatever number of places hold it; one that lost a claim and has a
        // problem of its own keeps that report (the sort is stable, the losers come last)
        // semaphore `pick`: a flag set file that lost a claim is told once, its files are not
        let lost: HashSet<&str> = losers.iter().map(|file| file.file.as_str()).collect();
        place.invalid.retain(|told| {
            let set_file = told.set_file.as_deref();
            set_file.is_none_or(|set_file| !lost.contains(set_file))
        });
        drop(lost);
        place.invalid.extend(losers);
        place.invalid.sort_by(|a, b| a.file.cmp(&b.file));
        place.invalid.dedup_by(|a, b| a.file == b.file);
        place.invalid_count = place.invalid.len();
        place.invalid.truncate(MAX_PROBLEMS);
        let now = self.now();
        let mut report = slots.counter.serve(snapshot, place, now);
        report.set_files = files;
        // a place that a reload removed leaves: the series stay as many as the configured places
        report.sources = slots
            .order
            .iter()
            .map(|(key, _)| {
                let name = source_name(key);
                let held = slots.sources.get(&name).cloned();
                held.unwrap_or_else(|| SourceReport {
                    source: name,
                    ..SourceReport::default()
                })
            })
            .collect();
        report.unknown = Loader::sum_unknown(&Self::unknown_objects(slots));
        let generation = report.tally.generation;
        self.status.publish_report(report);
        generation
    }

    /// One report over the flag sets that are merged: a flag set whose name an earlier place took is not counted, and
    /// an object that two flag sets name counts once.
    pub(super) fn unknown_objects(slots: &Slots) -> BTreeMap<&str, &UnknownFields> {
        let mut names: BTreeSet<&str> = BTreeSet::new();
        // what is held is served, so its fields are still there
        slots
            .outs
            .iter()
            .flatten()
            .flat_map(|out| &out.entries)
            .chain(slots.held.iter().flatten().map(|(entry, _)| entry))
            .filter(|entry| names.insert(entry.name.as_str()))
            .flat_map(|entry| &entry.unknown)
            .map(|object| (object.name(), object))
            .collect()
    }

    pub(super) fn tell_unknown(slots: &mut Slots) {
        let mut told = std::mem::take(&mut slots.told_unknown);
        Loader::tell_unknown(&Self::unknown_objects(slots), &mut told);
        slots.told_unknown = told;
    }

    /// semaphore `trackClaims`: count the claims that another file serves than at the merge before, and give them.
    pub(super) fn track_claims(slots: &mut Slots, claimed: BTreeMap<Claim, Holder>) -> Vec<Move> {
        let moved: Vec<_> = claimed
            .iter()
            .filter_map(|(claim, holder)| {
                let was = slots.claimed.get(claim)?;
                (was.file != holder.file).then(|| Move {
                    claim: claim.kind(),
                    holder: holder.clone(),
                    from: was.file.clone(),
                })
            })
            .collect();
        slots.claim_moves = slots
            .claim_moves
            .saturating_add(u64::try_from(moved.len()).unwrap_or(u64::MAX));
        slots.claimed = claimed;
        moved
    }

    /// The snapshot the answers make, the place of each flag set and whether nothing is served by a complete read,
    /// and the flag sets that lost a claim.
    pub(super) fn merge(slots: &Slots, previous: &Snapshot, open: bool) -> Merged {
        let placed = slots
            .outs
            .iter()
            .zip(&slots.held)
            .zip(&slots.order)
            .flat_map(|((slot, held), (_, place))| {
                let answered = slot.iter().flat_map(|out| {
                    out.entries
                        .iter()
                        .map(|entry| (&**entry, out.modified.get(&entry.name).copied()))
                });
                let listed: HashSet<&str> = slot
                    .iter()
                    .filter(|_| !held.is_empty())
                    .flat_map(|out| out.entries.iter().map(|entry| entry.name.as_str()))
                    .collect();
                let standing = held
                    .iter()
                    .filter(move |(entry, _)| !listed.contains(entry.name.as_str()))
                    .map(|(entry, date)| (&**entry, *date));
                answered
                    .chain(standing)
                    .map(move |(entry, date)| (entry, (date, *place)))
            });
        let unconfirmed = slots.ghosts.iter().filter_map(|ghost| {
            let place = slots.order.iter().find_map(|(key, place)| match key {
                LaneKey::Source(source) => {
                    (source.connection == ghost.connection).then_some(*place)
                }
                LaneKey::Default(_) => None,
            })?;
            Some((&ghost.entry, (ghost.modified, place)))
        });
        let (kept, lost, losers) = resolve(placed, unconfirmed, |(_, place)| *place);
        // a restored flag set holds no claim of a file (semaphore: `ghost`); after the first pull nothing is tracked
        let claimed = if open {
            holders(kept.iter().map(|(entry, _)| *entry).filter(|entry| {
                !slots
                    .ghosts
                    .iter()
                    .any(|ghost| std::ptr::eq(&raw const ghost.entry, *entry))
            }))
        } else {
            BTreeMap::new()
        };
        let mut served = Vec::new();
        let mut files: BTreeMap<String, String> = BTreeMap::new();
        let mut states: Vec<&FlagSetState> = Vec::new();
        let mut modified = BTreeMap::new();
        let mut where_is: BTreeMap<String, usize> = BTreeMap::new();
        let mut stood = Vec::new();
        let mut public: Vec<(String, String)> = Vec::new();
        for (entry, (date, place)) in kept {
            stood.extend(entry.unkept.as_ref().map(|unkept| (place, unkept.token)));
            where_is.insert(entry.name.clone(), place);
            served.extend(entry.objects.iter().cloned());
            let Some(state) = &entry.state else {
                continue;
            };
            if let Some((connection, key)) = &entry.file {
                files.insert(entry.name.clone(), format!("{connection}/{key}"));
            }
            if let Some(date) = date {
                modified.insert(entry.name.clone(), date);
            }
            if state.api_keys.is_empty() {
                public.push((public_file(slots, entry, place), entry.name.clone()));
            }
            states.push(state);
        }
        public.sort();
        // semaphore, `Readiness.state`: only a source that cannot be listed is degraded before it is empty
        // a place that the request limit cut is listed: one that was never read holds the readiness by itself
        let unread = slots.outs.iter().any(|slot| {
            slot.as_ref()
                .is_none_or(|out| out.listing == Listing::Failed)
        });
        let empty = states.is_empty() && !unread;
        (
            (previous.follow(states.into_iter(), modified), empty),
            where_is,
            ((lost, losers), (served, files), public),
            (stood, claimed),
        )
    }
}
