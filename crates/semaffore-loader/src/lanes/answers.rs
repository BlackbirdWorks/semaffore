//! What [`Gather`] does with the answer of a lane.

use super::start::start_places;
use super::{
    Coverage, Gather, LaneEntry, LaneKey, LaneOut, Listing, Missed, Named, RestoredLane, Slots,
    Stood, by_name_and_file, drop_superseded, error_of, go_back, hand_on, hold_for_restarted,
    keep_block_cut, keys_of, keys_to_keep, positions_by_name, served_of, source_name, staying,
    tell_public, waiting_for,
};
use crate::loader::ToldUnknown;
use crate::refresh::PlaceMap;
use semaffore_core::Counter;
use semaffore_core::DefaultSet;
use semaffore_core::InProcess;
use semaffore_core::LoadReport;
use semaffore_core::PlaceReport;
use semaffore_core::Registry;
use semaffore_core::SourceReport;
use semaffore_core::Status;
use semaffore_core::set_id;
use semaffore_eval::Clock;
use std::collections::BTreeMap;
use std::collections::BTreeSet;
use std::collections::HashSet;
use std::sync::Arc;
use std::sync::Mutex;
use std::sync::PoisonError;
use tokio::sync::Notify;

impl Gather {
    /// A gather for lanes that look at `order` (the order of the merge, each with its place index).
    #[must_use]
    pub fn new(
        registry: Arc<Registry>,
        status: Arc<Status>,
        place_map: Option<Arc<PlaceMap>>,
        order: Vec<(LaneKey, usize)>,
    ) -> Self {
        let outs = order.iter().map(|_| None).collect();
        let held = order.iter().map(|_| Vec::new()).collect();
        // `/info` names the places the start waits for before any of them has answered
        status.publish_report(LoadReport {
            place: PlaceReport {
                waiting_for: waiting_for(
                    order
                        .iter()
                        .filter(|(key, _)| matches!(key, LaneKey::Source(_)))
                        .map(|(key, _)| (key, false)),
                ),
                ..PlaceReport::default()
            },
            ..LoadReport::default()
        });
        let gather = Self {
            registry,
            status,
            place_map,
            clock: None,
            in_process: None,
            inner: Mutex::new(Slots {
                order,
                outs,
                held,
                restarted: Vec::new(),
                readers: None,
                ghosts: Vec::new(),
                cached: BTreeSet::new(),
                cut: None,
                counter: Counter::default(),
                sources: BTreeMap::new(),
                told_unknown: ToldUnknown::new(),
                told_lost: BTreeSet::new(),
                told_public: None,
                told_restored: BTreeSet::new(),
                stood: Vec::new(),
                forfeited: Vec::new(),
                lost_files: Arc::default(),
                notices: BTreeMap::new(),
                claimed: BTreeMap::new(),
                claim_moves: 0,
            }),
        };
        let slots = gather.inner.lock().unwrap_or_else(PoisonError::into_inner);
        gather.status.publish_start_places(start_places(&slots));
        drop(slots);
        gather
    }

    /// Told when the lane of `place` has a build to keep.
    pub(crate) fn notice(&self, place: usize) -> Arc<Notify> {
        let mut slots = self.inner.lock().unwrap_or_else(PoisonError::into_inner);
        let notice = Arc::clone(slots.notices.entry(place).or_default());
        drop(slots);
        notice
    }

    /// The flag set files that are not served because they lost a claim (see [`Slots::lost_files`]).
    pub(crate) fn lost_labels(&self) -> Arc<BTreeSet<String>> {
        let slots = self.inner.lock().unwrap_or_else(PoisonError::into_inner);
        Arc::clone(&slots.lost_files)
    }

    /// The builds of the lane of `place` that a merge served since the last call.
    pub(crate) fn take_stood(&self, place: usize) -> Vec<u64> {
        let mut slots = self.inner.lock().unwrap_or_else(PoisonError::into_inner);
        let mut taken = Vec::new();
        slots.stood.retain(|stood| {
            if stood.place == place {
                taken.push(stood.token);
            }
            stood.place != place
        });
        drop(slots);
        taken
    }

    /// Take from `out`, the answer of the lane at `index`, the carried content that a merge refused and that the lane
    /// has not forgotten yet. True when something was taken.
    pub(super) fn keep_refused(slots: &Slots, index: usize, out: &mut LaneOut) -> bool {
        let Some((_, place)) = slots.order.get(index) else {
            return false;
        };
        let refused: HashSet<_> = slots
            .forfeited
            .iter()
            .filter(|(of, _)| of == place)
            .map(|(_, (name, file))| (name.as_str(), file.as_ref()))
            .collect();
        let mut taken = false;
        for entry in &mut out.entries {
            if entry.any_carried() && refused.contains(&(entry.name.as_str(), entry.file.as_ref()))
            {
                Arc::make_mut(entry).forfeit();
                taken = true;
            }
        }
        taken
    }

    /// The entries of the lane of `place` whose carried content a merge refused since the last call.
    pub(crate) fn take_forfeited(&self, place: usize) -> Vec<Named> {
        let mut slots = self.inner.lock().unwrap_or_else(PoisonError::into_inner);
        let mut taken = Vec::new();
        slots.forfeited.retain(|(of, named)| {
            if *of == place {
                taken.push(named.clone());
            }
            *of != place
        });
        drop(slots);
        taken
    }

    /// Put back into `out`, the answer of the lane at `index`, the builds that the merge served while the lane was in
    /// this pass: the lane did not know, so what it says stands for them is older than what was served. True when
    /// something was put back.
    pub(super) fn keep_served(slots: &Slots, index: usize, out: &mut LaneOut) -> bool {
        let (Some((_, place)), Some(Some(before))) =
            (slots.order.get(index), slots.outs.get(index))
        else {
            return false;
        };
        let mut put_back = false;
        let mut stood = slots
            .stood
            .iter()
            .filter(|stood| stood.place == *place)
            .peekable();
        if stood.peek().is_none() {
            return false;
        }
        // by name and file, so that many builds that stood do not cost a scan of both answers each: two files may
        // define one name, and only one of them is served
        let served_by = by_name_and_file(&before.entries);
        let places = positions_by_name(&out.entries);
        for Stood { name, file, .. } in stood {
            let Some(&served) = served_by.get(&(name.as_str(), file.as_ref())) else {
                continue;
            };
            // another file is another claim
            let found = places.get(name).into_iter().flatten().copied().find(|at| {
                out.entries
                    .get(*at)
                    .is_some_and(|entry| entry.file == served.file && !entry.refused)
            });
            let Some(entry) = found.and_then(|at| out.entries.get_mut(at)) else {
                continue;
            };
            let Some(keys) = keys_to_keep(entry, served) else {
                continue;
            };
            // semaphore `onSet`, then `choose`: a new build that read every file stands, as does one under other keys.
            // One that could not goes back to what is served: it was made without it, and a file that it could not
            // read stands in with that, so the next pass builds from there
            let other = keys != keys_of(served);
            if entry.unkept.as_ref().is_some_and(|new| new.whole || other) {
                put_back |= hand_on(served, before.modified.get(name).copied(), entry, &keys);
                continue;
            }
            go_back(served, entry, &keys);
            match before.modified.get(name) {
                Some(date) => out.modified.insert(name.clone(), *date),
                None => out.modified.remove(name),
            };
            put_back = true;
        }
        put_back
    }

    /// The same gather for a relay whose flag sets are also read by in-process providers, as `in_process` says.
    #[must_use]
    pub fn with_in_process(mut self, in_process: Option<Arc<InProcess>>) -> Self {
        self.in_process = in_process;
        self
    }

    /// The same gather with the clock that dates what `/info` reports; without one it reports no times.
    #[must_use]
    pub fn with_clock(mut self, clock: Option<Arc<dyn Clock + Send + Sync>>) -> Self {
        self.clock = clock;
        self
    }

    /// Take the answer of one lane, merge every answer so far, store the snapshot and tell the readiness. The answer of
    /// a lane that is not a place any more is dropped.
    /// Gives back the answer as it was merged when that is not the answer the lane sent.
    pub fn publish(&self, key: &LaneKey, out: LaneOut) -> Option<LaneOut> {
        self.take_answer(key, out, true)
    }

    /// [`Gather::publish`] for the answer that stands for a pass that panicked or was abandoned: such a pass offered
    /// nothing, so the `flags` block claims no key with it (semaphore `assignClaims` takes the claims of what a pass
    /// offered).
    pub(crate) fn publish_failed(&self, key: &LaneKey, out: LaneOut) -> Option<LaneOut> {
        self.take_answer(key, out, false)
    }

    pub(super) fn take_answer(
        &self,
        key: &LaneKey,
        mut out: LaneOut,
        offers: bool,
    ) -> Option<LaneOut> {
        let mut slots = self.inner.lock().unwrap_or_else(PoisonError::into_inner);
        let index = slots.order.iter().position(|(known, _)| known == key)?;
        let built =
            matches!(key, LaneKey::Default(_)) && out.coverage == Coverage::All && out.built();
        let put_back = Self::keep_served(&slots, index, &mut out);
        // a pass that was under way when a merge refused carried content made its answer with it
        let refused = Self::keep_refused(&slots, index, &mut out);
        let answer = (put_back || refused).then(|| out.clone());
        // a pass that panicked or ran past its bound before the place ever answered says nothing: what was restored
        // for the place stays served, and so stays in the cache directory
        if out.unread
            && out.listing == Listing::Failed
            && out.entries.is_empty()
            && let Some(Some(before)) = slots.outs.get(index)
        {
            out.entries.clone_from(&before.entries);
            out.modified.clone_from(&before.modified);
        }
        // a failed pass offers the old answer, which says nothing of what the new lane knows: the hold waits
        if offers {
            hold_for_restarted(&mut slots, key, index, &out);
        }
        if let Some(held) = slots.held.get_mut(index).filter(|held| !held.is_empty()) {
            drop_superseded(held, &out);
        }
        // judged by what the pass itself read: a block that stays cut because an entry is still not listed is not
        // a failed pass, one that could not read a connection is (semaphore `troubleOf` holds places and connections)
        let complete = (!out.incomplete || out.missed == Missed::Entries)
            && !out.unread
            && out.report.unread_connections.is_empty();
        if matches!(key, LaneKey::Default(_)) {
            keep_block_cut(&mut slots, &mut out);
        }
        let now = self.now();
        Self::count_pass(&mut slots, key, &out.report, complete, now);
        if matches!(key, LaneKey::Default(_)) {
            // the first build from a full read of the block ends the wait; until then what stands in, and what a pass
            // built from a part of the block, keeps its readers
            if built {
                slots.readers = None;
            } else if let Some(readers) = &slots.readers
                && let LaneKey::Default(block) = &key
            {
                let offered = offers.then_some(block.api_keys.as_slice());
                out.rekey_served(readers, offered);
            }
        }
        let started = out.report.started;
        if let Some(slot) = slots.outs.get_mut(index) {
            *slot = Some(out);
        }
        Self::confirm(&mut slots);
        self.store(&mut slots, started);
        drop(slots);
        answer
    }

    /// Count the pass of the place `key`, over all places and of its own.
    pub(super) fn count_pass(
        slots: &mut Slots,
        key: &LaneKey,
        report: &PlaceReport,
        complete: bool,
        now: Option<jiff::Timestamp>,
    ) {
        // semaphore counts a pass that the start bound cut as a pass, and as a failed one too when a connection gave
        // no answer or a place was not listed. An entry of the `flags` block is no such place
        let (first, second) = report
            .start_cut
            .as_ref()
            .map_or((complete, None), |silent| {
                let unlisted_place =
                    !report.incomplete.is_empty() && !matches!(key, LaneKey::Default(_));
                let failed =
                    !silent.is_empty() || !report.unread_connections.is_empty() || unlisted_place;
                (true, failed.then_some(false))
            });
        for ended in [Some(first), second].into_iter().flatten() {
            slots.counter.pass(ended, now);
        }
        // one result for the source: good only when it read all of its source
        let name = source_name(key);
        let source = slots
            .sources
            .entry(name.clone())
            .or_insert_with(|| SourceReport {
                source: name,
                ..SourceReport::default()
            });
        if complete && report.start_cut.is_none() {
            source.passes = source.passes.saturating_add(1);
            source.last_pass = now;
        } else {
            source.failures = source.failures.saturating_add(1);
            source.last_error_at = now;
            source.last_error = Some(error_of(report));
        }
    }

    /// The start bound is over and the `flags` block has not answered (semaphore `Consumer.expire`): its read counts
    /// as cut. A restored copy says what the block held and stays served: no pass ended, so nothing is taken as gone.
    pub(crate) fn cut_at_bound(&self) {
        let mut slots = self.inner.lock().unwrap_or_else(PoisonError::into_inner);
        // a pass that was merging when the bound fell has told the readiness without it: said again under the merge lock
        if slots
            .outs
            .iter()
            .any(|slot| slot.as_ref().is_none_or(|out| out.unread))
        {
            self.status.degraded_at_bound();
        }
        let places = start_places(&slots);
        let Some(read) = places.block_waiting.filter(|_| places.block_restored == 0) else {
            return;
        };
        slots.cut = Some(read);
        self.status.publish_start_places(start_places(&slots));
        // no pass ended and nothing is announced: the snapshot and `/info` alone change
        self.serve(&mut slots, None, None, |_, _, _| {});
        drop(slots);
    }

    /// Drop the restored flag sets that a place has found again, and the ones that no place of their connection can
    /// still hold: every one of them has listed its flag set files.
    pub(super) fn confirm(slots: &mut Slots) {
        let Slots {
            order,
            outs,
            ghosts,
            ..
        } = slots;
        let found: BTreeSet<String> = outs
            .iter()
            .flatten()
            .flat_map(|out| &out.entries)
            .filter_map(|entry| entry.file.as_ref())
            .chain(outs.iter().flatten().flat_map(|out| &out.skipped))
            .map(|(connection, key)| set_id(Some((connection, key))))
            .collect();
        ghosts.retain(|ghost| {
            !found.contains(&ghost.id)
                && order
                    .iter()
                    .zip(outs.iter())
                    .any(|((key, _), out)| match key {
                        LaneKey::Source(source) => {
                            source.connection == ghost.connection
                                && out
                                    .as_ref()
                                    .is_none_or(|out| out.listing == Listing::Failed)
                        }
                        LaneKey::Default(_) => false,
                    })
        });
    }

    /// The restored answer of a place before its lane looked: served at once, the readiness is not told.
    pub fn seed(&self, key: &LaneKey, restored: RestoredLane) {
        // nothing restored is not an answer: publishing it would count a generation that semaphore does not
        if restored.out.is_none() && restored.ghosts.is_empty() {
            return;
        }
        let mut slots = self.inner.lock().unwrap_or_else(PoisonError::into_inner);
        let Some(index) = slots.order.iter().position(|(known, _)| known == key) else {
            return;
        };
        if let Some(out) = restored.out {
            // the bound fell while the copy was being made ready: the block is no longer one that holds nothing
            if matches!(key, LaneKey::Default(_)) && !out.entries.is_empty() {
                slots.cut = None;
            }
            if let Some(slot) = slots.outs.get_mut(index) {
                *slot = Some(out);
            }
        }
        for ghost in restored.ghosts {
            slots.cached.insert(ghost.connection.clone());
            if let Err(at) = slots.ghosts.binary_search_by(|g| g.id.cmp(&ghost.id)) {
                slots.ghosts.insert(at, ghost);
            }
        }
        self.status.publish_start_places(start_places(&slots));
        // a restored copy is served at once, and the first pass may take it away: its public sets are named now
        self.serve(&mut slots, None, None, |slots, _, mut public| {
            public.retain(|(_, name)| slots.told_restored.insert(name.clone()));
            tell_public(public);
        });
        drop(slots);
    }

    /// What a removed place served that the place `key` is to cover.
    pub(crate) fn held_for(&self, key: &LaneKey) -> Vec<(Arc<LaneEntry>, Option<jiff::Timestamp>)> {
        let slots = self.inner.lock().unwrap_or_else(PoisonError::into_inner);
        let index = slots.order.iter().position(|(known, _)| known == key);
        let held = index
            .and_then(|index| slots.held.get(index).cloned())
            .unwrap_or_default();
        drop(slots);
        held
    }

    /// The lane of the place `key` was started again: it knows no flag set file that it has not read, so what is served
    /// of the place is held until it reads the file or finds it gone ([`hold_for_restarted`]).
    pub(crate) fn lane_restarted(&self, key: &LaneKey) {
        let mut slots = self.inner.lock().unwrap_or_else(PoisonError::into_inner);
        if !slots.restarted.contains(key) {
            slots.restarted.push(key.clone());
        }
        drop(slots);
    }

    /// The flag set files ([`set_id`]) of the restored flag sets that no place has confirmed yet.
    pub(crate) fn unconfirmed(&self) -> BTreeSet<String> {
        let slots = self.inner.lock().unwrap_or_else(PoisonError::into_inner);
        slots.ghosts.iter().map(|ghost| ghost.id.clone()).collect()
    }

    /// What the merge serves of the place `key`, for a lane that takes the place over.
    pub(crate) fn served_by(
        &self,
        key: &LaneKey,
    ) -> Vec<(Arc<LaneEntry>, Option<jiff::Timestamp>)> {
        let mut held = self.held_for(key);
        held.extend(served_of(self.answer_of(key)));
        held
    }

    /// The answer the merge holds for the place `key`: what was taken from its lane, under the API keys in force now.
    /// An answer that was dropped is not in it.
    pub(crate) fn answer_of(&self, key: &LaneKey) -> Option<LaneOut> {
        let slots = self.inner.lock().unwrap_or_else(PoisonError::into_inner);
        let index = slots.order.iter().position(|(known, _)| known == key);
        let answer = index.and_then(|index| slots.outs.get(index).cloned().flatten());
        drop(slots);
        answer
    }

    /// The flag set `default` as a reload defines it, none when its answer is to go: the file has no `flags` block any
    /// more, or one that removes every key.
    ///
    /// A removed key is refused at once, also while a store hangs; an added one waits for the next pass (see
    /// [`staying`]). When the
    /// reload changes `flags.sources` or `flags.segments` too, what is held was read from the old files: only the keys
    /// that reached it before keep reaching it, until a pass of the new block that read all of it
    /// ([`LaneOut::coverage`]) builds. False when no key is left for it: the answer is dropped, and the caller starts a lane that holds nothing, as for a block that loses every key.
    ///
    /// An answer that a pass made for the definition before this one is dropped by [`Gather::publish`], so it cannot
    /// bring the key back. Without a place of the flag set `default` nothing changes: [`Gather::reshape`] adds one.
    pub(crate) fn redefine(&self, default: Option<&DefaultSet>) -> bool {
        let mut guard = self.inner.lock().unwrap_or_else(PoisonError::into_inner);
        let slots = &mut *guard;
        let Some((index, (key, _))) = slots
            .order
            .iter_mut()
            .enumerate()
            .find(|(_, (key, _))| matches!(key, LaneKey::Default(_)))
        else {
            return true;
        };
        let readers = match (&*key, default) {
            // a block without keys is public: nothing waits
            (LaneKey::Default(before), Some(after)) if !after.api_keys.is_empty() => {
                let moved = before.definition_id() != after.definition_id();
                let readers = slots.readers.take();
                let readers = readers.or_else(|| moved.then(|| before.api_keys.clone()));
                readers.map(|mut readers| {
                    readers.retain(|key| after.api_keys.contains(key));
                    readers
                })
            }
            _ => None,
        };
        if let (LaneKey::Default(before), Some(after)) = (&*key, default)
            && before.definition_id() != after.definition_id()
        {
            slots.cut = None;
        }
        let kept = default.filter(|_| readers.as_ref().is_none_or(|readers| !readers.is_empty()));
        slots.readers = kept.and(readers);
        if let Some(default) = kept {
            *key = LaneKey::Default(default.clone());
        }
        if let Some(slot) = slots.outs.get_mut(index) {
            match (kept, slot.as_mut()) {
                (Some(default), Some(out)) => {
                    let keys = slots.readers.as_ref().unwrap_or(&default.api_keys);
                    for entry in &mut out.entries {
                        let served = entry.state.is_some();
                        let held = served.then(|| staying(keys_of(entry), keys));
                        let entry = Arc::make_mut(entry);
                        entry.rekey(held.as_deref().unwrap_or(&default.api_keys));
                        // what the last pass claimed stays claimed until the next one; a new key waits for that one
                        if served {
                            entry.claim.retain(|key| default.api_keys.contains(key));
                        }
                    }
                }
                (Some(_), None) => {}
                // no key is left for what is held: it goes, and the block has not answered. A removed block's place
                // goes with the reshape that follows
                (None, _) => *slot = None,
            }
        }
        self.store(slots, None);
        drop(guard);
        kept.is_some()
    }

    /// A reload took the `flags` block away: its place and what it answered go in one merge (semaphore
    /// `laneSet.follow`), so no look at the readiness finds a place without an answer between the two.
    pub(crate) fn remove_block(&self) {
        let mut slots = self.inner.lock().unwrap_or_else(PoisonError::into_inner);
        let Some(index) = slots
            .order
            .iter()
            .position(|(key, _)| matches!(key, LaneKey::Default(_)))
        else {
            return;
        };
        slots.order.remove(index);
        slots.outs.remove(index);
        slots.held.remove(index);
        slots.cut = None;
        slots.readers = None;
        self.store(&mut slots, None);
        drop(slots);
    }
}
