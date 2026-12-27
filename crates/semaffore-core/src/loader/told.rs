//! What the log was told, so that it is not told again on every pass.

use std::collections::{BTreeMap, BTreeSet, HashMap};

use super::ListingFailure;
use super::problems::Telling;

/// A never-read place as told: place, code and reason.
pub(super) type UnreadPlace = (String, &'static str, String);

/// A segment that a flag names and no document defines: (flag, segment).
type Undefined = (String, String);

#[derive(Default)]
pub(super) struct Told {
    /// The undefined segments that a warning was logged for, by flag set.
    undefined: BTreeMap<String, BTreeSet<Undefined>>,
    /// The flag sets that were last told to have rejected definitions, with how many.
    rejected: BTreeMap<String, usize>,
    /// Flag set and connection that an error was logged for.
    unusable: BTreeSet<(String, String)>,
    /// The version each flag set was last told to be loaded with.
    loaded: HashMap<String, String>,
    /// The problems that were told (boxed: the loader is held by value in the futures of its callers).
    pub(super) problems: Box<Telling>,
    /// The listings that failed, as last told.
    listing: Vec<ListingFailure>,
    /// The never-read places whose flag set files could not be read, as last told: place, code and reason.
    unread_places: Vec<UnreadPlace>,
}

impl Told {
    /// Keep the listings that failed now; true when they are not the ones told last.
    pub(super) fn listing_changed(&mut self, now: &[ListingFailure]) -> bool {
        let changed = self.listing != now;
        if changed {
            now.clone_into(&mut self.listing);
        }
        changed
    }

    /// The places of `now` to tell of: all of them when they are not the ones told last, else none. They are kept.
    pub(super) fn unread_places_changed(&mut self, now: Vec<UnreadPlace>) -> &[UnreadPlace] {
        if self.unread_places == now {
            return &[];
        }
        self.unread_places = now;
        &self.unread_places
    }

    /// `set` was told to be loaded with `version`.
    pub(super) fn note_loaded(&mut self, set: &str, version: &str) {
        self.loaded.insert(set.to_owned(), version.to_owned());
    }

    /// Whether `set` was told to be loaded with exactly `version`.
    pub(super) fn has_loaded(&self, set: &str, version: &str) -> bool {
        self.loaded.get(set).is_some_and(|told| told == version)
    }

    /// The versions of the flag sets that are not named now are forgotten: by the live names only, unlike
    /// [`Told::retain`].
    pub(super) fn retain_loaded(&mut self, live: impl Fn(&str) -> bool) {
        self.loaded.retain(|set, _| live(set));
    }

    /// What is kept of the flag sets that left is forgotten.
    pub(super) fn retain(&mut self, mut stays: impl FnMut(&str) -> bool) {
        self.undefined.retain(|set, _| stays(set));
        self.rejected.retain(|set, _| stays(set));
        self.unusable.retain(|(set, _)| stays(set));
    }

    /// Keep what the build of `set` found, and give what was not told before. Only what this build found is kept, so a
    /// problem that was fixed is told again when it comes back.
    pub(super) fn found_undefined(
        &mut self,
        set: &str,
        found: BTreeSet<Undefined>,
    ) -> Vec<Undefined> {
        let before = self.undefined.remove(set).unwrap_or_default();
        let new = found.difference(&before).cloned().collect();
        if !found.is_empty() {
            self.undefined.insert(set.to_owned(), found);
        }
        new
    }

    /// The number of definitions of `set` that are rejected now.
    pub(super) fn rejected(&mut self, set: &str, count: usize) {
        if count > 0 {
            self.rejected.insert(set.to_owned(), count);
        } else {
            self.rejected.remove(set);
        }
    }

    /// True the first time that `set` is told to need `connection`, which the relay cannot use.
    pub(super) fn unusable(&mut self, set: &str, connection: &str) -> bool {
        self.unusable
            .insert((set.to_owned(), connection.to_owned()))
    }

    /// `set` is served: a connection that it cannot use later is told again.
    pub(super) fn usable(&mut self, set: &str) {
        self.unusable.retain(|(of, _)| of != set);
    }

    pub(super) const fn all_undefined(&self) -> &BTreeMap<String, BTreeSet<Undefined>> {
        &self.undefined
    }

    pub(super) const fn all_rejected(&self) -> &BTreeMap<String, usize> {
        &self.rejected
    }
}
