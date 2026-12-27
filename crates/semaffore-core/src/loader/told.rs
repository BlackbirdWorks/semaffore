//! What the log was told of each flag set, so that it is not told again on every pass.

use std::collections::{BTreeMap, BTreeSet};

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
}

impl Told {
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
