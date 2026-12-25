//! What the loader keeps of the flag sets: one [`Served`] entry for each flag set file.

use std::collections::BTreeMap;
use std::collections::BTreeSet;
use std::collections::HashMap;

use super::EntryLists;
use super::FileCopy;
use super::Good;
use super::ObjectId;
use super::Provider;
use crate::report::ServedObject;
use crate::state::FlagSetState;

/// The flag set file of an entry, none for the flag set `default` and for a restored copy that no listing has claimed.
pub(super) type FileKey = Option<ObjectId>;

/// What the loader keeps of one flag set file (semaphore: `unit.good` and `lastGood`, both by file).
#[derive(Default)]
pub(super) struct Served {
    /// The place that the served state came from: a state is held only for the definition of its own place.
    pub(super) place: Option<usize>,
    /// The last state that was served from files that read.
    pub(super) state: Option<FlagSetState>,
    /// The flag files that the served state was built from.
    pub(super) files: BTreeSet<ObjectId>,
    /// The files what was served last was built from, as `/info` lists them.
    pub(super) objects: Option<Vec<ServedObject>>,
    /// The content that was served last; a build that is not served adds nothing here.
    pub(super) good: Option<Good>,
    /// When the flag set last changed, for `/info`.
    pub(super) modified: Option<jiff::Timestamp>,
    /// The segments with the versions of the files they were built from.
    pub(super) segments: Option<Provider>,
    /// The segments files used at the last complete listing: they stay known while a listing fails.
    pub(super) segment_ids: Option<BTreeSet<ObjectId>>,
    /// What each entry listed last time, with the entry (connection, key, prefix) it was listed for: a listing of
    /// another entry is not a stand-in when the listing of this one fails.
    pub(super) listed: EntryLists,
    /// Taken over from a removed place and not built cleanly here yet: the last good content of its files.
    pub(super) taken: Option<Vec<FileCopy>>,
}

impl Served {
    /// Is anything here read, or served, under API keys?
    pub(super) fn keyed(&self) -> bool {
        let taken = self.taken.iter().flatten();
        self.state
            .as_ref()
            .is_some_and(|state| !state.api_keys.is_empty())
            || self.good.as_ref().is_some_and(Good::keyed)
            || self.segments.as_ref().is_some_and(|p| p.keyed)
            || { taken }.any(|copy| copy.content.keyed())
    }
}

/// The entries of the files that use one name.
#[derive(Default)]
struct Named {
    /// The file whose entry stands for the name: the one that was served last (semaphore `choose`: what is served of a
    /// name is what the file that has it served; the others keep their own).
    holder: FileKey,
    files: BTreeMap<FileKey, Served>,
}

/// The entries of all flag sets, by name and file.
#[derive(Default)]
pub(super) struct Sets(HashMap<String, Named>);

impl Sets {
    /// The entry that stands for the name, with its file.
    pub(super) fn get(&self, name: &str) -> Option<(&FileKey, &Served)> {
        let named = self.0.get(name)?;
        named.files.get_key_value(&named.holder)
    }

    pub(super) fn held(&self, name: &str) -> Option<&Served> {
        self.get(name).map(|(_, entry)| entry)
    }

    pub(super) fn held_mut(&mut self, name: &str) -> Option<&mut Served> {
        let named = self.0.get_mut(name)?;
        named.files.get_mut(&named.holder)
    }

    /// The served state of the name.
    pub(super) fn state(&self, name: &str) -> Option<&FlagSetState> {
        self.held(name)?.state.as_ref()
    }

    pub(super) fn good(&self, name: &str) -> Option<&Good> {
        self.held(name)?.good.as_ref()
    }

    pub(super) fn segments(&self, name: &str) -> Option<&Provider> {
        self.held(name)?.segments.as_ref()
    }

    /// The entry that a definition of `file` reads, with the file it came from: its own, or the restored copy that no
    /// listing has claimed for a file while it has nothing served of its own.
    pub(super) fn of(&self, name: &str, file: &FileKey) -> Option<(&FileKey, &Served)> {
        let named = self.0.get(name)?;
        let own = named.files.get_key_value(file);
        if own.is_some_and(|(_, entry)| entry.place.is_some()) || named.holder.is_some() {
            return own;
        }
        named.files.get_key_value(&named.holder)
    }

    pub(super) fn of_mut(&mut self, name: &str, file: &FileKey) -> Option<&mut Served> {
        let from = self.of(name, file)?.0.clone();
        self.0.get_mut(name)?.files.get_mut(&from)
    }

    /// The entry of `file`, to keep something in that is not served.
    pub(super) fn entry(&mut self, name: &str, file: &FileKey) -> &mut Served {
        let named = self.0.entry(name.to_owned()).or_insert_with(|| Named {
            holder: file.clone(),
            files: BTreeMap::new(),
        });
        named.files.entry(file.clone()).or_default()
    }

    /// The entry of `file`, which stands for the name from now on. A restored copy that no listing had claimed
    /// becomes the file's, or is dropped when the file has an entry of its own.
    pub(super) fn hold(&mut self, name: &str, file: &FileKey) -> &mut Served {
        let named = self.0.entry(name.to_owned()).or_default();
        if named.holder != *file {
            if named.holder.is_none()
                && let Some(unclaimed) = named.files.remove(&None)
            {
                named.files.entry(file.clone()).or_insert(unclaimed);
            }
            named.holder.clone_from(file);
        }
        named.files.entry(file.clone()).or_default()
    }

    /// The restored copy that no listing had claimed is the entry of `file`.
    pub(super) fn claim(&mut self, name: &str, file: &FileKey) {
        if self.0.get(name).is_some_and(|named| named.holder.is_none()) {
            self.hold(name, file);
        }
    }

    /// The file serves what it served before: its entry stands for the name again.
    pub(super) fn stand(&mut self, name: &str, file: &FileKey) {
        if let Some(named) = self.0.get_mut(name)
            && named.files.get(file).is_some_and(|e| e.state.is_some())
        {
            named.holder.clone_from(file);
        }
    }

    /// Every file of the name.
    pub(super) fn named(&self, name: &str) -> impl Iterator<Item = &Served> {
        self.0.get(name).into_iter().flat_map(|n| n.files.values())
    }

    /// The entries of files that do not stand for their name and are not kept are forgotten (semaphore: a file that
    /// is gone takes its last good content with it).
    pub(super) fn retain_files(&mut self, mut stays: impl FnMut(&str, &FileKey) -> bool) {
        for (name, named) in &mut self.0 {
            let holder = &named.holder;
            named
                .files
                .retain(|file, _| file == holder || stays(name, file));
        }
    }

    /// Every entry of every file.
    pub(super) fn all(&self) -> impl Iterator<Item = &Served> {
        self.0.values().flat_map(|named| named.files.values())
    }

    pub(super) fn all_mut(&mut self) -> impl Iterator<Item = &mut Served> {
        self.0
            .values_mut()
            .flat_map(|named| named.files.values_mut())
    }

    /// Every entry of every file, with its name and file.
    pub(super) fn each_mut(&mut self) -> impl Iterator<Item = (&str, &FileKey, &mut Served)> {
        self.0.iter_mut().flat_map(|(name, named)| {
            let files = named.files.iter_mut();
            files.map(move |(file, entry)| (name.as_str(), file, entry))
        })
    }

    /// The entry that stands for each name.
    pub(super) fn holders(&self) -> impl Iterator<Item = (&str, &FileKey, &Served)> {
        self.0.iter().filter_map(|(name, named)| {
            let entry = named.files.get(&named.holder)?;
            Some((name.as_str(), &named.holder, entry))
        })
    }

    /// The names that are not kept are forgotten, with the entries of all their files.
    pub(super) fn retain(&mut self, mut stays: impl FnMut(&str) -> bool) {
        self.0.retain(|name, _| stays(name));
    }
}
