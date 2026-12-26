//! What the loader keeps of the flag sets: one [`Served`] entry for each flag set file.

use std::collections::BTreeMap;
use std::collections::BTreeSet;
use std::collections::HashMap;
use std::sync::Arc;

use super::EntryLists;
use super::FileCopy;
use super::Good;
use super::ObjectId;
use super::Provider;
use crate::cache::set_id;
use crate::report::ServedObject;
use crate::state::FlagSetState;
use semaffore_config::ApiKey;

/// What the content of an entry was read from. Only the definition of the same file reads it.
#[derive(Debug, Clone, Default, PartialEq, Eq, PartialOrd, Ord)]
pub(super) enum FileKey {
    /// The `flags` block of the bootstrap file, the flag set `default`.
    #[default]
    Block,
    /// A restored copy whose file no definition has named yet, known by the identity that was saved ([`set_id`]). No
    /// definition reads it before [`Sets::claim`] has found it to be of the same identity.
    Unclaimed(String),
    /// A flag set file.
    File(ObjectId),
}

impl FileKey {
    /// The file of a definition; none is the `flags` block.
    pub(super) fn of(file: Option<&ObjectId>) -> Self {
        file.cloned().map_or(Self::Block, Self::File)
    }

    /// The flag set file, when there is one and it is known.
    pub(super) const fn object(&self) -> Option<&ObjectId> {
        match self {
            Self::File(id) => Some(id),
            Self::Block | Self::Unclaimed(_) => None,
        }
    }
}

/// What the loader keeps of one flag set file (semaphore: `unit.good` and `lastGood`, both by file).
#[derive(Default)]
pub(super) struct Served {
    /// The place that the served state came from: a state is held only for the definition of its own place.
    pub(super) place: Option<usize>,
    /// The last state that was served from files that read.
    pub(super) state: Option<FlagSetState>,
    /// Came here with a flag set file that was renamed.
    pub(super) renamed: bool,
    /// The API keys that the content was served under when it was last committed, never those of a held version
    /// that only follows a changed definition.
    pub(super) committed: Vec<ApiKey>,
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
    /// Would `keys` give a renamed file a key that its content was never committed under?
    pub(super) fn carries(&self, keys: &[ApiKey]) -> bool {
        self.renamed && keys.iter().any(|key| !self.committed.contains(key))
    }

    /// Are `keys` the ones that the content was last committed under, in whatever order?
    pub(super) fn committed_under(&self, keys: &[ApiKey]) -> bool {
        keys.iter().all(|key| self.committed.contains(key))
            && self.committed.iter().all(|key| keys.contains(key))
    }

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

    /// The entry of the file of a definition: no definition reads what another file read.
    pub(super) fn of(&self, name: &str, file: Option<&ObjectId>) -> Option<&Served> {
        self.0.get(name)?.files.get(&FileKey::of(file))
    }

    pub(super) fn of_mut(&mut self, name: &str, file: Option<&ObjectId>) -> Option<&mut Served> {
        self.0.get_mut(name)?.files.get_mut(&FileKey::of(file))
    }

    /// The entry of `file`, to keep something in that is not served.
    pub(super) fn entry(&mut self, name: &str, file: Option<&ObjectId>) -> &mut Served {
        let key = FileKey::of(file);
        let named = self.0.entry(name.to_owned()).or_insert_with(|| Named {
            holder: key.clone(),
            files: BTreeMap::new(),
        });
        named.files.entry(key).or_default()
    }

    /// The entry of `key`, which stands for the name from now on.
    pub(super) fn hold(&mut self, name: &str, key: FileKey) -> &mut Served {
        let named = self.0.entry(name.to_owned()).or_default();
        named.holder.clone_from(&key);
        named.files.entry(key).or_default()
    }

    /// The restored copy that stands for the name becomes the entry of `file` when it was saved from that file, and
    /// only then.
    pub(super) fn claim(&mut self, name: &str, file: &ObjectId) {
        let Some(named) = self.0.get_mut(name) else {
            return;
        };
        let saved = FileKey::Unclaimed(set_id(Some((&file.0, &file.1))));
        if named.holder != saved {
            return;
        }
        if let Some(entry) = named.files.remove(&saved) {
            named.holder = FileKey::File(file.clone());
            named.files.insert(named.holder.clone(), entry);
        }
    }

    /// What is kept belongs to the flag set file, not to its name (semaphore `unit.good`): the entry of a file that
    /// defines another name now goes with it, under that name. `renamed` is the name of each file now. All are taken
    /// out before any is put back, so that two files may exchange their names.
    pub(super) fn follow(&mut self, renamed: &HashMap<&ObjectId, &str>) {
        let mut moves: Vec<(String, FileKey, &str)> = Vec::new();
        for (old, named) in &self.0 {
            for key in named.files.keys() {
                let now = key.object().and_then(|id| renamed.get(id));
                if let Some(now) = now.filter(|now| **now != old.as_str())
                    && self.of(now, key.object()).is_none()
                {
                    moves.push((old.clone(), key.clone(), now));
                }
            }
        }
        let taken: Vec<(&str, FileKey, Served)> = moves
            .into_iter()
            .filter_map(|(old, key, now)| {
                let named = self.0.get_mut(&old)?;
                let entry = named.files.remove(&key)?;
                if named.files.is_empty() {
                    self.0.remove(&old);
                }
                Some((now, key, entry))
            })
            .collect();
        for (now, key, mut entry) in taken {
            entry.renamed = true;
            if let Some(state) = &mut entry.state {
                now.clone_into(&mut state.name);
                if let Some(record) = &mut state.record {
                    Arc::make_mut(record).name.clone_from(&state.name);
                }
            }
            let named = self.0.entry(now.to_owned()).or_insert_with(|| Named {
                holder: key.clone(),
                files: BTreeMap::new(),
            });
            named.files.entry(key).or_insert(entry);
        }
    }

    /// The file serves what it served before: its entry stands for the name again.
    pub(super) fn stand(&mut self, name: &str, file: Option<&ObjectId>) {
        let key = FileKey::of(file);
        if let Some(named) = self.0.get_mut(name)
            && named.files.get(&key).is_some_and(|e| e.state.is_some())
        {
            named.holder = key;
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

    /// The files that hold something taken over, of the entries that stand for their names: collected once, so that
    /// many files that cannot be read do not walk the entries once each.
    pub(super) fn taken_over(&self) -> BTreeSet<ObjectId> {
        let taken = self.holders().filter(|(_, _, entry)| entry.taken.is_some());
        taken
            .filter_map(|(_, file, _)| file.object().cloned())
            .collect()
    }

    /// The files that a flag set is served from: collected once per pass, as [`Self::taken_over`].
    pub(super) fn served_from(&self) -> BTreeSet<ObjectId> {
        let served = self.holders().filter(|(_, _, entry)| entry.state.is_some());
        served
            .filter_map(|(_, file, _)| file.object().cloned())
            .collect()
    }

    /// The names that are not kept are forgotten, with the entries of all their files.
    pub(super) fn retain(&mut self, mut stays: impl FnMut(&str) -> bool) {
        self.0.retain(|name, _| stays(name));
    }
}
