//! The flag files and segments files that flag sets name by key, asked about folder by folder before anything is
//! built (semaphore `polling`: `resolveFiles`, `prefetch`, `listFolder`, `scanFolder`).

use std::collections::{BTreeMap, BTreeSet};

use semaffore_config::Entry;

use super::{Loader, SetDef, require_yaml};
use crate::source::{FolderPage, ObjectInfo, Source, SourceError, Version};

/// The most pages one folder is listed for in a pass (`maxGroupPages`).
const MAX_PAGES: usize = 2;
/// The passes a folder stays per key before one listing tries it again (`perKeyRetryPasses`).
const RETRY_PASSES: u64 = 10;
/// The passes a key that was missing is not asked for again: the first wait, and each one is `MISS_GROWTH` times the one
/// before, up to `MAX_MISS_SKIP` (`firstMissSkip`, `missGrowth`, `maxMissSkip`).
const FIRST_MISS_SKIP: u64 = 2;
const MISS_GROWTH: u64 = 2;
const MAX_MISS_SKIP: u64 = 8;

/// A connection and a folder of it.
type Group = (String, String);

/// What the folder scans keep between passes.
#[derive(Debug, Default)]
pub(super) struct Folders {
    pass: u64,
    // the pass that found the pages of a folder did not show every wanted key
    per_key: BTreeMap<Group, u64>,
    // a scan the request limit cut
    partial: BTreeMap<Group, Scan>,
    // the keys that were asked for alone and were missing
    misses: BTreeMap<Group, Miss>,
}

/// A flag file or segments file that was missing: not asked for again before the pass `retry_at`, while the flag set
/// files that name it are the ones that did then.
#[derive(Debug, Clone)]
struct Miss {
    files: BTreeSet<Version>,
    retry_at: u64,
    interval: u64,
}

/// The flag set files that name a key; `None` once the flag set of the bootstrap names it, which has no file that could
/// change and is always asked.
type Namers = Option<BTreeSet<Version>>;

impl Folders {
    /// Ask for the missing files again at the next pass, whatever their wait says.
    pub(super) fn forget_missing(&mut self) {
        self.misses.clear();
    }

    fn backed_off(&self, key: &Group, namers: &Namers) -> bool {
        self.misses.get(key).is_some_and(|miss| {
            self.pass < miss.retry_at
                && namers
                    .as_ref()
                    .is_some_and(|files| files.is_subset(&miss.files))
        })
    }

    /// The record of a key that was asked for alone in this pass and is missing.
    fn missed(&self, key: &Group, namers: &Namers) -> Option<Miss> {
        let files = namers.clone()?;
        let interval = self
            .misses
            .get(key)
            .filter(|miss| miss.files == files)
            .map_or(FIRST_MISS_SKIP, |miss| {
                miss.interval.saturating_mul(MISS_GROWTH).min(MAX_MISS_SKIP)
            });
        Some(Miss {
            files,
            retry_at: self.pass.saturating_add(interval),
            interval,
        })
    }
}

#[derive(Debug, Default, Clone)]
struct Scan {
    // the token of the refused page
    token: Option<String>,
    // the pages read, over every pass of the scan
    pages: usize,
    // the keys the scan looks for, and the entries of those that it has seen: nothing else is held
    wanted: BTreeSet<String>,
    seen: BTreeMap<String, ObjectInfo>,
}

impl Scan {
    fn saw_all(&self, members: &BTreeSet<String>) -> bool {
        members.iter().all(|key| self.seen.contains_key(key))
    }

    /// Keep the wanted entries of a page and where to go on; whether it was the last page of the folder.
    fn take(&mut self, page: FolderPage) -> bool {
        self.pages = self.pages.saturating_add(1);
        let wanted = &self.wanted;
        self.seen.extend(
            page.entries
                .into_iter()
                .filter(|o| wanted.contains(&o.key))
                .map(|o| (o.key.clone(), o)),
        );
        let last = page.next.is_none();
        if !last {
            self.token = page.next;
        }
        last
    }
}

/// How the pages of one pass over a folder ended.
#[derive(Default)]
struct ScanEnd {
    complete: bool,
    failed: Option<SourceError>,
}

/// What the flag sets name: the prefixes and keys to ask about, and every key named.
#[derive(Default)]
struct NamedKeys {
    prefixes: Vec<Group>,
    keys: BTreeMap<Group, Namers>,
    // every key a flag set names, also of the ones this pass does not read: their records stay
    known: BTreeSet<Group>,
}

impl NamedKeys {
    /// One entry of a flag set on `connection`: its key with the flag set file that names it, or its prefix.
    fn add(&mut self, def: &SetDef, connection: &str, entry: &Entry) {
        match (&entry.key, &entry.prefix) {
            (Some(key), _) if require_yaml(key).is_ok() => {
                let namers = self
                    .keys
                    .entry((connection.to_owned(), key.clone()))
                    .or_insert_with(|| Some(BTreeSet::new()));
                match (namers.as_mut(), &def.file) {
                    (Some(files), Some(_)) => {
                        files.insert(def.object_version.clone());
                    }
                    _ => *namers = None,
                }
            }
            (None, Some(prefix)) => self.prefixes.push((connection.to_owned(), prefix.clone())),
            _ => {}
        }
    }
}

/// The parent folder of a key: up to and including its last slash, empty at the root.
fn folder_of(key: &str) -> &str {
    let end = key.rfind('/').map_or(0, |at| at.saturating_add(1));
    key.get(..end).unwrap_or_default()
}

const fn refused(error: &SourceError) -> bool {
    matches!(error, SourceError::Throttled)
}

impl Loader {
    /// Ask about the keys that no listing of the pass covers. The answers go into the round, where the builds find
    /// them. A refusal of the limit is counted when a build asks for what was refused.
    pub(super) async fn prefetch(&mut self, defs: &[SetDef]) {
        let NamedKeys {
            prefixes,
            keys,
            known,
        } = self.named_keys(defs);
        // the prefixes first: a key under one of them is not asked for alone
        for (connection, prefix) in &prefixes {
            self.probe(connection, prefix, false).await;
        }
        self.folders.pass = self.folders.pass.saturating_add(1);
        let (named, wanted) = self.keys_to_ask(&keys);
        let mut alone_keys: Vec<Group> = Vec::new();
        self.folders
            .per_key
            .retain(|group, _| named.contains(group));
        self.folders
            .partial
            .retain(|group, _| named.contains(group));
        for (group, members) in wanted {
            self.ask_folder(group, members, &mut alone_keys).await;
        }
        if self.starting.on {
            self.ask_keys(&alone_keys).await;
        }
        self.note_misses(&known, &keys, &alone_keys);
    }

    /// The keys and prefixes the flag sets name that this pass has to ask about.
    fn named_keys(&self, defs: &[SetDef]) -> NamedKeys {
        let mut named = NamedKeys::default();
        for def in defs {
            let left = def.cached || super::refused_entries(def).is_some();
            let segments = self.segment_setup.is_some().then_some(&def.segment_entries);
            for entry in def.entries.iter().chain(segments.into_iter().flatten()) {
                let connection = entry.connection.as_ref().unwrap_or(&def.connection);
                if let Some(key) = &entry.key {
                    named.known.insert((connection.clone(), key.clone()));
                }
                if left || !self.sources.contains_key(connection) {
                    continue;
                }
                named.add(def, connection, entry);
            }
        }
        named
    }

    /// Answer what the round already covers or what is not looked for yet; the folders of the named keys, and the
    /// keys still to ask about in each.
    fn keys_to_ask(
        &mut self,
        keys: &BTreeMap<Group, Namers>,
    ) -> (BTreeSet<Group>, BTreeMap<Group, BTreeSet<String>>) {
        let mut named: BTreeSet<Group> = BTreeSet::new();
        let mut wanted: BTreeMap<Group, BTreeSet<String>> = BTreeMap::new();
        for ((connection, key), namers) in keys {
            let group = (connection.clone(), folder_of(key).to_owned());
            named.insert(group.clone());
            if let Some(found) = self.round.covering(connection, key) {
                self.round.keep(connection, key, true, &found);
            } else if self
                .folders
                .backed_off(&(connection.clone(), key.clone()), namers)
            {
                // a key that was missing is not looked for again yet: no request at all
                self.round.keep(connection, key, true, &[]);
            } else if self.round.listing(connection, key, true).is_none() {
                wanted.entry(group).or_default().insert(key.clone());
            }
        }
        (named, wanted)
    }

    /// The keys wanted in one folder: asked for alone, or looked for in a listing of the folder. Those asked for alone
    /// are added to `alone_keys`.
    async fn ask_folder(
        &mut self,
        group: Group,
        members: BTreeSet<String>,
        alone_keys: &mut Vec<Group>,
    ) {
        let pass = self.folders.pass;
        let due = |since: &u64| pass.saturating_sub(*since) >= RETRY_PASSES;
        if self.folders.per_key.get(&group).is_some_and(due) {
            self.folders.per_key.remove(&group);
        }
        let alone = members.len() == 1 && !self.folders.partial.contains_key(&group);
        let lists = self
            .sources
            .get(&group.0)
            .is_some_and(|source| source.lists_folders());
        if alone || !lists || self.folders.per_key.contains_key(&group) {
            for key in members {
                // the start has one deadline for all of them: they are asked together, after the folders
                if !self.starting.on {
                    self.probe(&group.0, &key, true).await;
                }
                alone_keys.push((group.0.clone(), key));
            }
            return;
        }
        let fell_back = self.list_folder(&group, &members).await;
        if !fell_back.is_empty() {
            alone_keys.extend(fell_back.into_iter().map(|key| (group.0.clone(), key)));
            self.folders.per_key.insert(group, pass);
        }
    }

    /// Remember the keys this pass asked for alone and found missing, and forget the ones that are there now or are no
    /// longer named (`noteMisses`).
    fn note_misses(
        &mut self,
        known: &BTreeSet<Group>,
        keys: &BTreeMap<Group, Namers>,
        asked: &[Group],
    ) {
        let mut misses = std::mem::take(&mut self.folders.misses);
        misses.retain(|key, _| {
            known.contains(key)
                && self
                    .round
                    .listing(&key.0, &key.1, true)
                    .is_none_or(|found| found.is_empty())
        });
        self.folders.misses = misses;
        for key in asked {
            let missing = self
                .round
                .listing(&key.0, &key.1, true)
                .is_some_and(|found| found.is_empty());
            let namers = keys.get(key).filter(|_| missing);
            if let Some(miss) = namers.and_then(|namers| self.folders.missed(key, namers)) {
                self.folders.misses.insert(key.clone(), miss);
            }
        }
    }

    /// One listing ahead of the builds: a refusal is left for the build to count.
    pub(super) async fn probe(&mut self, connection: &str, prefix: &str, exact: bool) {
        if self.known(connection, prefix, exact) {
            return;
        }
        let outcome = self.ask(connection, prefix, exact).await;
        self.note_probe(connection, prefix, &outcome);
    }

    /// Whether the round already has the answer of a listing.
    pub(super) fn known(&self, connection: &str, prefix: &str, exact: bool) -> bool {
        self.round.listing(connection, prefix, exact).is_some()
            || self.round.failure(connection, prefix, exact).is_some()
            || self.over_bound(connection, prefix, exact).is_some()
    }

    /// What a listing made ahead of the builds tells the round.
    pub(super) fn note_probe(
        &mut self,
        connection: &str,
        prefix: &str,
        outcome: &Result<Vec<ObjectInfo>, SourceError>,
    ) {
        if !outcome.as_ref().is_err_and(refused) {
            self.round.note(connection, prefix, outcome);
        }
    }

    /// The pages of a folder for the keys wanted in it; the ones that then had to be asked for alone.
    async fn list_folder(&mut self, group: &Group, members: &BTreeSet<String>) -> Vec<String> {
        let (connection, folder) = group;
        // refused in this round: the keys are asked for alone by their builds, whose answers the round keeps
        if self.round.folder_refused(connection, folder) {
            return Vec::new();
        }
        let Some(source) = self.sources.get(connection).map(std::sync::Arc::clone) else {
            return Vec::new();
        };
        // a key that the scan did not look for may be on a page it has passed: such a scan starts again
        let mut scan = self
            .folders
            .partial
            .remove(group)
            .filter(|scan| members.is_subset(&scan.wanted))
            .unwrap_or_else(|| Scan {
                wanted: members.clone(),
                ..Scan::default()
            });
        let end = self
            .scan_pages(source.as_ref(), group, members, &mut scan)
            .await;
        let fell_back = self.keep_scanned(connection, members, &scan, &end).await;
        if end.failed.as_ref().is_some_and(refused) {
            self.folders.partial.insert(group.clone(), scan);
        }
        fell_back
    }

    /// Pages of a folder until every wanted key is seen, the folder ends, a page fails or the bound of a pass is met.
    async fn scan_pages(
        &mut self,
        source: &dyn Source,
        (connection, folder): &Group,
        members: &BTreeSet<String>,
        scan: &mut Scan,
    ) -> ScanEnd {
        let mut end = ScanEnd::default();
        while scan.pages < MAX_PAGES {
            if scan.saw_all(members) {
                break;
            }
            let request = source.list_folder(folder, scan.token.as_deref());
            let outcome = if self.starting.on {
                super::cut::until_bound(&self.status, request).await
            } else {
                request.await
            };
            match outcome {
                Ok(page) => {
                    self.round.paid_part();
                    end.complete = scan.take(page);
                    if end.complete {
                        break;
                    }
                }
                Err(error) => {
                    self.note_page_failure(connection, folder, &error);
                    end.failed = Some(error);
                    break;
                }
            }
        }
        end
    }

    /// What a failed page of a folder tells the round.
    fn note_page_failure(&mut self, connection: &str, folder: &str, error: &SourceError) {
        if !refused(error) {
            self.round
                .note::<()>(connection, folder, &Err(error.clone()));
        }
        if matches!(error, SourceError::Denied) {
            self.round.refuse_folder(connection, folder);
        }
    }

    /// What a scan tells the round of each wanted key; the keys it says nothing of are asked for alone and returned.
    async fn keep_scanned(
        &mut self,
        connection: &str,
        members: &BTreeSet<String>,
        scan: &Scan,
        end: &ScanEnd,
    ) -> Vec<String> {
        let found_all = scan.saw_all(members);
        let mut fell_back = Vec::new();
        for key in members {
            if let Some(info) = scan.seen.get(key) {
                self.round
                    .keep(connection, key, true, std::slice::from_ref(info));
            } else if end.complete || found_all {
                self.round.keep(connection, key, true, &[]);
            } else if let Some(error) = &end.failed {
                if refused(error) {
                    self.round.fail(connection, key, true, error);
                } else {
                    // another failure: the key is read instead, and the read says what the store says (semaphore
                    // `lists.refused`)
                    self.round
                        .keep(connection, key, true, &[super::unseen(key)]);
                }
            } else {
                fell_back.push(key.clone());
                self.probe(connection, key, true).await;
            }
        }
        fell_back
    }
}
