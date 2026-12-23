//! The flag files and segments files that flag sets name by key, asked about folder by folder before anything is
//! built (semaphore `polling`: `resolveFiles`, `prefetch`, `listFolder`, `scanFolder`).

use std::collections::{BTreeMap, BTreeSet};

use super::{Loader, SetDef, require_yaml};
use crate::ratelimit::REFUSED;
use crate::source::{ObjectInfo, SourceError};

/// The most pages one folder is listed for in a pass (`maxGroupPages`).
const MAX_PAGES: usize = 2;
/// The passes a folder stays per key before one listing tries it again (`perKeyRetryPasses`).
const RETRY_PASSES: u64 = 10;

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

/// The parent folder of a key: up to and including its last slash, empty at the root.
fn folder_of(key: &str) -> &str {
    let end = key.rfind('/').map_or(0, |at| at.saturating_add(1));
    key.get(..end).unwrap_or_default()
}

fn refused(error: &SourceError) -> bool {
    matches!(error, SourceError::Failed(text) if text == REFUSED)
}

impl Loader {
    /// Ask about the keys that no listing of the pass covers. The answers go into the round, where the builds find
    /// them. A refusal of the limit is counted when a build asks for what was refused.
    pub(super) async fn prefetch(&mut self, defs: &[SetDef], only: Option<usize>) {
        let mut prefixes: Vec<Group> = Vec::new();
        let mut keys: Vec<Group> = Vec::new();
        for def in defs {
            if def.cached
                || only.is_some_and(|place| place != def.place)
                || super::over_entries(def).is_some()
            {
                continue;
            }
            let segments = self.segment_setup.is_some().then_some(&def.segment_entries);
            for entry in def.entries.iter().chain(segments.into_iter().flatten()) {
                let connection = entry.connection.as_ref().unwrap_or(&def.connection);
                if !self.sources.contains_key(connection) {
                    continue;
                }
                match (&entry.key, &entry.prefix) {
                    (Some(key), _) if require_yaml(key).is_ok() => {
                        keys.push((connection.clone(), key.clone()));
                    }
                    (None, Some(prefix)) => prefixes.push((connection.clone(), prefix.clone())),
                    _ => {}
                }
            }
        }
        // the prefixes first: a key under one of them is not asked for alone
        for (connection, prefix) in &prefixes {
            self.probe(connection, prefix, false).await;
        }
        let mut named: BTreeSet<Group> = BTreeSet::new();
        let mut wanted: BTreeMap<Group, BTreeSet<String>> = BTreeMap::new();
        for (connection, key) in keys {
            let group = (connection.clone(), folder_of(&key).to_owned());
            named.insert(group.clone());
            if let Some(found) = self.round.covering(&connection, &key) {
                self.round.keep(&connection, &key, true, &found);
            } else if self.round.listing(&connection, &key, true).is_none() {
                wanted.entry(group).or_default().insert(key);
            }
        }
        self.folders.pass = self.folders.pass.saturating_add(1);
        self.folders
            .per_key
            .retain(|group, _| named.contains(group));
        self.folders
            .partial
            .retain(|group, _| named.contains(group));
        for (group, members) in wanted {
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
                for key in &members {
                    self.probe(&group.0, key, true).await;
                }
            } else if self.list_folder(&group, &members).await {
                self.folders.per_key.insert(group, pass);
            }
        }
    }

    /// One listing ahead of the builds: a refusal is left for the build to count.
    async fn probe(&mut self, connection: &str, prefix: &str, exact: bool) {
        if self.round.listing(connection, prefix, exact).is_some()
            || self.round.failure(connection, prefix, exact).is_some()
            || self.over_bound(connection, prefix, exact).is_some()
        {
            return;
        }
        let outcome = self.ask(connection, prefix, exact).await;
        if !outcome.as_ref().is_err_and(refused) {
            self.round.note(connection, prefix, &outcome);
        }
    }

    /// The pages of a folder for the keys wanted in it; whether some of them then had to be asked for alone.
    async fn list_folder(&mut self, group: &Group, members: &BTreeSet<String>) -> bool {
        let (connection, folder) = group;
        let Some(source) = self.sources.get(connection).map(std::sync::Arc::clone) else {
            return false;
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
        let all =
            |seen: &BTreeMap<String, ObjectInfo>| members.iter().all(|key| seen.contains_key(key));
        let mut complete = false;
        let mut failed = None;
        while scan.pages < MAX_PAGES {
            if all(&scan.seen) {
                break;
            }
            let outcome = source.list_folder(folder, scan.token.as_deref()).await;
            match outcome {
                Ok(page) => {
                    self.round.paid_part();
                    scan.pages = scan.pages.saturating_add(1);
                    let wanted = &scan.wanted;
                    scan.seen.extend(
                        page.entries
                            .into_iter()
                            .filter(|o| wanted.contains(&o.key))
                            .map(|o| (o.key.clone(), o)),
                    );
                    complete = page.next.is_none();
                    if complete {
                        break;
                    }
                    scan.token = page.next;
                }
                Err(error) => {
                    if !refused(&error) {
                        self.round
                            .note::<()>(connection, folder, &Err(error.clone()));
                    }
                    failed = Some(error);
                    break;
                }
            }
        }
        let found_all = all(&scan.seen);
        let mut fell_back = false;
        for key in members {
            if let Some(info) = scan.seen.get(key) {
                self.round
                    .keep(connection, key, true, std::slice::from_ref(info));
            } else if complete || found_all {
                self.round.keep(connection, key, true, &[]);
            } else if let Some(error) = &failed {
                // another failure: the key is asked for alone, and that answer says what the store says
                if refused(error) {
                    self.round.fail(connection, key, true, error);
                }
            } else {
                fell_back = true;
                self.probe(connection, key, true).await;
            }
        }
        if failed.as_ref().is_some_and(refused) {
            self.folders.partial.insert(group.clone(), scan);
        }
        fell_back
    }
}
