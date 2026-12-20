//! The loader of flag set files and flag files.
//!
//! It reads the flag set files and the flag files they name from the sources, validates the flags, and publishes the
//! state. Port of the behaviour of semaphore's `flagsource` and `flagruntime` as far as one pass goes.
//!
//! Rules (parity with semaphore):
//! - flag sets are independent: each is built from its own files, a set whose file fails does not block the others;
//! - first wins on overlap: a name or an API key claimed by an earlier flag set is not given to a later one, and in a
//!   flag set a later flag file wins on a flag key;
//! - a flag file with validation findings drops only the bad flags and keeps the good ones;
//! - an unreadable or unparsable file keeps the last good content of that file;
//! - findings are logged once per applied load, after the whole file was read, as counts (never a flag, a key or a
//!   value).

use std::collections::{BTreeMap, HashMap};
use std::path::Path;
use std::sync::Arc;

use semaffore_config::{
    ApiKey, Entry, Flag, Flags, SegmentDefinition, SegmentsDocument, SetFile, require_yaml,
};
use semaffore_eval::{Queries, validate_flags};
use semaffore_rules::SegmentTerm;
use sha1::{Digest, Sha1};

use crate::segments::SegmentSetup;
use crate::source::{ObjectInfo, Source, SourceError, Version};
use crate::state::{FlagSetState, Registry, SegmentsHandle, Snapshot, Status};

/// One place that holds flag set files: a connection and a prefix or one key.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct SetSource {
    /// Name of the connection.
    pub connection: String,
    /// Every object below this prefix is a flag set file.
    pub prefix: Option<String>,
    /// One object that is a flag set file.
    pub key: Option<String>,
}

/// The flag set of the `flags` block of the bootstrap file.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct DefaultSet {
    /// Flag files.
    pub sources: Vec<Entry>,
    /// Plain API keys, none means public.
    pub api_keys: Vec<ApiKey>,
    /// Connection of the entries that name none (entries of the block always name one).
    pub connection: String,
}

/// What the loader reads.
#[derive(Debug, Clone, Default)]
pub struct LoaderConfig {
    /// Places that hold flag set files.
    pub set_sources: Vec<SetSource>,
    /// The flag set `default`, when the bootstrap file defines it.
    pub default_set: Option<DefaultSet>,
}

/// The outcome of one pass.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Default)]
pub struct PassReport {
    /// Flag sets served after the pass.
    pub sets: usize,
    /// Flags served, over all flag sets.
    pub flags: usize,
    /// Reads or listings that failed (an object that does not exist is not a failure).
    pub failures: usize,
    /// Flags dropped by validation in the files that were loaded by this pass.
    pub rejected: usize,
}

/// A rule that uses a segment which is not defined (see [`Loader::undefined_segments`]).
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct UndefinedSegment {
    /// The flag set that holds the flag.
    pub flag_set: String,
    /// The flag key.
    pub flag: String,
    /// The segment name the rule uses.
    pub segment: String,
}

type ObjectId = (String, String);

#[derive(Debug, Clone)]
struct CachedSetFile {
    version: Version,
    file: Option<Arc<SetFile>>,
    refused: Option<Version>,
}

#[derive(Debug, Clone)]
struct CachedFlags {
    version: Version,
    flags: Arc<BTreeMap<String, Flag>>,
    queries: Arc<Queries>,
    rejected: usize,
    refused: Option<Version>,
}

#[derive(Debug, Clone)]
struct SetDef {
    name: String,
    connection: String,
    api_keys: Vec<ApiKey>,
    entries: Vec<Entry>,
    segment_entries: Vec<Entry>,
    object_version: Version,
}

/// Counters of the loader, for tests and operators.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Default)]
pub struct LoaderStats {
    /// Query texts parsed so far: queries are parsed when a flag file is loaded, never by a request.
    pub queries_parsed: usize,
}

type FlagFile = (Arc<BTreeMap<String, Flag>>, Arc<Queries>);

/// Loads flag sets and publishes them.
pub struct Loader {
    cfg: LoaderConfig,
    sources: BTreeMap<String, Arc<dyn Source>>,
    registry: Arc<Registry>,
    status: Arc<Status>,
    set_files: HashMap<ObjectId, CachedSetFile>,
    flag_files: HashMap<ObjectId, CachedFlags>,
    // what each set source listed last time it could be listed
    listed: HashMap<usize, Vec<SetDef>>,
    spec_read: Vec<bool>,
    // what each entry of a flag set listed last time
    entry_objects: HashMap<(String, usize), Vec<ObjectInfo>>,
    announced: HashMap<String, String>,
    stats: LoaderStats,
    segment_setup: Option<SegmentSetup>,
    segment_files: HashMap<ObjectId, (Version, Arc<SegmentsDocument>)>,
    // the segments of each flag set with the versions of the files they were built from
    built_segments: HashMap<String, (String, SegmentsHandle)>,
    // undefined segments that a warning was logged for: (flag set, flag, segment)
    warned_undefined: std::collections::BTreeSet<(String, String, String)>,
}

impl std::fmt::Debug for Loader {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("Loader")
            .field("cfg", &self.cfg)
            .finish_non_exhaustive()
    }
}

fn is_yaml(key: &str) -> bool {
    require_yaml(key).is_ok()
}

fn stem(key: &str) -> String {
    Path::new(key)
        .file_stem()
        .and_then(std::ffi::OsStr::to_str)
        .unwrap_or_default()
        .to_owned()
}

impl Loader {
    /// A loader of the connections `sources` (by connection name).
    #[must_use]
    pub fn new(
        cfg: LoaderConfig,
        sources: BTreeMap<String, Arc<dyn Source>>,
        registry: Arc<Registry>,
        status: Arc<Status>,
    ) -> Self {
        let count = cfg.set_sources.len();
        Self {
            cfg,
            sources,
            registry,
            status,
            set_files: HashMap::new(),
            flag_files: HashMap::new(),
            listed: HashMap::new(),
            spec_read: vec![false; count],
            entry_objects: HashMap::new(),
            announced: HashMap::new(),
            stats: LoaderStats::default(),
            segment_setup: None,
            segment_files: HashMap::new(),
            built_segments: HashMap::new(),
            warned_undefined: std::collections::BTreeSet::new(),
        }
    }

    /// The rules that use a segment nobody defines: kept, they match nobody (as semaphore, which only warns). One entry
    /// per (flag set, flag, segment), in order. The same facts are logged once as warnings.
    #[must_use]
    pub fn undefined_segments(&self) -> Vec<UndefinedSegment> {
        self.warned_undefined
            .iter()
            .map(|(flag_set, flag, segment)| UndefinedSegment {
                flag_set: flag_set.clone(),
                flag: flag.clone(),
                segment: segment.clone(),
            })
            .collect()
    }

    /// Serve segments: the segments files named by flag set files are read through the sources, and the dynamic ones
    /// are answered by the stores of `setup`.
    #[must_use]
    pub fn with_segments(mut self, setup: SegmentSetup) -> Self {
        self.segment_setup = Some(setup);
        self
    }

    async fn segments_file(
        &mut self,
        connection: &str,
        info: &ObjectInfo,
        failures: &mut usize,
    ) -> Option<Arc<SegmentsDocument>> {
        let id = (connection.to_owned(), info.key.clone());
        if let Some((version, doc)) = self.segment_files.get(&id)
            && *version == info.version
        {
            return Some(Arc::clone(doc));
        }
        let previous = self.segment_files.get(&id).map(|(_, d)| Arc::clone(d));
        let source = self.sources.get(connection)?;
        let object = match source.read(&info.key).await {
            Ok(object) => object,
            Err(SourceError::NotFound) => return None,
            Err(err) => {
                *failures = failures.saturating_add(1);
                tracing::warn!(object = %info.key, error = %err, "segments file unreadable, keeping the last good state");
                return previous;
            }
        };
        let parsed = require_yaml(&info.key)
            .map_err(|e| e.to_string())
            .and_then(|()| std::str::from_utf8(&object.body).map_err(|_| "not UTF-8".to_owned()))
            .and_then(|text| SegmentsDocument::from_yaml(text).map_err(|e| e.to_string()));
        match parsed {
            Ok(doc) => {
                let doc = Arc::new(doc);
                self.segment_files
                    .insert(id, (object.version, Arc::clone(&doc)));
                Some(doc)
            }
            Err(reason) => {
                *failures = failures.saturating_add(1);
                tracing::warn!(object = %info.key, reason = %reason, "segments file refused, keeping the last good state");
                previous
            }
        }
    }

    /// The counters of the loader.
    #[must_use]
    pub const fn stats(&self) -> LoaderStats {
        self.stats
    }

    async fn list_entry(
        &self,
        connection: &str,
        key: Option<&str>,
        prefix: Option<&str>,
    ) -> Result<Vec<ObjectInfo>, SourceError> {
        let source = self
            .sources
            .get(connection)
            .ok_or_else(|| SourceError::Failed("unknown connection".to_owned()))?;
        match (key, prefix) {
            (Some(key), _) => {
                let mut found = source.list(key).await?;
                found.retain(|o| o.key == key);
                Ok(found)
            }
            (None, Some(prefix)) => {
                let mut found = source.list(prefix).await?;
                found.retain(|o| is_yaml(&o.key));
                Ok(found)
            }
            (None, None) => Ok(Vec::new()),
        }
    }

    async fn set_file(
        &mut self,
        connection: &str,
        info: &ObjectInfo,
        failures: &mut usize,
    ) -> Option<Arc<SetFile>> {
        let id = (connection.to_owned(), info.key.clone());
        if let Some(cached) = self
            .set_files
            .get(&id)
            .filter(|c| c.version == info.version)
        {
            return cached.file.clone();
        }
        let previous = self.set_files.get(&id).and_then(|c| c.file.clone());
        let source = self.sources.get(connection)?;
        let object = match source.read(&info.key).await {
            Ok(object) => object,
            Err(SourceError::NotFound) => return None,
            Err(err) => {
                *failures = failures.saturating_add(1);
                tracing::warn!(object = %info.key, error = %err, "flag set file unreadable, keeping the last good state");
                return previous;
            }
        };
        let parsed = std::str::from_utf8(&object.body)
            .map_err(|_| "not UTF-8".to_owned())
            .and_then(|text| SetFile::from_yaml(text).map_err(|e| e.to_string()));
        match parsed {
            Ok(file) => {
                let file = Arc::new(file);
                self.set_files.insert(
                    id,
                    CachedSetFile {
                        version: object.version,
                        file: Some(Arc::clone(&file)),
                        refused: None,
                    },
                );
                Some(file)
            }
            Err(reason) => {
                let first = self
                    .set_files
                    .get(&id)
                    .is_none_or(|c| c.refused.as_ref() != Some(&object.version));
                if first {
                    *failures = failures.saturating_add(1);
                    tracing::warn!(object = %info.key, reason = %reason, "flag set file refused, keeping the last good state");
                }
                self.set_files.insert(
                    id,
                    CachedSetFile {
                        version: info.version.clone(),
                        file: previous.clone(),
                        refused: Some(object.version),
                    },
                );
                previous
            }
        }
    }

    async fn flag_file(
        &mut self,
        connection: &str,
        info: &ObjectInfo,
        failures: &mut usize,
        rejected: &mut usize,
    ) -> Option<FlagFile> {
        let id = (connection.to_owned(), info.key.clone());
        if let Some(cached) = self
            .flag_files
            .get(&id)
            .filter(|c| c.version == info.version)
        {
            return Some((Arc::clone(&cached.flags), Arc::clone(&cached.queries)));
        }
        let previous = self
            .flag_files
            .get(&id)
            .map(|c| (Arc::clone(&c.flags), Arc::clone(&c.queries)));
        let source = self.sources.get(connection)?;
        let object = match source.read(&info.key).await {
            Ok(object) => object,
            Err(SourceError::NotFound) => return None,
            Err(err) => {
                *failures = failures.saturating_add(1);
                tracing::warn!(object = %info.key, error = %err, "flag file unreadable, keeping the last good state");
                return previous;
            }
        };
        let parsed = require_yaml(&info.key)
            .map_err(|e| e.to_string())
            .and_then(|()| std::str::from_utf8(&object.body).map_err(|_| "not UTF-8".to_owned()))
            .and_then(|text| Flags::from_yaml(text).map_err(|e| e.to_string()));
        match parsed {
            Ok(flags) => {
                let findings = validate_flags(&flags);
                let mut bad: Vec<&str> = findings.iter().map(|f| f.flag.as_str()).collect();
                bad.dedup();
                let dropped = bad.len();
                let kept: BTreeMap<String, Flag> = flags
                    .0
                    .iter()
                    .filter(|(key, _)| !bad.contains(&key.as_str()))
                    .map(|(key, flag)| (key.clone(), flag.clone()))
                    .collect();
                if dropped > 0 {
                    *rejected = rejected.saturating_add(dropped);
                    tracing::warn!(object = %info.key, rejected = dropped, findings = findings.len(), kept = kept.len(), "flag file loaded with rejected flags");
                }
                let queries = Arc::new(Queries::for_flags(kept.values()));
                self.stats.queries_parsed =
                    self.stats.queries_parsed.saturating_add(queries.parses());
                let kept = Arc::new(kept);
                self.flag_files.insert(
                    id,
                    CachedFlags {
                        version: object.version,
                        flags: Arc::clone(&kept),
                        queries: Arc::clone(&queries),
                        rejected: dropped,
                        refused: None,
                    },
                );
                Some((kept, queries))
            }
            Err(reason) => {
                let first = self
                    .flag_files
                    .get(&id)
                    .is_none_or(|c| c.refused.as_ref() != Some(&object.version));
                if first {
                    *failures = failures.saturating_add(1);
                    tracing::warn!(object = %info.key, reason = %reason, "flag file refused, keeping the last good state");
                }
                if let Some(cached) = self.flag_files.get_mut(&id) {
                    cached.version = info.version.clone();
                    cached.refused = Some(object.version);
                }
                previous
            }
        }
    }

    async fn discover(&mut self, failures: &mut usize) -> Vec<SetDef> {
        let mut defs = Vec::new();
        if let Some(default) = self.cfg.default_set.clone() {
            defs.push(SetDef {
                name: "default".to_owned(),
                connection: default.connection,
                api_keys: default.api_keys,
                entries: default.sources,
                segment_entries: Vec::new(),
                object_version: Version::new("default"),
            });
        }
        for index in 0..self.cfg.set_sources.len() {
            let Some(spec) = self.cfg.set_sources.get(index).cloned() else {
                continue;
            };
            match self
                .list_entry(
                    &spec.connection,
                    spec.key.as_deref(),
                    spec.prefix.as_deref(),
                )
                .await
            {
                Ok(objects) => {
                    if let Some(read) = self.spec_read.get_mut(index) {
                        *read = true;
                    }
                    let mut found = Vec::new();
                    for info in objects.iter().filter(|o| is_yaml(&o.key)) {
                        if let Some(file) = self.set_file(&spec.connection, info, failures).await {
                            found.push(SetDef {
                                name: file
                                    .name
                                    .clone()
                                    .filter(|n| !n.is_empty())
                                    .unwrap_or_else(|| stem(&info.key)),
                                connection: spec.connection.clone(),
                                api_keys: file.api_keys.clone(),
                                entries: file.flags.clone(),
                                segment_entries: file.segments.clone(),
                                object_version: info.version.clone(),
                            });
                        }
                    }
                    self.listed.insert(index, found);
                }
                Err(SourceError::NotFound) => {
                    if let Some(read) = self.spec_read.get_mut(index) {
                        *read = true;
                    }
                    self.listed.insert(index, Vec::new());
                }
                Err(err) => {
                    *failures = failures.saturating_add(1);
                    tracing::warn!(error = %err, "flag set source could not be listed, keeping the last good state");
                }
            }
            if let Some(found) = self.listed.get(&index) {
                defs.extend(found.iter().cloned());
            }
        }
        defs
    }

    async fn build(
        &mut self,
        def: &SetDef,
        failures: &mut usize,
        rejected: &mut usize,
    ) -> FlagSetState {
        let mut flags: BTreeMap<String, Flag> = BTreeMap::new();
        let mut queries = Queries::default();
        let mut versions = vec![def.object_version.as_str().to_owned()];
        for (index, entry) in def.entries.iter().enumerate() {
            let connection = entry
                .connection
                .clone()
                .unwrap_or_else(|| def.connection.clone());
            let id = (def.name.clone(), index);
            let objects = match self
                .list_entry(&connection, entry.key.as_deref(), entry.prefix.as_deref())
                .await
            {
                Ok(objects) => {
                    self.entry_objects.insert(id, objects.clone());
                    objects
                }
                Err(SourceError::NotFound) => Vec::new(),
                Err(err) => {
                    *failures = failures.saturating_add(1);
                    tracing::warn!(error = %err, "flag files could not be listed, keeping the last good state");
                    self.entry_objects.get(&id).cloned().unwrap_or_default()
                }
            };
            for info in &objects {
                if let Some((file, file_queries)) =
                    self.flag_file(&connection, info, failures, rejected).await
                {
                    queries.merge(&file_queries);
                    versions.push(format!("{}:{}", info.key, info.version.as_str()));
                    for (key, flag) in file.iter() {
                        flags.insert(key.clone(), flag.clone());
                    }
                }
            }
        }
        let digest = Sha1::digest(versions.join("\n").as_bytes());
        let version = crate::text::hex(digest.get(..8).unwrap_or_default());
        let terms: BTreeMap<String, Vec<SegmentTerm>> = flags
            .iter()
            .map(|(key, flag)| (key.clone(), queries.segment_terms(flag)))
            .filter(|(_, terms)| !terms.is_empty())
            .collect();
        let segments = self.build_segments(def, failures).await;
        if let Some(handle) = &segments
            && !handle.0.is_empty()
        {
            // as semaphore: a rule that uses a segment nobody defines is kept and matches nobody; one warning for each
            for (flag, flag_terms) in &terms {
                for term in flag_terms {
                    if !handle.0.defines(&term.name)
                        && self.warned_undefined.insert((
                            def.name.clone(),
                            flag.clone(),
                            term.name.clone(),
                        ))
                    {
                        tracing::warn!(flag_set = %def.name, flag = %flag, segment = %term.name, "the rule uses a segment that is not defined: it matches nobody");
                    }
                }
            }
        }
        FlagSetState {
            name: def.name.clone(),
            api_keys: def.api_keys.clone(),
            flags,
            queries,
            version,
            terms,
            segments,
            flag_segments: BTreeMap::new(),
        }
    }

    /// Read the segments files of a flag set and make its segments; the segments of the last load are kept while the
    /// files are the same, so their caches and snapshots live on.
    async fn build_segments(
        &mut self,
        def: &SetDef,
        failures: &mut usize,
    ) -> Option<SegmentsHandle> {
        let setup = self.segment_setup.clone()?;
        let mut definitions: Vec<SegmentDefinition> = Vec::new();
        let mut versions: Vec<String> = Vec::new();
        for entry in &def.segment_entries {
            let connection = entry
                .connection
                .clone()
                .unwrap_or_else(|| def.connection.clone());
            let Ok(objects) = self
                .list_entry(&connection, entry.key.as_deref(), entry.prefix.as_deref())
                .await
            else {
                *failures = failures.saturating_add(1);
                tracing::warn!("segments files could not be listed, keeping the last good state");
                if let Some((_, handle)) = self.built_segments.get(&def.name) {
                    return Some(handle.clone());
                }
                continue;
            };
            for info in &objects {
                if let Some(doc) = self.segments_file(&connection, info, failures).await {
                    versions.push(format!("{}:{}", info.key, info.version.as_str()));
                    definitions.extend(doc.segments.iter().cloned());
                }
            }
        }
        let key = versions.join("\n");
        if let Some((built, handle)) = self.built_segments.get(&def.name)
            && *built == key
        {
            return Some(handle.clone());
        }
        let handle = SegmentsHandle(Arc::new(setup.build(&definitions)));
        self.built_segments
            .insert(def.name.clone(), (key, handle.clone()));
        Some(handle)
    }

    /// One pass: discover the flag sets, load what changed, publish the state, update the readiness.
    pub async fn pass(&mut self) -> PassReport {
        let mut failures = 0_usize;
        let mut rejected = 0_usize;
        let defs = self.discover(&mut failures).await;
        let mut states: Vec<FlagSetState> = Vec::new();
        let mut names: Vec<String> = Vec::new();
        let mut claimed: Vec<ApiKey> = Vec::new();
        for def in &defs {
            if names.contains(&def.name) {
                tracing::warn!("a flag set name is defined twice, the first definition wins");
                continue;
            }
            names.push(def.name.clone());
            let mut state = self.build(def, &mut failures, &mut rejected).await;
            let before = state.api_keys.len();
            state.api_keys.retain(|k| !claimed.contains(k));
            if state.api_keys.len() != before {
                tracing::warn!(flag_set = %state.name, "an API key is claimed by an earlier flag set, the first wins");
            }
            if before > 0 && state.api_keys.is_empty() {
                // a flag set whose keys all belong to earlier flag sets is not served: it must not turn public
                continue;
            }
            claimed.extend(state.api_keys.iter().cloned());
            states.push(state);
        }
        for state in &states {
            let changed = self.announced.get(&state.name) != Some(&state.version);
            if changed {
                tracing::info!(flag_set = %state.name, flags = state.flags.len(), "flag set loaded");
                self.announced
                    .insert(state.name.clone(), state.version.clone());
            }
        }
        self.announced.retain(|name, _| names.contains(name));
        for state in &states {
            if let Some(handle) = &state.segments {
                let failed = handle.0.refresh().await;
                if failed > 0 {
                    tracing::warn!(flag_set = %state.name, failed, "snapshot segments could not be refreshed, keeping the last good sets");
                }
            }
        }
        let flags = states.iter().map(|s| s.flags.len()).sum();
        let sets = states.len();
        self.registry.store(Snapshot::new(states));
        let unread = self.spec_read.iter().any(|read| !read);
        let degraded = failures > 0
            || self
                .flag_files
                .values()
                .any(|c| c.rejected > 0 || c.refused.is_some());
        self.status.pass_done(unread, degraded, sets == 0);
        PassReport {
            sets,
            flags,
            failures,
            rejected,
        }
    }
}
