//! What is wrong with the files a loader reads, told in full: the pass of the relay, then every fault of each file it
//! refused. Nothing here decides whether a file is good; the pass does.

use std::collections::{BTreeMap, BTreeSet};

use semaffore_config::{
    ConfigError, Flags, SegmentsDocument, SetFile, UnknownKeys, check_span_header,
};
use semaffore_eval::{FindingKind, validate_flag_file};

use super::{Loader, ObjectId, Problem, ProblemKind};
use crate::lanes::{LaneEntry, Lost};

/// How bad a [`Finding`] is.
#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord)]
pub enum Severity {
    /// The relay does not serve something.
    Problem,
    /// The relay serves, but not all that is written.
    Warning,
}

/// One thing to tell about one file. The text holds no API key and no value of a file.
#[derive(Debug, Clone, PartialEq, Eq, PartialOrd, Ord)]
pub struct Finding {
    /// How bad it is.
    pub severity: Severity,
    /// The key of the file, or the place that was listed.
    pub file: String,
    /// What is wrong.
    pub text: String,
}

impl Finding {
    fn problem(file: &str, text: impl Into<String>) -> Self {
        Self {
            severity: Severity::Problem,
            file: file.to_owned(),
            text: text.into(),
        }
    }

    fn warning(file: &str, text: impl Into<String>) -> Self {
        Self {
            severity: Severity::Warning,
            file: file.to_owned(),
            text: text.into(),
        }
    }
}

pub(super) fn name_taken(name: &str, first: Option<&ObjectId>) -> String {
    let holder = first.map_or("the flags section of the bootstrap file", |id| {
        id.1.as_str()
    });
    format!("the flag set name {name:?} is already defined by {holder}; the first definition wins")
}

/// The flag sets that lost a claim, each with its file.
pub(super) fn lost_claims(
    lost: &BTreeMap<String, Lost>,
    entries: &[LaneEntry],
) -> Vec<(Option<ObjectId>, String)> {
    lost.iter()
        .map(|(name, claim)| {
            let file = entries
                .iter()
                .find(|entry| entry.name == *name)
                .and_then(|entry| entry.file.clone());
            let what = match claim {
                Lost::ApiKey { holder } => {
                    format!("an API key of it belongs to the flag set {holder:?}")
                }
                Lost::PublicFlag { flag, holder } => {
                    format!("the public flag {flag:?} belongs to the flag set {holder:?}")
                }
            };
            (file, format!("the flag set {name:?} is not served: {what}"))
        })
        .collect()
}

/// The text of a reading error without anything the reader may have quoted: what was expected can repeat a value, so
/// the text ends before it.
fn told(error: &ConfigError) -> String {
    let text = error.to_string();
    let ConfigError::Yaml(yaml) = error else {
        return text;
    };
    let Some(cut) = text.find("invalid value") else {
        return text;
    };
    let path = text.get(..cut).unwrap_or_default();
    yaml.location().map_or_else(
        || format!("{path}invalid value"),
        |at| {
            format!(
                "{path}invalid value at line {} column {}",
                at.line(),
                at.column()
            )
        },
    )
}

fn unknown(file: &str, keys: &UnknownKeys) -> impl Iterator<Item = Finding> {
    keys.paths()
        .iter()
        .map(move |path| Finding::warning(file, format!("unknown key {path} is ignored")))
}

impl Loader {
    /// One pass, as the relay makes it, and everything it found: every fault of each refused file, the files that are
    /// missing or unreadable, the flag sets that lose a name, API key or public flag key, and the keys that are ignored.
    ///
    /// # Examples
    ///
    /// ```
    /// use std::collections::BTreeMap;
    /// use std::sync::Arc;
    /// use semaffore_core::loader::{Loader, LoaderConfig};
    /// use semaffore_core::state::{Registry, Status};
    ///
    /// # tokio::runtime::Builder::new_current_thread().enable_all().build().unwrap().block_on(async {
    /// let mut loader = Loader::new(
    ///     LoaderConfig::default(),
    ///     BTreeMap::new(),
    ///     Arc::new(Registry::new()),
    ///     Arc::new(Status::new()),
    /// );
    /// assert!(loader.check().await.is_empty());
    /// # });
    /// ```
    pub async fn check(&mut self) -> Vec<Finding> {
        self.pass().await;
        let mut found = BTreeSet::new();
        for place in &self.unlisted {
            found.insert(Finding::problem(
                &place.source,
                format!("cannot be listed: {}", place.code),
            ));
        }
        if !self.cfg.set_sources.is_empty() && self.set_files.is_empty() && found.is_empty() {
            found.insert(Finding::warning(
                "bootstrap",
                "no flag set file was found under flagSets.sources",
            ));
        }
        for (file, text) in &self.clashes {
            let file = file.as_ref().map_or("bootstrap", |id| id.1.as_str());
            found.insert(Finding::problem(file, text.clone()));
        }
        for (name, problem) in &self.pass_problems {
            match self.collapsed.get(name).filter(|files| !files.is_empty()) {
                Some(files) => {
                    for (name, problem) in files {
                        found.extend(self.explain(name, problem).await);
                    }
                }
                None => found.extend(self.explain(name, problem).await),
            }
        }
        for id in self.flag_files.keys() {
            found.extend(self.notes(id, "flags").await);
        }
        for id in self.segment_files.keys() {
            found.extend(self.notes(id, "segments").await);
        }
        found.into_iter().collect()
    }

    async fn text_of(&self, id: &ObjectId) -> Option<String> {
        let object = self.sources.get(&id.0)?.read(&id.1).await.ok()?;
        crate::text::document(&object.body).map(std::borrow::Cow::into_owned)
    }

    /// Every fault of one refused file; the reason of the pass when the file has nothing more to say.
    async fn explain(&self, name: &str, problem: &Problem) -> Vec<Finding> {
        // a connection that cannot be used is no file: the name of the problem says who needs it
        let object = problem
            .object
            .as_ref()
            .filter(|(of, _)| *of != "connection");
        let Some((of, id)) = object else {
            return vec![Finding::problem(name, problem.reason.clone())];
        };
        let owner = problem
            .owner
            .as_deref()
            .and_then(|owner| owner.split_once('/'))
            .map_or_else(String::new, |(_, key)| format!(" (named by {key})"));
        let mut faults = Vec::new();
        if problem.kind == ProblemKind::Invalid
            && let Some(text) = self.text_of(id).await
        {
            match *of {
                "set" => faults.extend(SetFile::from_yaml(&text).err().map(|e| told(&e))),
                "segments" => {
                    faults.extend(
                        SegmentsDocument::from_yaml_noting(&text)
                            .err()
                            .map(|e| told(&e)),
                    );
                }
                "flags" => faults = Self::flag_faults(&text),
                _ => {}
            }
        }
        if faults.is_empty() {
            faults.push(problem.reason.clone());
        }
        faults
            .into_iter()
            .map(|fault| Finding::problem(&id.1, format!("{fault}{owner}")))
            .collect()
    }

    fn flag_faults(text: &str) -> Vec<String> {
        let flags = match Flags::from_yaml_noting(text) {
            Ok((flags, _)) => flags,
            Err(error) => return vec![told(&error)],
        };
        let lines = Flags::lines(text);
        validate_flag_file(&flags)
            .into_iter()
            .map(|finding| {
                let what = match &finding.kind {
                    // the text of the query reader can repeat what the query compares with
                    FindingKind::InvalidQuery(_) => "invalid query".to_owned(),
                    kind => kind.to_string(),
                };
                let line = lines
                    .get(&finding.flag)
                    .map_or_else(String::new, |line| format!("line {line}: "));
                format!("{line}{}.{}: {what}", finding.flag, finding.path)
            })
            .collect()
    }

    /// The warnings of a file that was read.
    async fn notes(&self, id: &ObjectId, of: &str) -> Vec<Finding> {
        let Some(text) = self.text_of(id).await else {
            return Vec::new();
        };
        if of == "segments" {
            return SegmentsDocument::from_yaml_noting(&text)
                .map_or_else(|_| Vec::new(), |(_, keys)| unknown(&id.1, &keys).collect());
        }
        let Ok((flags, keys)) = Flags::from_yaml_noting(&text) else {
            return Vec::new();
        };
        let left_out = flags.0.iter().filter(|(_, flag)| {
            flag.span_attributes.as_ref().is_some_and(|lists| {
                lists
                    .request_headers
                    .iter()
                    .any(|header| check_span_header(header, &self.refused_span_headers).is_err())
            })
        });
        unknown(&id.1, &keys)
            .chain(left_out.map(|(key, _)| {
                Finding::warning(
                    &id.1,
                    format!("the flag {key} is left out: it asks for a refused span header"),
                )
            }))
            .collect()
    }
}
