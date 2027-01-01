//! What a failed listing or read makes of a flag set.

use super::super::Child;
use super::super::FileKind;
use super::super::Loader;
use super::super::NO_SOURCE;
use super::super::NO_YAML;
use super::super::NotListed;
use super::super::Owner;
use super::super::SetAnswer;
use super::super::SetDef;
use super::super::SetRead;
use super::super::Standing;
use super::super::build::BuildState;
use super::super::child_label;
use super::super::label;
use super::super::set_file::Refused;
use super::{Problem, ProblemKind, told_as};
use crate::lanes::Listing;
use crate::lanes::Missed;
use crate::loader::ObjectId;
use semaffore_config::SetFile;
use semaffore_core::FileStates;
use semaffore_core::IncompleteSource;
use semaffore_core::InvalidFile;
use semaffore_core::MAX_SET_FILE_BYTES;
use semaffore_core::ObjectInfo;
use semaffore_core::PlaceReport;
use semaffore_core::SourceError;
use std::collections::BTreeMap;
use std::collections::BTreeSet;
use std::sync::Arc;

impl Loader {
    /// A problem of a flag set file itself.
    pub(in crate::loader) fn note_set(
        &mut self,
        id: &ObjectId,
        kind: ProblemKind,
        reason: String,
        kept: bool,
    ) {
        self.note(
            label(id),
            Problem {
                kind,
                reason,
                child: false,
                kept,
                flag_set: None,
                owner: None,
                prefix_of: None,
                object: Some((FileKind::Set, id.clone())),
            },
        );
    }

    /// semaphore `ratelimit.ErrRateLimited` as `failPrefix` writes it.
    pub(in crate::loader) fn limit_reached(&self, connection: &str) -> String {
        let limit = self.sources.get(connection).and_then(|s| s.request_limit());
        format!(
            "{}: connection {connection:?} allows {} requests per second",
            semaffore_core::REFUSED,
            limit.unwrap_or_default()
        )
    }

    /// semaphore `resolvePrefix`, `failPrefix`: an entry that cannot be listed is a problem of its flag set file,
    /// whatever last content stands in (a key: see [`Loader::key_reads`]). It goes to the problems directly: how the
    /// flag set is built does not depend on it. `prefix` is why the listing of a `prefix:` entry failed; semaphore
    /// names such an entry by its kind alone.
    pub(in crate::loader) fn note_unlisted_entry(
        &mut self,
        owner: &Owner<'_>,
        of: &'static str,
        id: &ObjectId,
        (prefix, kept): (Option<&SourceError>, bool),
    ) {
        let reason = match prefix {
            // semaphore `failPrefix`
            Some(SourceError::Denied | SourceError::ListingDenied { .. }) => {
                "the store refuses to list a prefix (denied)".to_owned()
            }
            Some(SourceError::Throttled) => self.limit_reached(&id.0),
            Some(_) => "the store cannot list a prefix now (error)".to_owned(),
            None if self.starting.cut_key(&id.0, &id.1) => SourceError::StartCut.to_string(),
            None => "the store cannot list an entry now".to_owned(),
        };
        let problem = Problem {
            kind: ProblemKind::Unreadable,
            reason,
            child: false,
            kept,
            flag_set: Some(owner.set_name.to_owned()),
            owner: Some(owner.set_label.to_owned()),
            prefix_of: prefix.map(|_| of),
            object: None,
        };
        let name = child_label(owner, of, id);
        self.pass.unlisted_problems.insert(name.clone());
        self.pass.problems.entry(name).or_insert(problem);
    }

    /// A problem of a file that a flag set file names.
    pub(in crate::loader) fn note_child(
        &mut self,
        owner: &Owner<'_>,
        Child { of, id }: Child<'_>,
        problem: (ProblemKind, String),
        kept: bool,
    ) {
        self.note(
            child_label(owner, of.word(), id),
            Problem {
                kind: problem.0,
                reason: problem.1,
                child: true,
                kept,
                flag_set: Some(owner.set_name.to_owned()),
                owner: Some(owner.set_label.to_owned()),
                prefix_of: None,
                object: Some((of, id.clone())),
            },
        );
    }

    /// An oversized flag set file is refused like an unusable one, the store is not in trouble (semaphore). The flag
    /// set keeps what it served.
    pub(in crate::loader) fn refuse_oversized_set(
        &mut self,
        id: ObjectId,
        info: &ObjectInfo,
        previous: Option<Arc<SetFile>>,
        failures: &mut usize,
    ) -> SetAnswer {
        let first = self
            .set_files
            .get(&id)
            .is_none_or(|c| c.refused_read() != Some(&info.version));
        if first {
            *failures = failures.saturating_add(1);
            self.pass.refusal_failures = self.pass.refusal_failures.saturating_add(1);
        }
        let (_, reason) = self.judge_read_error(&SourceError::TooLarge, MAX_SET_FILE_BYTES);
        let kept = previous.is_some();
        self.objects.refuse_set(&id, reason.clone());
        let shown = self.serves_from(&id);
        self.note_set(&id, ProblemKind::Oversized, reason, shown);
        let read = if kept { SetRead::Held } else { SetRead::Fine };
        let now = Refused {
            read: info.version.clone(),
            last_good: previous.clone(),
            claims_only: None,
            revoked: false,
        };
        self.set_files.read_refused(id, info.version.clone(), now);
        SetAnswer::new(previous, read)
    }

    pub(in crate::loader) fn judge_read_error(
        &mut self,
        err: &SourceError,
        limit: u64,
    ) -> (ProblemKind, String) {
        if matches!(err, SourceError::Throttled) {
            // stopped by the request limit: the pass is partial, nobody is judged
            (self.pass.incomplete, self.pass.missed) = (true, Missed::Place);
        }
        self.pass.failed_otherwise |= !matches!(err, SourceError::Waiting { .. });
        let kind = match err {
            SourceError::TooLarge => ProblemKind::Oversized,
            SourceError::Empty => ProblemKind::Empty,
            SourceError::NotFound
            | SourceError::BadKey
            | SourceError::RootUnavailable
            | SourceError::Denied
            | SourceError::ListingDenied { .. }
            | SourceError::Throttled
            | SourceError::StillRunning(_)
            | SourceError::NotStarted
            | SourceError::StartCut
            | SourceError::Waiting { .. }
            | SourceError::Failed { .. }
            | SourceError::Unseen { .. } => ProblemKind::Unreadable,
        };
        // semaphore: `the object is over N bytes`
        let reason = match err {
            SourceError::TooLarge => format!("the object is over {limit} bytes"),
            // semaphore's words of a problem; the answer's code and message are told by the listing's own line
            SourceError::ListingDenied { .. } => SourceError::Denied.to_string(),
            SourceError::NotFound
            | SourceError::BadKey
            | SourceError::Empty
            | SourceError::RootUnavailable
            | SourceError::Denied
            | SourceError::Throttled
            | SourceError::StillRunning(_)
            | SourceError::NotStarted
            | SourceError::StartCut
            | SourceError::Waiting { .. }
            | SourceError::Failed { .. }
            | SourceError::Unseen { .. } => err.to_string(),
        };
        (kind, reason)
    }

    /// The set source at `index` could not list its flag set files.
    pub(in crate::loader) fn note_place_failure(&mut self, index: usize, err: &SourceError) {
        self.pass.listing = Listing::Failed;
        let place = self
            .cfg
            .set_sources
            .get(index)
            .map(|spec| (spec.connection.clone(), spec.prefix.clone()));
        if let Some((connection, part)) = place {
            self.note_listing_failure(&connection, &part, err, false);
        }
    }

    /// A listing that failed, of a place or of an `entry` of a flag set: nobody is judged by the pass.
    pub(in crate::loader) fn note_listing_failure(
        &mut self,
        connection: &str,
        part: &str,
        err: &SourceError,
        entry: bool,
    ) {
        self.pass.incomplete = true;
        self.pass.failed_otherwise |= !matches!(err, SourceError::Waiting { .. });
        // semaphore takes the `HeadObject` of a named key for a part of its read: a key the start bound cut is an
        // object that took too long, not a place that could not be listed
        if matches!(err, SourceError::StartCut) {
            if self.starting.cut_key(connection, part) {
                return;
            }
            self.starting.listing_was_cut();
        }
        let code = match err {
            SourceError::NotFound | SourceError::BadKey => "unresolved",
            SourceError::Throttled => "refused",
            SourceError::Failed { .. }
            | SourceError::Waiting { .. }
            | SourceError::Unseen { .. }
            | SourceError::StillRunning(_)
            | SourceError::NotStarted
            | SourceError::StartCut
            | SourceError::RootUnavailable
            | SourceError::Denied
            | SourceError::ListingDenied { .. }
            | SourceError::Empty
            | SourceError::TooLarge => "unavailable",
        };
        let place = IncompleteSource {
            source: format!("{connection}/{part}"),
            code,
            detail: err.to_string(),
        };
        if entry {
            self.pass.unlisted_entries.push(place.clone());
        } else {
            self.pass.missed = Missed::Place;
        }
        self.pass.unlisted.push(place);
        self.pass
            .listing_failures
            .push((connection.to_owned(), err.to_string()));
    }

    /// Decide how `/info` lists what is wrong with the flag set of `def`: its flag set file once, or each of its unusable
    /// files by itself. Every build is judged here, one that the request limit cut too.
    ///
    /// The rule of semaphore v1.16.0 (`internal/relay/flagdata`): the files are listed one by one only when the version
    /// of the flag set file that is there now is built and served (`claims.go` `pick`: `chosen == unt.cur`), else the
    /// flag set file is listed once. There is no such version (`variant.go` `variantOf`, `finish`; `consumer.go`
    /// `onSet`, `onUnreadable`) when
    /// - the flag set file itself is not read and usable now (it cannot be read, or its keys are not valid);
    /// - a prefix it names cannot be listed (`polling/pass.go` `failPrefix`);
    /// - a segments file of it never loaded;
    /// - none of its files, flag files and segments files each counted, is read and valid now. A file that was read
    ///   before and has not changed is read; a last good content that stands in for a broken file is not;
    /// - no flag file is there to serve, read or held. A segments file is none.
    ///
    /// So a segments file that reads keeps the version of a flag set whose flag files are all broken but held, and they
    /// are listed one by one. This relay also serves no flag set for the first time before the first read of each file it
    /// names has ended.
    pub(in crate::loader) fn judge_listing(&mut self, def: &SetDef, build: &BuildState) {
        let never_served = self.sets.state(&def.name).is_none();
        let once = def.standing != Standing::Current
            || build.lacks.unlisted != NotListed::No
            || build.lacks.segments
            || (build.fresh_flags == 0 && build.fresh_segments == 0)
            || build.lacks.flag_file
            || (build.lacks.unread && never_served);
        if once {
            self.pass.told_whole.insert(def.label.clone());
        }
    }

    /// A segments file never loaded: the flag set file fails as a whole, with the first problem of its files as the
    /// reason, and the problems of its files are not told one by one (semaphore: `Consumer.variantOf` returns the
    /// first problem and drops the rest, `firstReason` words it).
    /// Whether the flag set that was just built is not to be served, and the line that says so. Nothing to serve is one
    /// reason: no flag file is readable now and none is held (`Consumer.finish`: a flag set needs at least one source,
    /// a segments file does not count).
    pub(in crate::loader) fn judge_whole(
        &mut self,
        def: &SetDef,
        had_problem: bool,
        build: &BuildState,
    ) -> bool {
        let none_fresh = had_problem && build.fresh_flags == 0 && build.fresh_segments == 0;
        // a flag set that serves nothing yet and has no readable file fails as a whole in the log; the wording of a
        // set that keeps its last good version is not compared with semaphore yet
        let never_served = self.sets.state(&def.name).is_none();
        let listing = build.lacks.unlisted;
        let unlisted = listing != NotListed::No && self.held_of(def).is_none();
        // A flag set that has never been served is served whole or not at all: it waits for every file it names to be
        // read once. A flag set that is already served keeps moving: a new file whose first read has not ended is left
        // out until it reads, as semaphore leaves it out, and every other change of the set goes live.
        let unread = build.lacks.unread && never_served;
        if build.lacks.segments
            || unread
            || unlisted
            || (none_fresh && never_served)
            || (build.lacks.flag_file && (never_served || !had_problem))
        {
            let none = if build.other_format {
                NO_YAML
            } else {
                NO_SOURCE
            };
            let no_flag_file = build.lacks.flag_file.then_some(none);
            self.fail_set_whole(def, no_flag_file, listing != NotListed::No);
        }
        // semaphore keeps the whole last good version while a prefix cannot be listed, whatever the last listing named
        build.lacks.segments
            || unread
            || build.lacks.flag_file
            || listing == NotListed::Prefix
            || none_fresh
            || unlisted
    }

    /// `no_flag_file` says why there is no flag file, when that is what the set lacks.
    pub(in crate::loader) fn fail_set_whole(
        &mut self,
        def: &SetDef,
        no_flag_file: Option<&str>,
        unlisted: bool,
    ) {
        let prefix = format!("{} / ", def.label);
        let first = self
            .pass
            .problems
            .iter()
            .find(|(file, _)| file.starts_with(&prefix))
            .map(|(file, problem)| {
                let name = file.strip_prefix(&prefix).unwrap_or(file);
                format!("{}: {}", problem.prefix_of.unwrap_or(name), problem.reason)
            });
        let dropped = self
            .pass
            .problems
            .iter()
            .filter(|(file, _)| file.starts_with(&prefix))
            .map(|(file, problem)| (file.clone(), problem.clone()))
            .collect::<Vec<_>>();
        self.pass.collapsed.insert(def.label.clone(), dropped);
        self.pass
            .problems
            .retain(|file, _| !file.starts_with(&prefix));
        // the flag set file takes the place of its files, also of an entry that could not be listed
        if self
            .pass
            .unlisted_problems
            .iter()
            .any(|file| file.starts_with(&prefix))
        {
            self.pass.unlisted_problems.insert(def.label.clone());
        }
        let reason = first.or_else(|| {
            no_flag_file.map(|why| {
                format!(
                    "flag set: flagspec: invalid document: documents[0].flagSets[0].sources: {why}"
                )
            })
        });
        // semaphore: a flag set with an entry that could not be listed is an unusable one too
        let unlisted = unlisted.then(|| "the objects could not be listed".to_owned());
        let found = reason
            .map(|reason| (ProblemKind::Invalid, reason))
            .or_else(|| unlisted.map(|reason| (ProblemKind::Unreadable, reason)));
        if let Some((kind, reason)) = found {
            let kept = self.held_of(def).is_some();
            self.note(
                def.label.clone(),
                Problem {
                    kind,
                    reason,
                    child: false,
                    kept,
                    flag_set: Some(def.name.clone()),
                    owner: None,
                    prefix_of: None,
                    object: None,
                },
            );
        }
    }

    /// The first listing that failed, in the words of its log line.
    pub(in crate::loader) fn listing_failure(&self) -> Option<String> {
        let first = self.pass.listing_failures.first();
        first.map(|(connection, text)| format!("cannot list {connection}: {text}"))
    }

    /// The states of the files that have a problem, each file once however many flag sets name it.
    pub(in crate::loader) fn file_states(&self) -> FileStates {
        let mut states = FileStates::default();
        let mut seen: BTreeSet<&ObjectId> = BTreeSet::new();
        for problem in self.pass.problems.values() {
            // an entry that cannot be listed is not a file
            let Some((_, id)) = &problem.object else {
                continue;
            };
            if !seen.insert(id) {
                continue;
            }
            let count = if problem.kind.is_invalid() || problem.kind == ProblemKind::Empty {
                &mut states.invalid
            } else if problem.kept {
                &mut states.stale
            } else {
                &mut states.missing
            };
            *count = count.saturating_add(1);
            states.kept = states.kept.saturating_add(usize::from(problem.kept));
        }
        states
    }

    /// What is wrong with the files of this place.
    pub(in crate::loader) fn place_report(&self) -> PlaceReport {
        let mut invalid: BTreeMap<&str, InvalidFile> = BTreeMap::new();
        for (name, problem) in &self.pass.problems {
            // semaphore `fileProblem`: a flag set that is served lists each of its unusable files by itself
            // an entry that could not be listed is no child: it stays under its flag set file
            let set_file = problem
                .owner
                .as_ref()
                .filter(|owner| problem.child && !self.pass.told_whole.contains(*owner));
            let (file, reason) = if set_file.is_some() {
                (name.as_str(), problem.reason.clone())
            } else {
                told_as(name, problem)
            };
            // semaphore `claims.go`: a flag set file whose new content is not built says what its flag set serves, not what the
            // broken file does; a file that only cannot be read stays as it is told (the differential rows)
            let whole = problem
                .owner
                .as_deref()
                .filter(|_| problem.child && set_file.is_none() && problem.kind.is_invalid());
            invalid.entry(file).or_insert_with(|| InvalidFile {
                file: file.to_owned(),
                reason,
                kept_previous: whole.map_or(problem.kept, |owner| self.serves_label(owner)),
                set_file: set_file.cloned(),
            });
        }
        PlaceReport {
            start_cut: self.starting.any().then(|| self.starting.silent()),
            listing_error: self.listing_failure(),
            started: self.started,
            objects: Vec::new(),
            states: self.file_states(),
            invalid_count: invalid.len(),
            invalid: invalid.into_values().collect(),
            incomplete: self.pass.unlisted.clone(),
            incomplete_entries: self.pass.unlisted_entries.clone(),
            unread_files: self.pass.unread_files.clone(),
            unread_connections: self.unread.trouble().collect(),
            // the merge of the places says these
            ..PlaceReport::default()
        }
    }
}
