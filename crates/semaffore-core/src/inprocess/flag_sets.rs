//! The in-process forms of one [`FlagSetState`].

use super::held::Held;
use super::{
    Builds, Captured, Configuration, EncodeError, FNV_OFFSET, FlagChange, InProcess, Kind,
    SegmentUse, change_of, mix_number, mix_text, shared, wide_refusal,
};
use crate::state::FlagSetState;
use crate::state::SegmentsHandle;
use std::collections::BTreeSet;
use std::sync::Arc;

impl FlagSetState {
    /// The names of the segments that the rules of a flag use, sorted, each once; none for a flag that uses none.
    pub(super) fn segment_names(&self, flag: &str) -> Option<Vec<String>> {
        let mut names: Vec<String> = self
            .terms
            .get(flag)?
            .iter()
            .map(|term| term.name.clone())
            .collect();
        names.sort_unstable();
        names.dedup();
        (!names.is_empty()).then_some(names)
    }

    /// The hash of the segments a flag uses: another one when the definition or a written member of one changes. None
    /// for a flag that uses none and for a flag set without a segments file. With in-process evaluation on, the loaded
    /// members of a snapshot segment count too.
    pub(super) fn segment_signature(&self, flag: &str, held: &Held) -> Option<u64> {
        let segments = self.segments_of(flag)?;
        let names = self.segment_names(flag)?;
        Some(names.iter().fold(FNV_OFFSET, |sum, name| {
            let hash = segments.definition(name).map_or(0, |known| known.hash);
            let hash = held
                .hash(segments, name)
                .map_or(hash, |members| mix_number(hash, members));
            mix_number(mix_text(sum, name), hash)
        }))
    }

    /// The signature that a side of a change takes (semaphore `flagSignatures`): the members that the publication
    /// captured count.
    pub(crate) fn told_signature(&self, flag: &str, captured: Option<&Captured>) -> Option<u64> {
        captured.map_or_else(
            || self.definition_signature(flag),
            |captured| self.segment_signature(flag, &captured.held),
        )
    }

    /// The signature of the definitions alone, which the tag of the content takes.
    pub(crate) fn definition_signature(&self, flag: &str) -> Option<u64> {
        self.segment_signature(flag, &Held::none())
    }

    /// The answer of the flag change route, made by the first call; `in_process` as `server.inProcessEvaluation` says,
    /// none while it is off.
    ///
    /// # Errors
    /// [`EncodeError`] when a flag has no JSON form.
    ///
    /// # Examples
    ///
    /// ```
    /// use std::sync::Arc;
    ///
    /// use semaffore_core::RuleFailureLog;
    /// use semaffore_core::FlagSetState;
    ///
    /// let set = FlagSetState::shared(
    ///     "a".to_owned(),
    ///     Vec::new(),
    ///     Default::default(),
    ///     "1".to_owned(),
    ///     Arc::new(RuleFailureLog::new(Default::default())),
    /// );
    /// let change = set.flag_change(None).expect("no flag to encode");
    /// assert!(change.body.starts_with(b"{\"flags\":{},\"hash\":"));
    /// ```
    pub fn flag_change(
        &self,
        in_process: Option<&InProcess>,
    ) -> Result<Arc<FlagChange>, EncodeError> {
        self.forms.form(
            self,
            in_process.map(|on| &on.limits),
            |made| &made.change,
            |held| change_of(self, held).map(Arc::new),
        )
    }

    /// The flag configuration, made by the first call and again once a snapshot segment holds other members: a relay has
    /// one `in_process`.
    ///
    /// # Errors
    /// [`EncodeError`] when a flag has no JSON form.
    ///
    /// # Examples
    ///
    /// ```
    /// use std::sync::Arc;
    ///
    /// use semaffore_core::InProcess;
    /// use semaffore_core::RuleFailureLog;
    /// use semaffore_core::FlagSetState;
    ///
    /// let set = FlagSetState::shared(
    ///     "a".to_owned(),
    ///     Vec::new(),
    ///     Default::default(),
    ///     "1".to_owned(),
    ///     Arc::new(RuleFailureLog::new(Default::default())),
    /// );
    /// let configuration = set.flag_configuration(&InProcess::default()).expect("no flag to encode");
    /// assert_eq!(&*configuration.body(&[]).0, b"{\"flags\":{}}\n");
    /// ```
    pub fn flag_configuration(
        &self,
        in_process: &InProcess,
    ) -> Result<Arc<Configuration>, EncodeError> {
        let make = |held: &Held| Configuration::new(self, in_process, held).map(Arc::new);
        let limits = Some(&in_process.limits);
        let kept = self
            .forms
            .form(self, limits, |made| &made.configuration, make)?;
        if kept.enrichment == in_process.enrichment {
            return Ok(kept);
        }
        make(&Held::now(self, limits))
    }

    /// [`Self::flag_change`] for a caller that must not do the work itself: the answer that is there, or the one of the
    /// job that `make` gives, which calls [`Self::flag_change`] on a blocking thread of the tokio runtime. At most one
    /// such job runs at a time for this flag set, whatever the number of callers and whether or not they wait for it to
    /// end; `builds` owns it. A caller that finds a job under way does not take an answer of members older than those of
    /// its call, and waits for one more job at most.
    ///
    /// # Errors
    /// [`EncodeError`] as the job answers it, and when it panics.
    ///
    /// # Examples
    ///
    /// ```
    /// use std::sync::Arc;
    ///
    /// use semaffore_core::Builds;
    /// use semaffore_core::RuleFailureLog;
    /// use semaffore_core::FlagSetState;
    ///
    /// # #[tokio::main(flavor = "current_thread")]
    /// # async fn main() {
    /// let set = Arc::new(FlagSetState::shared(
    ///     "a".to_owned(),
    ///     Vec::new(),
    ///     Default::default(),
    ///     "1".to_owned(),
    ///     Arc::new(RuleFailureLog::new(Default::default())),
    /// ));
    /// let own = Arc::clone(&set);
    /// let change = set.flag_change_once(&Builds::default(), None, || move || own.flag_change(None)).await;
    /// assert_eq!(change.map(|change| change.tag.clone()), set.flag_change(None).map(|change| change.tag.clone()));
    /// # }
    /// ```
    pub async fn flag_change_once<J>(
        &self,
        builds: &Builds,
        in_process: Option<&InProcess>,
        make: impl FnOnce() -> J + Send,
    ) -> Result<Arc<FlagChange>, EncodeError>
    where
        J: FnOnce() -> Result<Arc<FlagChange>, EncodeError> + Send + 'static,
    {
        let limits = in_process.map(|on| &on.limits);
        let current = || self.forms.ready(limits, |made| &made.change);
        if let Some(ready) = current() {
            return ready;
        }
        let owned = (self.forms.kept(), builds);
        shared(owned, |kept| &kept.change, current, make).await
    }

    /// [`Self::flag_configuration`] as [`Self::flag_change_once`] does it for the change.
    ///
    /// # Errors
    /// [`EncodeError`] as the job answers it, and when it panics.
    ///
    /// # Examples
    ///
    /// ```
    /// use std::sync::Arc;
    ///
    /// use semaffore_core::{Builds, InProcess};
    /// use semaffore_core::RuleFailureLog;
    /// use semaffore_core::FlagSetState;
    ///
    /// # #[tokio::main(flavor = "current_thread")]
    /// # async fn main() {
    /// let set = Arc::new(FlagSetState::shared(
    ///     "a".to_owned(),
    ///     Vec::new(),
    ///     Default::default(),
    ///     "1".to_owned(),
    ///     Arc::new(RuleFailureLog::new(Default::default())),
    /// ));
    /// let (own, shown) = (Arc::clone(&set), InProcess::default());
    /// let job = || {
    ///     let shown = shown.clone();
    ///     move || own.flag_configuration(&shown)
    /// };
    /// let made = set.flag_configuration_once(&Builds::default(), &shown, job).await;
    /// assert!(made.is_ok());
    /// # }
    /// ```
    pub async fn flag_configuration_once<J>(
        &self,
        builds: &Builds,
        in_process: &InProcess,
        make: impl FnOnce() -> J + Send,
    ) -> Result<Arc<Configuration>, EncodeError>
    where
        J: FnOnce() -> Result<Arc<Configuration>, EncodeError> + Send + 'static,
    {
        let current = || {
            let ready = self
                .forms
                .ready(Some(&in_process.limits), |made| &made.configuration)?;
            // one of another enrichment is not the answer for this caller
            ready
                .ok()
                .filter(|made| made.enrichment == in_process.enrichment)
                .map(Ok)
        };
        if let Some(ready) = current() {
            return ready;
        }
        let owned = (self.forms.kept(), builds);
        shared(owned, |kept| &kept.configuration, current, make).await
    }

    /// The snapshot segments whose first load would let a flag be served with its members: those of the served flags
    /// that may have their segments written into their rules. It reads the definitions alone and writes no rule.
    pub(super) fn awaitable(&self) -> Box<[(SegmentsHandle, String)]> {
        let Some(handle) = self.segments.as_ref().filter(|_| !self.api_keys.is_empty()) else {
            return Box::default();
        };
        let mut names = BTreeSet::new();
        for (key, prepared) in self.flags.iter() {
            let Some(used) = self
                .segment_names(key)
                .map(|names| SegmentUse::new(names, self.segments_of(key), false))
            else {
                continue;
            };
            // semaphore also waits for a flag that no load can serve (a JSON Logic or nested query, a rejected segment
            // beside this one); a lookup segment and an undefined name alone end the wait
            let undefined = used
                .names
                .iter()
                .any(|name| handle.0.definition(name).is_none());
            if used.kind == Kind::Lookup || undefined || wide_refusal(prepared.flag()).is_some() {
                continue;
            }
            names.extend(
                used.names
                    .into_iter()
                    .filter(|name| handle.0.writable(name).is_ok()),
            );
        }
        names
            .into_iter()
            .map(|name| (handle.clone(), name))
            .collect()
    }

    /// Computes what [`Self::awaited_snapshots`] looks at, so that no probe does.
    pub(crate) fn prepare_awaited(&self) {
        self.awaited.0.get_or_init(|| self.awaitable());
    }

    /// How many snapshot segments the readiness waits for: those whose first load would let the configuration serve a
    /// flag with their members, unless the dial of their store has failed. It makes no configuration: what it looks at
    /// was computed when the flag set went into a snapshot.
    ///
    /// # Examples
    ///
    /// ```
    /// use std::sync::Arc;
    ///
    /// use semaffore_core::RuleFailureLog;
    /// use semaffore_core::FlagSetState;
    ///
    /// let set = FlagSetState::shared(
    ///     "a".to_owned(),
    ///     Vec::new(),
    ///     Default::default(),
    ///     "1".to_owned(),
    ///     Arc::new(RuleFailureLog::new(Default::default())),
    /// );
    /// assert_eq!(set.awaited_snapshots(), 0);
    /// ```
    #[must_use]
    pub fn awaited_snapshots(&self) -> usize {
        self.awaited.0.get().map_or(0, |awaitable| {
            awaitable
                .iter()
                .filter(|(segments, name)| {
                    let unloaded = segments.0.held_members(name);
                    unloaded.is_some_and(|members| members.is_none()) && segments.0.is_awaited(name)
                })
                .count()
        })
    }
}
