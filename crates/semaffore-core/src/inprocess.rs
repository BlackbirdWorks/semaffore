//! What the in-process providers read of a flag set: the hashes that tell a change, and the flag configuration (port of
//! semaphore `flagruntime/flagview.go`, `hash.go` and `flagdef/wide_numbers.go`).
//!
//! Both are made by the first request that asks for them and live as long as the state of the flag set. An evaluation
//! never touches them, and the configuration is not made at all while its route is off.
//!
//! With in-process evaluation on, both follow the members of the loaded snapshot segments: the first request after a
//! segment got other members makes them again. That work is CPU-bound, so a server hands it to a blocking thread
//! ([`FlagSetState::flag_change_once`], [`FlagSetState::flag_configuration_once`]): requests that find it under way wait
//! without a thread, and one that comes after many changes makes only the newest.

mod held;
mod inline;

use std::borrow::Cow;
use std::collections::{BTreeMap, BTreeSet};
use std::ops::Range;
use std::sync::{Arc, Mutex, MutexGuard, OnceLock, PoisonError};

use arc_swap::ArcSwapOption;
use semaffore_config::{Flag, Mode, Rule, ScheduledStep, Variations, gojson};
use semaffore_eval::schedule::with_due_steps;
use semaffore_rules::{go_quoted, number_literals};
use serde::Serialize;
use serde_json::{Map, Value};
use sha1::{Digest as _, Sha1};
use thiserror::Error;
use tokio::sync::watch;
use tokio::task::JoinSet;

use held::{Held, Seen};
use inline::Inliner;

pub use inline::InlineLimits;

use crate::changes::ToldFlag;
use crate::segments::Segments;
use crate::state::{FlagSetState, SegmentsHandle};
use crate::text::hex;

const FNV_OFFSET: u64 = 0xcbf2_9ce4_8422_2325;
const FNV_PRIME: u64 = 0x0000_0100_0000_01b3;
const FNV32_OFFSET: u32 = 0x811c_9dc5;
const FNV32_PRIME: u32 = 0x0100_0193;

const CONFIG_SCHEME: &str = "config-v2";
const REFUSED_FORM: &str = "in-process-refused-v3";
const INLINED_FORM: &str = "in-process-inlined-v2";
/// The metadata key that holds why a flag is not served to an in-process provider.
const REFUSED_KEY: &str = "semaphore_in_process_refused";

const GENERIC_REFUSAL: &str = "the flag uses segments, which an in-process provider cannot evaluate; evaluate it on the relay";
const SNAPSHOT_REFUSAL: &str = "the flag uses a snapshot segment, which an in-process provider cannot evaluate; evaluate it on the relay";
const LOOKUP_REFUSAL: &str = "the flag uses a lookup segment, which needs remote evaluation (an in-process provider cannot ask the store); evaluate it on the relay";
const PUBLIC_REFUSAL: &str = "the flag uses segments and is in a public flag set (a flag set without an API key): the segment members are never written into its rules; evaluate it on the relay";
const WIDE_REFUSAL: &str = "the flag holds an integer outside the 32-bit range (-2147483648 to 2147483647), which an in-process client built for 32 bits reads wrongly; evaluate it on the relay; the number is in: ";

/// A flag or an enrichment that has no JSON form.
#[derive(Debug, Clone, PartialEq, Eq, Error)]
#[error("the flags have no JSON form")]
pub struct EncodeError;

fn encode(value: &impl Serialize) -> Result<Vec<u8>, EncodeError> {
    gojson::to_vec(value).map_err(|_| EncodeError)
}

/// 64-bit FNV-1a, continued from `sum`.
fn mix(sum: u64, bytes: &[u8]) -> u64 {
    bytes.iter().fold(sum, |sum, byte| {
        (sum ^ u64::from(*byte)).wrapping_mul(FNV_PRIME)
    })
}

/// A text and its end, so that two texts in a row are not one longer text.
fn mix_text(sum: u64, text: &str) -> u64 {
    mix(mix(sum, text.as_bytes()), &[0xff])
}

fn mix_number(sum: u64, number: u64) -> u64 {
    mix(sum, &number.to_le_bytes())
}

/// 32-bit FNV-1a, continued from `sum`.
fn mix32(sum: u32, bytes: &[u8]) -> u32 {
    bytes.iter().fold(sum, |sum, byte| {
        (sum ^ u32::from(*byte)).wrapping_mul(FNV32_PRIME)
    })
}

/// The hash of a segment definition, its members included.
pub(crate) fn definition_hash(definition: &semaffore_config::SegmentDefinition) -> u64 {
    // a definition always has a JSON form; the name still tells the segment
    let text = encode(definition).unwrap_or_else(|_| definition.name.clone().into_bytes());
    mix(FNV_OFFSET, &text)
}

/// The answer of the flag change route: the body, and the tag of the body.
#[derive(Debug)]
pub struct FlagChange {
    /// `{"flags":{...},"hash":n}` and a line end.
    pub body: Arc<[u8]>,
    /// The `ETag`, quotes included.
    pub tag: String,
}

/// The enrichment that the configuration shows: the configured one, without the environment that the evaluations add.
///
/// # Examples
///
/// ```
/// use semaffore_core::inprocess::ShownEnrichment;
///
/// assert_eq!(ShownEnrichment::new(&serde_json::Map::new()), Ok(ShownEnrichment::default()));
/// ```
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ShownEnrichment {
    /// Its JSON text; none when there is nothing to show.
    json: Option<Vec<u8>>,
    id: u64,
}

impl Default for ShownEnrichment {
    fn default() -> Self {
        Self {
            json: None,
            id: mix(FNV_OFFSET, b"null"),
        }
    }
}

impl ShownEnrichment {
    /// The enrichment of `configured` (`evaluation.contextEnrichment`).
    ///
    /// # Errors
    /// [`EncodeError`] when it has no JSON form.
    pub fn new(configured: &Map<String, Value>) -> Result<Self, EncodeError> {
        if configured.is_empty() {
            return Ok(Self::default());
        }
        let json = encode(configured)?;
        Ok(Self {
            id: mix(FNV_OFFSET, &json),
            json: Some(json),
        })
    }
}

/// What `server.inProcessEvaluation` says of the flags that the in-process providers read.
///
/// # Examples
///
/// ```
/// use semaffore_core::inprocess::InProcess;
///
/// assert_eq!(InProcess::default().limits.segment_ids, 1000);
/// ```
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct InProcess {
    /// The enrichment that the configuration shows.
    pub enrichment: ShownEnrichment,
    /// The bounds of the segments that are written into the rules.
    pub limits: InlineLimits,
}

/// How a flag of the configuration uses segments.
#[derive(Debug)]
struct SegmentUse {
    /// Sorted, each once.
    names: Vec<String>,
    kind: Kind,
    /// Why it is refused whatever the segments hold.
    fixed: Option<&'static str>,
    /// One of them is in a store, or nothing defines it.
    remote: bool,
}

/// How a flag with segments is served.
#[derive(Debug)]
enum Form {
    /// With the members in its rules; the signature of its segments.
    Written(u64),
    Refused(Cow<'static, str>),
}

/// The kind of the segments of a flag; of several the last one here counts.
#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord)]
enum Kind {
    Generic,
    Snapshot,
    Lookup,
}

impl Kind {
    const fn code(self) -> u64 {
        match self {
            Self::Generic => 0,
            Self::Snapshot => 1,
            Self::Lookup => 2,
        }
    }

    const fn refusal(self) -> &'static str {
        match self {
            Self::Generic => GENERIC_REFUSAL,
            Self::Snapshot => SNAPSHOT_REFUSAL,
            Self::Lookup => LOOKUP_REFUSAL,
        }
    }
}

impl SegmentUse {
    fn new(names: Vec<String>, segments: Option<&Arc<Segments>>, public: bool) -> Self {
        let mut kind = Kind::Generic;
        let (mut remote, mut unserved, mut unresolved) = (false, false, false);
        for name in &names {
            let definition = segments.and_then(|segments| segments.definition(name));
            match definition.map(|definition| definition.mode) {
                Some(None) => continue,
                Some(Some(Mode::Snapshot)) => kind = kind.max(Kind::Snapshot),
                Some(Some(Mode::Lookup)) => kind = Kind::Lookup,
                None => unresolved = true,
            }
            remote = true;
            unserved |= segments.is_some_and(|segments| segments.is_rejected(name));
        }
        let fixed = if unserved || unresolved || kind == Kind::Lookup {
            Some(kind.refusal())
        } else {
            public.then_some(PUBLIC_REFUSAL)
        };
        Self {
            names,
            kind,
            fixed,
            remote,
        }
    }

    /// Does only the relay evaluate the flag? A static segment over a bound does not say so, as in semaphore.
    const fn needs_server(&self, form: &Form) -> bool {
        self.fixed.is_some() || (self.remote && matches!(form, Form::Refused(_)))
    }
}

/// What the tag of the configuration takes from a flag, and where its member is in the body.
#[derive(Debug)]
struct Entry {
    /// `"key":{...}` in the body that lists every flag.
    member: Range<usize>,
    /// The definition of the flag in the body, without its closing brace and the two members of segments.
    definition: Range<usize>,
    /// The hash of the flag as it was loaded.
    plain: u64,
    /// Why its numbers are refused.
    wide: Option<String>,
    segments: Option<(SegmentUse, Form)>,
}

impl Entry {
    fn mix_into(&self, sum: u64, key: &str) -> u64 {
        let mut sum = mix_number(mix_text(sum, key), self.plain);
        if let Some(reason) = &self.wide {
            sum = mix_text(mix_text(sum, REFUSED_FORM), reason);
        }
        let Some((used, form)) = &self.segments else {
            return mix_number(sum, 0);
        };
        match form {
            Form::Written(signature) => {
                sum = mix_number(mix_text(sum, INLINED_FORM), *signature);
            }
            Form::Refused(reason) => {
                sum = mix_number(mix_text(sum, REFUSED_FORM), used.kind.code());
                if reason != used.kind.refusal() {
                    sum = mix_text(sum, reason);
                }
            }
        }
        sum = used.names.iter().fold(sum, |sum, name| mix_text(sum, name));
        if used.remote {
            sum = mix_number(sum, 1);
        }
        mix_number(sum, count(used.names.len()))
    }
}

fn count(len: usize) -> u64 {
    u64::try_from(len).unwrap_or(u64::MAX)
}

const BODY_START: &[u8] = b"{\"flags\":{";

/// The flag configuration of one flag set: every flag as an in-process provider gets it, encoded once.
pub struct Configuration {
    enrichment: ShownEnrichment,
    /// The body that lists every flag.
    whole: Arc<[u8]>,
    whole_tag: String,
    entries: BTreeMap<String, Entry>,
}

impl std::fmt::Debug for Configuration {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        // the body holds members of segments, which are user data
        f.debug_struct("Configuration")
            .field("tag", &self.whole_tag)
            .field("flags", &self.entries.len())
            .finish_non_exhaustive()
    }
}

/// The members that one publication gives a flag set (semaphore `captureSnapshots`): what its changes and its tag are
/// made of, so that the earlier side of a change still shows the members it had.
#[derive(Debug)]
pub(crate) struct Captured {
    held: Held,
    configuration: OnceLock<Result<Arc<Configuration>, EncodeError>>,
    content: OnceLock<u64>,
}

impl Captured {
    /// The members that the snapshot segments of `set` hold now; none for a flag set that uses no such segment.
    pub(crate) fn of(set: &FlagSetState, limits: &InlineLimits) -> Option<Arc<Self>> {
        let held = Held::now(set, Some(limits));
        (!held.is_empty()).then(|| {
            Arc::new(Self {
                held,
                configuration: OnceLock::new(),
                content: OnceLock::new(),
            })
        })
    }

    /// The hash of the content of `set` with these members, made once by `make`.
    pub(crate) fn content_sum(&self, make: impl FnOnce() -> u64) -> u64 {
        *self.content.get_or_init(make)
    }

    /// A look at these members that does not keep them.
    pub(crate) fn looked(&self) -> Looked {
        Looked(self.held.seen())
    }

    /// Whether `other` has the same members of the same segments.
    pub(crate) fn same_members(&self, other: &Self) -> bool {
        self.held.seen().same_members(&other.held)
    }

    /// The flag configuration of `set` with these members, made once.
    fn configuration(
        &self,
        set: &FlagSetState,
        in_process: &InProcess,
    ) -> Result<Arc<Configuration>, EncodeError> {
        let make = || Configuration::new(set, in_process, &self.held).map(Arc::new);
        self.configuration.get_or_init(make).clone()
    }
}

/// The members that were last looked at, to see whether a segment holds others since.
#[derive(Debug)]
pub(crate) struct Looked(Seen);

impl Looked {
    /// Whether a segment of `set` holds other members than it did (semaphore `snapshotsMoved`). Sets that were only
    /// read again are remembered and are no move.
    pub(crate) fn moved(&mut self, set: &FlagSetState, limits: &InlineLimits) -> bool {
        if self.0.is_current(Some(limits)) {
            return false;
        }
        let held = Held::now(set, Some(limits));
        if !self.0.same_members(&held) {
            return true;
        }
        self.0 = held.seen();
        false
    }
}

/// How many flags of `set` the flag configuration gives disabled (semaphore `inProcessRefusedCount`): their segments
/// cannot be written into the rules, or they hold an integer outside the 32-bit range.
pub(crate) fn refused_count(set: &FlagSetState, shown: &InProcess) -> usize {
    let held = Held::now(set, Some(&shown.limits));
    let segments = set.segments.as_ref().map(|handle| &handle.0);
    let mut inliner = segments.map(|segments| Inliner::new(segments, &held, &shown.limits));
    let refused = set.flags.iter().filter(|(key, prepared)| {
        let flag = prepared.flag();
        if wide_refusal(flag).is_some() {
            return true;
        }
        set.segment_names(key).is_some_and(|names| {
            let used = SegmentUse::new(names, set.segments_of(key), set.api_keys.is_empty());
            used.fixed.is_some()
                || inliner
                    .as_mut()
                    .is_none_or(|inliner| inliner.write(flag).is_err())
        })
    });
    refused.count()
}

/// The two last members a flag with segments has.
#[derive(Serialize)]
#[serde(rename_all = "camelCase")]
struct Marks<'a> {
    segments: &'a [String],
    requires_server_evaluation: bool,
}

impl Configuration {
    fn new(set: &FlagSetState, shown: &InProcess, held: &Held) -> Result<Self, EncodeError> {
        let mut body = BODY_START.to_vec();
        let mut entries = BTreeMap::new();
        // the flag sets that may be written have keys, and so one table of segments
        let segments = set.segments.as_ref().map(|handle| &handle.0);
        let mut inliner = segments.map(|segments| Inliner::new(segments, held, &shown.limits));
        for (key, prepared) in set.flags.iter() {
            let flag = prepared.flag();
            let wide = wide_refusal(flag);
            let used = set
                .segment_names(key)
                .map(|names| SegmentUse::new(names, set.segments_of(key), set.api_keys.is_empty()));
            let mut written = None;
            let used = used.map(|used| {
                let form = match (used.fixed, inliner.as_mut()) {
                    (Some(reason), _) => Form::Refused(reason.into()),
                    (None, None) => Form::Refused(used.kind.refusal().into()),
                    (None, Some(inliner)) => match inliner.write(flag) {
                        Ok(flag) => {
                            written = Some(flag);
                            Form::Written(set.segment_signature(key, held).unwrap_or_default())
                        }
                        Err(reason) => Form::Refused(reason.into()),
                    },
                };
                (used, form)
            });
            if !entries.is_empty() {
                body.push(b',');
            }
            let start = body.len();
            body.append(&mut encode(key)?);
            body.push(b':');
            let reason = match &used {
                Some((_, Form::Refused(reason))) => Some(reason.as_ref()),
                Some((_, Form::Written(_))) | None => wide.as_deref(),
            };
            let value = body.len();
            body.append(&mut encode(&served(
                written.as_ref().unwrap_or(flag),
                reason,
            ))?);
            let definition = value..body.len().saturating_sub(1);
            if let Some((used, form)) = &used {
                let marks = encode(&Marks {
                    segments: &used.names,
                    requires_server_evaluation: used.needs_server(form),
                })?;
                // a flag has members, so the two follow a comma in the place of its closing brace
                body.pop();
                body.push(b',');
                body.extend(marks.iter().skip(1));
            }
            let entry = Entry {
                member: start..body.len(),
                definition,
                plain: mix(FNV_OFFSET, &encode(flag)?),
                wide,
                segments: used,
            };
            entries.insert(key.clone(), entry);
        }
        finish(&mut body, &shown.enrichment);
        let mut made = Self {
            enrichment: shown.enrichment.clone(),
            whole: body.into(),
            whole_tag: String::new(),
            entries,
        };
        made.whole_tag = made.tag_of(made.entries.iter());
        Ok(made)
    }

    fn tag_of<'a>(&self, flags: impl Iterator<Item = (&'a String, &'a Entry)>) -> String {
        let start = mix_number(mix_text(FNV_OFFSET, CONFIG_SCHEME), self.enrichment.id);
        let sum = flags.fold(start, |sum, (key, entry)| entry.mix_into(sum, key));
        format!("\"cfg-{sum:x}\"")
    }

    /// The `ETag` of the answer that lists the flags of `wanted` (every flag when it is empty), quotes included. It
    /// follows the content of the flags, not the text of their file.
    #[must_use]
    pub fn tag(&self, wanted: &[String]) -> String {
        if wanted.is_empty() {
            return self.whole_tag.clone();
        }
        self.tag_of(
            wanted
                .iter()
                .filter_map(|key| self.entries.get_key_value(key)),
        )
    }

    /// The flag `key` as [`served`] gives it, without the two members of segments.
    fn definition(&self, key: &str) -> Option<Vec<u8>> {
        let entry = self.entries.get(key)?;
        let mut definition = self.whole.get(entry.definition.clone())?.to_vec();
        definition.push(b'}');
        Some(definition)
    }

    /// The body that lists the flags of `wanted` (every flag when it is empty), and how many flags are in it. A name
    /// that the flag set does not hold is left out.
    #[must_use]
    pub fn body(&self, wanted: &[String]) -> (Arc<[u8]>, usize) {
        if wanted.is_empty() {
            return (Arc::clone(&self.whole), self.entries.len());
        }
        let listed: BTreeMap<&String, &Entry> = wanted
            .iter()
            .filter_map(|key| self.entries.get_key_value(key))
            .collect();
        let mut body = BODY_START.to_vec();
        for (at, entry) in listed.values().enumerate() {
            if at > 0 {
                body.push(b',');
            }
            body.extend_from_slice(self.whole.get(entry.member.clone()).unwrap_or_default());
        }
        finish(&mut body, &self.enrichment);
        (body.into(), listed.len())
    }
}

fn finish(body: &mut Vec<u8>, enrichment: &ShownEnrichment) {
    body.push(b'}');
    if let Some(json) = &enrichment.json {
        body.extend_from_slice(b",\"evaluationContextEnrichment\":");
        body.extend_from_slice(json);
    }
    body.extend_from_slice(b"}\n");
}

impl ToldFlag {
    /// The JSON of this side of a change of the flag `key`, as a client that evaluates in its own process gets it
    /// (semaphore `inProcessForms`). A flag with segments, or with a number that such a client reads wrongly, is in the
    /// form of the flag configuration; any other is the flag as it is served at the date of this side.
    ///
    /// # Errors
    /// [`EncodeError`] when a flag has no JSON form.
    pub fn definition(&self, key: &str, in_process: &InProcess) -> Result<Vec<u8>, EncodeError> {
        if let Some(set) = &self.set {
            let made = match &self.captured {
                Some(captured) => captured.configuration(set, in_process)?,
                None => set.flag_configuration(in_process)?,
            };
            return made.definition(key).ok_or(EncodeError);
        }
        let flag = self.flag.flag();
        if let Some(reason) = wide_refusal(flag) {
            return encode(&served(flag, Some(&reason)));
        }
        self.at
            .and_then(|at| with_due_steps(flag, at))
            .map_or_else(|| encode(flag), |due| encode(&due))
    }
}

/// The flag as an in-process provider gets it. It always says whether its events are tracked: a provider that reads the
/// member as a plain boolean takes a missing one for `false`. A refused one is switched off, keeps no rule and tells why.
fn served(flag: &Flag, refusal: Option<&str>) -> Flag {
    let mut out = flag.clone();
    out.track_events.get_or_insert(true);
    if let Some(reason) = refusal {
        out.disable = Some(true);
        out.targeting = None;
        out.experimentation = None;
        out.scheduled_rollout = None;
        out.metadata
            .get_or_insert_default()
            .insert(REFUSED_KEY.to_owned(), reason.into());
    }
    out
}

/// The parts of a flag or of a scheduled step that may hold a number.
struct Numbers<'a> {
    variations: Option<&'a Variations>,
    targeting: Option<&'a [Rule]>,
    default_rule: Option<&'a Rule>,
    steps: Option<&'a [ScheduledStep]>,
}

/// Why a flag is refused because it holds an integer outside the 32-bit range: a client built for 32 bits wraps the
/// value of a variation and misses in a comparison. A number inside an object or a list is read as a float there.
fn wide_refusal(flag: &Flag) -> Option<String> {
    wide_place(&Numbers {
        variations: flag.variations(),
        targeting: flag.targeting.as_deref(),
        default_rule: flag.default_rule.as_ref(),
        steps: flag.scheduled_rollout.as_deref(),
    })
    .map(|place| format!("{WIDE_REFUSAL}{place}"))
}

fn wide_place(numbers: &Numbers<'_>) -> Option<String> {
    let wide_query = |rule: &Rule| {
        rule.query.as_deref().is_some_and(|query| {
            number_literals(query)
                .iter()
                .any(|text| text.parse().is_ok_and(is_wide))
        })
    };
    let variation = numbers
        .variations
        .into_iter()
        .flat_map(Variations::iter)
        .find(|(_, value)| value.as_f64().is_some_and(is_wide));
    if let Some((name, _)) = variation {
        return Some(format!("variation {}", go_quoted(name)));
    }
    if let Some(at) = numbers
        .targeting
        .and_then(|rules| rules.iter().position(wide_query))
    {
        return Some(format!("rule {at}"));
    }
    if numbers.default_rule.is_some_and(wide_query) {
        return Some("the default rule".to_owned());
    }
    // the words are said once for a step inside a step, as semaphore says them
    numbers.steps?.iter().find_map(|step| {
        let place = wide_place(&Numbers {
            variations: step.variations.as_ref(),
            targeting: step.targeting.as_deref(),
            default_rule: step.default_rule.as_ref(),
            steps: step.scheduled_rollout.as_deref(),
        })?;
        Some(if place.starts_with(STEP) {
            place
        } else {
            format!("{STEP}{place}")
        })
    })
}

const STEP: &str = "a scheduled step: ";

/// An integer outside the 32-bit range; a float with a fraction is read alike everywhere.
fn is_wide(number: f64) -> bool {
    number.is_infinite()
        || (number.trunc().total_cmp(&number).is_eq()
            && !(f64::from(i32::MIN)..=f64::from(i32::MAX)).contains(&number))
}

#[derive(Serialize)]
struct ChangeBody<'a> {
    flags: BTreeMap<&'a str, u32>,
    hash: u32,
}

fn change_of(set: &FlagSetState, held: &Held) -> Result<FlagChange, EncodeError> {
    // the hash of the JSON object that holds every flag, taken as it is written: nothing holds the whole text
    let mut table = mix32(FNV32_OFFSET, b"{");
    let mut flags = BTreeMap::new();
    let mut signatures: Option<u64> = None;
    for (key, prepared) in set.flags.iter() {
        let text = encode(prepared.flag())?;
        if !flags.is_empty() {
            table = mix32(table, b",");
        }
        table = mix32(mix32(table, &encode(key)?), b":");
        table = mix32(table, &text);
        let mut own = mix32(FNV32_OFFSET, &text);
        if let Some(signature) = set.segment_signature(key, held) {
            own = mix32(own, format!("#{signature:x}").as_bytes());
            let mixed = mix_number(mix_text(FNV_OFFSET, key), signature);
            signatures = Some(signatures.unwrap_or(0).wrapping_add(mixed));
        }
        flags.insert(key.as_str(), own);
    }
    table = mix32(table, b"}");
    if let Some(sum) = signatures {
        table = mix32(table, format!("#{sum:x}").as_bytes());
    }
    let mut body = encode(&ChangeBody { flags, hash: table })?;
    body.push(b'\n');
    let tag = format!("\"{}-{}\"", body.len(), hex(&Sha1::digest(&body)));
    Ok(FlagChange {
        body: body.into(),
        tag,
    })
}

/// What the first request made, of the members that the snapshot segments held then.
#[derive(Debug)]
struct Forms {
    seen: Seen,
    made: Arc<Made>,
}

#[derive(Debug, Default)]
struct Made {
    change: OnceLock<Result<Arc<FlagChange>, EncodeError>>,
    configuration: OnceLock<Result<Arc<Configuration>, EncodeError>>,
}

/// The [`FlagSetState::awaitable`] of a published flag set. A copy, which may be changed, has none.
#[derive(Debug, Default)]
pub(crate) struct Awaited(OnceLock<Box<[(SegmentsHandle, String)]>>);

impl Clone for Awaited {
    fn clone(&self) -> Self {
        Self::default()
    }
}

impl PartialEq for Awaited {
    fn eq(&self, _other: &Self) -> bool {
        true
    }
}

/// What a build has published: nothing until it is done.
type Built<T> = Option<Result<Arc<T>, EncodeError>>;

/// What the requests that wait for a build hear of it.
type Heard<T> = watch::Receiver<Built<T>>;

/// The build under way of one of the two answers, none between two builds. It is swapped without a lock.
type Flight<T> = ArcSwapOption<Heard<T>>;

/// Frees the slot of a build when it ends, by a panic too: the next request starts another.
struct Landing<T>(Arc<Kept>, fn(&Kept) -> &Flight<T>);

impl<T> Drop for Landing<T> {
    fn drop(&mut self) {
        (self.1)(&self.0).store(None);
        if std::thread::panicking() {
            tracing::error!("a build of an in-process answer panicked");
        }
    }
}

/// The owner of the builds that run on blocking threads, so that a stop can wait for them: a request that is dropped
/// leaves its build running. A clone is the same owner.
///
/// # Examples
///
/// ```
/// use semaffore_core::inprocess::Builds;
///
/// # #[tokio::main(flavor = "current_thread")]
/// # async fn main() {
/// Builds::default().ended().await;
/// # }
/// ```
#[derive(Debug, Clone, Default)]
pub struct Builds(Arc<Mutex<JoinSet<()>>>);

impl Builds {
    fn running(&self) -> MutexGuard<'_, JoinSet<()>> {
        self.0.lock().unwrap_or_else(PoisonError::into_inner)
    }

    fn spawn(&self, build: impl FnOnce() + Send + 'static) {
        let mut running = self.running();
        // the ones that ended are let go here, so that the set holds what runs and little more
        while running.try_join_next().is_some() {}
        running.spawn_blocking(build);
    }

    /// Waits until no build runs. Call it once nothing asks for an answer any more.
    pub async fn ended(&self) {
        loop {
            // taken out, so that no lock is held across the wait
            let mut running = std::mem::take(&mut *self.running());
            if running.is_empty() {
                return;
            }
            while running.join_next().await.is_some() {}
        }
    }
}

/// The build under way in the slot that `flight` picks. When there is none, a new one is put there, and the caller gets
/// what it has to publish its answer with.
fn claim<T>(
    kept: &Kept,
    flight: fn(&Kept) -> &Flight<T>,
) -> (Heard<T>, Option<watch::Sender<Built<T>>>) {
    let (publish, heard) = watch::channel(None);
    let before =
        flight(kept).compare_and_swap(&None::<Arc<Heard<T>>>, Some(Arc::new(heard.clone())));
    before.as_ref().map_or_else(
        || (heard, Some(publish)),
        |running| (Heard::clone(running), None),
    )
}

async fn answer_of<T: Send + Sync>(mut heard: Heard<T>) -> Result<Arc<T>, EncodeError> {
    heard
        .wait_for(Option::is_some)
        .await
        .ok()
        .and_then(|made| made.clone())
        .unwrap_or(Err(EncodeError))
}

/// The answer of a build in the slot that `flight` picks, started with the job of `make` when there is none. The job has
/// a task of its own, which `builds` owns: a request that is dropped ends its own wait and nothing else.
///
/// A build that was under way when this call came may be of older members than the caller has heard of. Its answer is
/// not taken: `current` gives the one of the members of now when it is there, and otherwise the call waits for the next
/// build, which starts after this call came. So one call waits for two builds at most, whatever changes meanwhile.
async fn shared<T, J>(
    (kept, builds): (&Arc<Kept>, &Builds),
    flight: fn(&Kept) -> &Flight<T>,
    current: impl Fn() -> Option<Result<Arc<T>, EncodeError>> + Send + Sync,
    make: impl FnOnce() -> J + Send,
) -> Result<Arc<T>, EncodeError>
where
    T: Send + Sync + 'static,
    J: FnOnce() -> Result<Arc<T>, EncodeError> + Send + 'static,
{
    let (mut heard, mut publish) = claim(kept, flight);
    if publish.is_none() {
        // for its end alone
        let _ = answer_of(heard).await;
        if let Some(answer) = current() {
            return answer;
        }
        // the slot is free of that build: it left it before it published
        (heard, publish) = claim(kept, flight);
    }
    if let Some(publish) = publish {
        let landing = Landing(Arc::clone(kept), flight);
        let job = make();
        builds.spawn(move || {
            // a local, so that a panic frees the slot before the waiters hear that nothing comes
            let landing = landing;
            let answer = job();
            drop(landing);
            publish.send_replace(Some(answer));
        });
    }
    answer_of(heard).await
}

#[derive(Debug, Default)]
struct Kept {
    forms: ArcSwapOption<Forms>,
    change: Flight<FlagChange>,
    configuration: Flight<Configuration>,
}

/// What the first request made of a flag set. A clone starts empty (it may be changed before it is published), and it is
/// no part of what makes two flag sets equal. The loader shares it with the next snapshot when the content is the same.
#[derive(Debug, Default)]
pub(crate) struct InProcessForms(Arc<Kept>);

impl InProcessForms {
    /// The same forms, for a flag set of the same content.
    pub(crate) fn share(&self) -> Self {
        Self(Arc::clone(&self.0))
    }

    /// The form that `slot` picks, when it is there and of the current members. It makes nothing.
    fn ready<T: Clone>(
        &self,
        limits: Option<&InlineLimits>,
        slot: impl Fn(&Made) -> &OnceLock<T>,
    ) -> Option<T> {
        let forms = self.0.forms.load();
        let forms = forms
            .as_ref()
            .filter(|forms| forms.seen.is_current(limits))?;
        slot(&forms.made).get().cloned()
    }

    /// The forms of the members that the segments of `set` hold now, and those members when this call looked them up.
    /// Members that were read again and are the same keep what was made of them.
    fn current(
        &self,
        set: &FlagSetState,
        limits: Option<&InlineLimits>,
    ) -> (Arc<Forms>, Option<Held>) {
        loop {
            let last = self.0.forms.load_full();
            if let Some(forms) = last.as_ref().filter(|forms| forms.seen.is_current(limits)) {
                return (Arc::clone(forms), None);
            }
            let held = Held::now(set, limits);
            let made = last
                .as_ref()
                .filter(|forms| forms.seen.same_members(&held))
                .map_or_else(Arc::default, |forms| Arc::clone(&forms.made));
            let next = Arc::new(Forms {
                seen: held.seen(),
                made,
            });
            // of several requests that come at once one wins, and the others use its forms
            let before = self
                .0
                .forms
                .compare_and_swap(&last, Some(Arc::clone(&next)));
            if before.as_ref().map(Arc::as_ptr) == last.as_ref().map(Arc::as_ptr) {
                return (next, Some(held));
            }
        }
    }

    /// The form that `slot` picks, made by `make` from the current members when it is not there yet.
    fn form<T: Clone>(
        &self,
        set: &FlagSetState,
        limits: Option<&InlineLimits>,
        slot: impl Fn(&Made) -> &OnceLock<T>,
        make: impl Fn(&Held) -> T,
    ) -> T {
        loop {
            let (forms, held) = self.current(set, limits);
            if let Some(made) = slot(&forms.made).get() {
                return made.clone();
            }
            // none: newer members were published since, so look again
            if let Some(held) = held.or_else(|| forms.seen.upgrade()) {
                return slot(&forms.made).get_or_init(|| make(&held)).clone();
            }
        }
    }
}

impl Clone for InProcessForms {
    fn clone(&self) -> Self {
        Self::default()
    }
}

impl PartialEq for InProcessForms {
    fn eq(&self, _other: &Self) -> bool {
        true
    }
}

impl FlagSetState {
    /// The names of the segments that the rules of a flag use, sorted, each once; none for a flag that uses none.
    fn segment_names(&self, flag: &str) -> Option<Vec<String>> {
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
    fn segment_signature(&self, flag: &str, held: &Held) -> Option<u64> {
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
    /// use semaffore_core::rulefail::RuleFailureLog;
    /// use semaffore_core::state::FlagSetState;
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
    /// use semaffore_core::inprocess::InProcess;
    /// use semaffore_core::rulefail::RuleFailureLog;
    /// use semaffore_core::state::FlagSetState;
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
    /// use semaffore_core::inprocess::Builds;
    /// use semaffore_core::rulefail::RuleFailureLog;
    /// use semaffore_core::state::FlagSetState;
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
        let owned = (&self.forms.0, builds);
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
    /// use semaffore_core::inprocess::{Builds, InProcess};
    /// use semaffore_core::rulefail::RuleFailureLog;
    /// use semaffore_core::state::FlagSetState;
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
        let owned = (&self.forms.0, builds);
        shared(owned, |kept| &kept.configuration, current, make).await
    }

    /// The snapshot segments whose first load would let a flag be served with its members: those of the served flags
    /// that may have their segments written into their rules. It reads the definitions alone and writes no rule.
    fn awaitable(&self) -> Box<[(SegmentsHandle, String)]> {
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
    /// use semaffore_core::rulefail::RuleFailureLog;
    /// use semaffore_core::state::FlagSetState;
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
