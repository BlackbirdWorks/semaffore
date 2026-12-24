//! What the in-process providers read of a flag set: the hashes that tell a change, and the flag configuration (port of
//! semaphore `flagruntime/flagview.go`, `hash.go` and `flagdef/wide_numbers.go`).
//!
//! Both are made by the first request that asks for them and live as long as the state of the flag set. An evaluation
//! never touches them, and the configuration is not made at all while its route is off.

use std::collections::BTreeMap;
use std::ops::Range;
use std::sync::{Arc, OnceLock};

use semaffore_config::{Flag, Mode, Rule, ScheduledStep, Variations, gojson};
use semaffore_rules::number_literals;
use serde::Serialize;
use serde_json::{Map, Value};
use sha1::{Digest as _, Sha1};
use thiserror::Error;

use crate::segments::Segments;
use crate::state::FlagSetState;
use crate::text::hex;

const FNV_OFFSET: u64 = 0xcbf2_9ce4_8422_2325;
const FNV_PRIME: u64 = 0x0000_0100_0000_01b3;
const FNV32_OFFSET: u32 = 0x811c_9dc5;
const FNV32_PRIME: u32 = 0x0100_0193;

const CONFIG_SCHEME: &str = "config-v2";
const REFUSED_FORM: &str = "in-process-refused-v3";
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

/// How a flag of the configuration uses segments.
#[derive(Debug)]
struct SegmentUse {
    /// Sorted, each once.
    names: Vec<String>,
    kind: Kind,
    refusal: &'static str,
    /// One of them is in a store, or nothing defines it.
    remote: bool,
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
        let (mut remote, mut unserved) = (false, false);
        for name in &names {
            let definition = segments.and_then(|segments| segments.definition(name));
            match definition.map(|definition| definition.mode) {
                Some(None) => continue,
                Some(Some(Mode::Snapshot)) => kind = kind.max(Kind::Snapshot),
                Some(Some(Mode::Lookup)) => kind = Kind::Lookup,
                None => unserved = true,
            }
            remote = true;
            unserved |= segments.is_some_and(|segments| segments.is_rejected(name));
        }
        let refusal = if public && !unserved && kind != Kind::Lookup {
            PUBLIC_REFUSAL
        } else {
            kind.refusal()
        };
        Self {
            names,
            kind,
            refusal,
            remote,
        }
    }
}

/// What the tag of the configuration takes from a flag, and where its member is in the body.
#[derive(Debug)]
struct Entry {
    /// `"key":{...}` in the body that lists every flag.
    member: Range<usize>,
    /// The hash of the flag as it was loaded.
    plain: u64,
    /// Why its numbers are refused.
    wide: Option<String>,
    segments: Option<SegmentUse>,
}

impl Entry {
    fn mix_into(&self, sum: u64, key: &str) -> u64 {
        let mut sum = mix_number(mix_text(sum, key), self.plain);
        if let Some(reason) = &self.wide {
            sum = mix_text(mix_text(sum, REFUSED_FORM), reason);
        }
        let Some(used) = &self.segments else {
            return mix_number(sum, 0);
        };
        sum = mix_number(mix_text(sum, REFUSED_FORM), used.kind.code());
        if used.refusal != used.kind.refusal() {
            sum = mix_text(sum, used.refusal);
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
#[derive(Debug)]
pub struct Configuration {
    enrichment: ShownEnrichment,
    /// The body that lists every flag.
    whole: Arc<[u8]>,
    whole_tag: String,
    entries: BTreeMap<String, Entry>,
}

/// The two last members a flag with segments has.
#[derive(Serialize)]
#[serde(rename_all = "camelCase")]
struct Marks<'a> {
    segments: &'a [String],
    requires_server_evaluation: bool,
}

impl Configuration {
    fn new(set: &FlagSetState, enrichment: &ShownEnrichment) -> Result<Self, EncodeError> {
        let mut body = BODY_START.to_vec();
        let mut entries = BTreeMap::new();
        for (key, prepared) in set.flags.iter() {
            let flag = prepared.flag();
            let wide = wide_refusal(flag);
            let segments = set
                .segment_names(key)
                .map(|names| SegmentUse::new(names, set.segments_of(key), set.api_keys.is_empty()));
            if !entries.is_empty() {
                body.push(b',');
            }
            let start = body.len();
            body.append(&mut encode(key)?);
            body.push(b':');
            let reason = segments
                .as_ref()
                .map_or(wide.as_deref(), |used| Some(used.refusal));
            body.append(&mut encode(&served(flag, reason))?);
            if let Some(used) = &segments {
                let marks = encode(&Marks {
                    segments: &used.names,
                    requires_server_evaluation: true,
                })?;
                // a refused flag has members, so the two follow a comma in the place of its closing brace
                body.pop();
                body.push(b',');
                body.extend(marks.iter().skip(1));
            }
            let entry = Entry {
                member: start..body.len(),
                plain: mix(FNV_OFFSET, &encode(flag)?),
                wide,
                segments,
            };
            entries.insert(key.clone(), entry);
        }
        finish(&mut body, enrichment);
        let mut made = Self {
            enrichment: enrichment.clone(),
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
        return Some(format!("variation {}", quoted(name)));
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

/// The text between double quotes with the escapes of Go's `%q`.
fn quoted(text: &str) -> String {
    let mut out = String::with_capacity(text.len().saturating_add(2));
    out.push('"');
    for c in text.chars() {
        match c {
            '"' | '\\' => out.extend(['\\', c]),
            '\u{7}' => out.push_str("\\a"),
            '\u{8}' => out.push_str("\\b"),
            '\u{b}' => out.push_str("\\v"),
            '\u{c}' => out.push_str("\\f"),
            '\n' => out.push_str("\\n"),
            '\r' => out.push_str("\\r"),
            '\t' => out.push_str("\\t"),
            '\0'..='\u{1f}' | '\u{7f}' => {
                out.push_str("\\x");
                out.push_str(&hex(&[u8::try_from(c).unwrap_or_default()]));
            }
            ' '..='~' => out.push(c),
            // a mark is printed after another character: alone, Rust would escape it
            _ if !format!("a{c}").escape_debug().to_string().contains('\\') => out.push(c),
            '\u{80}'..='\u{ffff}' => out.extend(format!("\\u{:04x}", u32::from(c)).chars()),
            _ => out.extend(format!("\\U{:08x}", u32::from(c)).chars()),
        }
    }
    out.push('"');
    out
}

#[derive(Serialize)]
struct ChangeBody<'a> {
    flags: BTreeMap<&'a str, u32>,
    hash: u32,
}

fn change_of(set: &FlagSetState) -> Result<FlagChange, EncodeError> {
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
        if let Some(signature) = set.segment_signature(key) {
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

#[derive(Debug, Default)]
struct Forms {
    change: OnceLock<Result<FlagChange, EncodeError>>,
    configuration: OnceLock<Result<Arc<Configuration>, EncodeError>>,
}

/// What the first request made of a flag set. A clone starts empty (it may be changed before it is published), and it is
/// no part of what makes two flag sets equal. The loader shares it with the next snapshot when the content is the same.
#[derive(Debug, Default)]
pub(crate) struct InProcessForms(Arc<Forms>);

impl InProcessForms {
    /// The same forms, for a flag set of the same content.
    pub(crate) fn share(&self) -> Self {
        Self(Arc::clone(&self.0))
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
    /// for a flag that uses none and for a flag set without a segments file.
    fn segment_signature(&self, flag: &str) -> Option<u64> {
        let segments = self.segments_of(flag)?;
        let names = self.segment_names(flag)?;
        Some(names.iter().fold(FNV_OFFSET, |sum, name| {
            let hash = segments.definition(name).map_or(0, |known| known.hash);
            mix_number(mix_text(sum, name), hash)
        }))
    }

    /// The answer of the flag change route, made by the first call.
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
    /// let change = set.flag_change().expect("no flag to encode");
    /// assert!(change.body.starts_with(b"{\"flags\":{},\"hash\":"));
    /// ```
    pub fn flag_change(&self) -> Result<&FlagChange, EncodeError> {
        self.forms
            .0
            .change
            .get_or_init(|| change_of(self))
            .as_ref()
            .map_err(Clone::clone)
    }

    /// The flag configuration that shows `enrichment`, made by the first call: a relay has one enrichment.
    ///
    /// # Errors
    /// [`EncodeError`] when a flag has no JSON form.
    ///
    /// # Examples
    ///
    /// ```
    /// use std::sync::Arc;
    ///
    /// use semaffore_core::inprocess::ShownEnrichment;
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
    /// let configuration = set.flag_configuration(&ShownEnrichment::default()).expect("no flag to encode");
    /// assert_eq!(&*configuration.body(&[]).0, b"{\"flags\":{}}\n");
    /// ```
    pub fn flag_configuration(
        &self,
        enrichment: &ShownEnrichment,
    ) -> Result<Arc<Configuration>, EncodeError> {
        let make = || Configuration::new(self, enrichment).map(Arc::new);
        let held = self.forms.0.configuration.get_or_init(make).clone()?;
        if held.enrichment == *enrichment {
            return Ok(held);
        }
        make()
    }
}
