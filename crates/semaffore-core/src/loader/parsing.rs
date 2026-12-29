//! Decoding and checking the content of an object; pure functions, run on the blocking threads.

use super::FlagsParsed;
use super::Refusal;
use super::SegmentsParsed;
use super::SetFault;
use super::SetParsed;
use super::problems::flagspec_code;
use super::problems::named_flags;
use super::problems::redact;
use super::stem;
use crate::Parsed;
use crate::source::Object;
use crate::state::FlagMap;
use semaffore_config::ApiKey;
use semaffore_config::ConfigError;
use semaffore_config::Flags;
use semaffore_config::SegmentsDocument;
use semaffore_config::SetFile;
use semaffore_config::YamlFault;
use semaffore_config::check_span_header;
use semaffore_config::require_yaml;
use semaffore_config::valid_name;
use semaffore_eval::FlagFinding;
use semaffore_eval::PreparedFlag;
use semaffore_eval::Queries;
use semaffore_eval::validate_flag_file;
use semaffore_rules::SegmentTerm;
use std::collections::BTreeMap;
use std::collections::BTreeSet;
use std::sync::Arc;

pub(super) fn parse_set(
    object: Object,
    key: &str,
    told: &BTreeMap<String, String>,
) -> (Object, SetParsed) {
    let parsed = read_set_file(&object.body, key, told);
    (object, parsed)
}

/// The `segment()` terms of each flag that has some.
pub(super) fn terms_of(flags: &FlagMap, queries: &Queries) -> BTreeMap<String, Vec<SegmentTerm>> {
    flags
        .iter()
        .map(|(key, flag)| (key.clone(), queries.segment_terms(flag)))
        .filter(|(_, terms)| !terms.is_empty())
        .collect()
}

/// The flags of a parsed file made ready from `now` on, each behind the pointer that every holder of it shares. A flag
/// that says the same as in `before`, the last good content of the file, is that one (semaphore `buildTable`).
pub(super) fn shared_flags(
    flags: Flags,
    queries: &Queries,
    (before, now): (&FlagMap, i128),
) -> FlagMap {
    flags
        .0
        .into_iter()
        .map(|(key, flag)| {
            let held = before
                .get(&key)
                .filter(|held| held.flag().same_definition(&flag));
            let shared = held.map_or_else(
                || Arc::new(PreparedFlag::new_at(flag, queries, now)),
                |held| Arc::clone(&held.prepared),
            );
            (key, shared.into())
        })
        .collect()
}

/// `flags` with the next scheduled dates of each flag that has used up its ready ones prepared.
pub(super) fn advanced_flags(flags: &FlagMap, now: i128) -> FlagMap {
    flags
        .iter()
        .map(|(key, flag)| {
            let next = flag
                .advanced(now)
                .map_or_else(|| Arc::clone(&flag.prepared), Arc::new);
            (key.clone(), next.into())
        })
        .collect()
}

/// Read a flag file and make its flags ready: CPU bound, for a blocking thread.
pub(super) fn prepare_flags(
    body: &[u8],
    refused: &[String],
    since: (&FlagMap, i128),
) -> Result<Parsed, Refusal> {
    let (flags, unknown, queries, rejected) = read_flags(body, refused)?;
    Ok(Parsed {
        flags: Arc::new(shared_flags(flags, &queries, since)),
        queries: Arc::new(queries),
        unknown,
        rejected,
    })
}

pub(super) fn parse_flags(
    object: Object,
    key: &str,
    refused: &[String],
    since: (&FlagMap, i128),
) -> (Object, Result<Parsed, Refusal>) {
    let parsed = require_yaml(key)
        .map_err(|e| Refusal::Document(redact(&e)))
        .and_then(|()| prepare_flags(&object.body, refused, since));
    (object, parsed)
}

/// The flags of a flag file, as the source gave it or as the cache directory kept it.
pub(super) fn read_flags(body: &[u8], refused: &[String]) -> Result<FlagsParsed, Refusal> {
    crate::text::document(body)
        .ok_or(Refusal::NotUtf8)
        .and_then(|text| Flags::from_yaml_noting(&text).map_err(|e| Refusal::Document(redact(&e))))
        .and_then(|(mut flags, unknown)| {
            check_flags(&flags)?;
            // semaphore refuses these in its engine, not in the file check: the flag is left out, the rest is served
            let written = flags.0.len();
            flags.0.retain(|_, flag| {
                flag.span_attributes.as_ref().is_none_or(|lists| {
                    lists
                        .request_headers
                        .iter()
                        .all(|name| check_span_header(name, refused).is_ok())
                })
            });
            let queries = Queries::for_flags(flags.0.values());
            let rejected = written.saturating_sub(flags.0.len());
            Ok((flags, unknown, queries, rejected))
        })
}

pub(super) fn parse_segments(
    object: Object,
    key: &str,
) -> (Object, Result<SegmentsParsed, Refusal>) {
    let parsed = require_yaml(key)
        .map_err(|e| Refusal::Document(redact(&e)))
        .and_then(|()| crate::text::document(&object.body).ok_or(Refusal::NotUtf8))
        .and_then(|text| {
            SegmentsDocument::from_yaml_noting(&text).map_err(|e| Refusal::Document(redact(&e)))
        });
    (object, parsed)
}

/// Semaphore refuses a flag file as a whole when one flag does not pass its checks (`flagspec.ValidateFlags`, then
/// `flagcheck.Error`; `redact`): the structural rules say how many problems there are and the code of the first one,
/// the flag check says how many flags fail; the first few keys of the flags follow, each on one line and cut.
pub(super) fn check_flags(flags: &Flags) -> Result<(), Refusal> {
    let findings = validate_flag_file(flags);
    let structural: Vec<(&FlagFinding, &str)> = findings
        .iter()
        .filter_map(|finding| flagspec_code(&finding.kind).map(|code| (finding, code)))
        .collect();
    if let Some((_, first)) = structural.first() {
        return Err(Refusal::Structure {
            count: structural.len(),
            first,
            flags: named_flags(structural.iter().map(|(finding, _)| finding.flag.as_str())),
        });
    }
    let mut bad: Vec<&str> = Vec::new();
    for finding in &findings {
        if !bad.contains(&finding.flag.as_str()) {
            bad.push(finding.flag.as_str());
        }
    }
    if bad.is_empty() {
        return Ok(());
    }
    Err(Refusal::FlagCheck {
        count: bad.len(),
        flags: named_flags(bad.iter().copied()),
    })
}

/// What `claimsOf` and `flagspec.validateAPIKeys` refuse in a flag set file: a name that is not a valid flag set name
/// or is the reserved `default`, key settings that are not usable and a repeated key. Every one of them, with its key
/// path: a load refuses the file for the first ([`check_set_file`]), a check tells all.
pub(super) fn set_file_rules(file: &SetFile, key: &str) -> Vec<(String, SetFault)> {
    let mut faults = Vec::new();
    let written = file.name.clone().filter(|n| !n.is_empty());
    let from_stem = written.is_none();
    let name = written.unwrap_or_else(|| stem(key));
    if !valid_name(&name) {
        // the reader holds a refused written name as it is told; one from the file name is escaped here
        let shown = if from_stem {
            format!("{name:?}")
        } else {
            format!("\"{name}\"")
        };
        let reason = format!("the flag set name {shown} does not match ^[a-z][a-z0-9-]{{0,62}}$");
        faults.push(("name".to_owned(), SetFault::Name(reason)));
    } else if name == "default" {
        let reason =
            "the flag set name \"default\" is the one of the flags section of the bootstrap file";
        faults.push(("name".to_owned(), SetFault::Name(reason.to_owned())));
    }
    // semaphore `validateSetKeys`: a flag set file is public only when it says so
    let settings = file.key_settings_faults().into_iter();
    faults.extend(settings.map(|(path, reason)| (path, SetFault::Settings(reason))));
    let repeated = repeated_keys(file.api_keys.iter().enumerate());
    faults.extend(
        repeated
            .into_iter()
            .map(|(path, problem)| (path, SetFault::Keys(problem))),
    );
    faults
}

/// The keys listed twice, each with its key path and what is told of it.
pub(super) fn repeated_keys<'a>(
    keys: impl Iterator<Item = (usize, &'a ApiKey)>,
) -> Vec<(String, String)> {
    let mut first_at: BTreeMap<&str, usize> = BTreeMap::new();
    let mut repeated = Vec::new();
    for (at, api_key) in keys {
        let text = api_key.expose();
        if let Some(first) = first_at.get(text) {
            let problem = format!(
                "documents[0].flagSets[0].apiKeys[{at}]: duplicate of documents[0].flagSets[0].apiKeys[{first}]"
            );
            repeated.push((format!("apiKeys[{at}]"), problem));
        } else {
            first_at.insert(text, at);
        }
    }
    repeated
}

/// The first of [`set_file_rules`]; the repeated keys are told in one text.
pub(super) fn check_set_file(file: &SetFile, key: &str) -> Result<(), SetFault> {
    let mut faults = set_file_rules(file, key)
        .into_iter()
        .map(|(_, fault)| fault);
    match faults.next() {
        None => Ok(()),
        // the repeated keys come last, so what follows one is another
        Some(SetFault::Keys(first)) => {
            let problems: Vec<String> = std::iter::once(SetFault::Keys(first))
                .chain(faults)
                .map(SetFault::into_text)
                .collect();
            Err(SetFault::Keys(format!(
                "flag set: flagspec: invalid document: {}",
                problems.join("; ")
            )))
        }
        Some(fault) => Err(fault),
    }
}

/// Why a flag set file does not decode: the line and the kind of the problem, never a text of the file (semaphore
/// `yamlProblem`).
fn set_file_problem(error: &ConfigError) -> String {
    let ConfigError::Yaml(yaml) = error else {
        return redact(error);
    };
    let kind = match yaml.fault() {
        YamlFault::Syntax => "syntax error",
        YamlFault::UnknownField => "unknown field",
        YamlFault::WrongType => "wrong type",
    };
    yaml.location().map_or_else(
        || format!("not a flag set file: {kind}"),
        |at| format!("not a flag set file: line {}: {kind}", at.line()),
    )
}

/// [`SetFile::tell_undeclared`] for every entry of `file`, read from `body`.
pub(super) fn tell_undeclared(body: &[u8], file: &mut SetFile, declared: impl Fn(&str) -> bool) {
    let Some(text) = crate::text::document(body) else {
        return;
    };
    let flags = file.flags.iter_mut().enumerate();
    let segments = file.segments.iter_mut().enumerate();
    let entries = flags
        .map(|(at, entry)| ("flags", at, entry))
        .chain(segments.map(|(at, entry)| ("segments", at, entry)));
    SetFile::tell_undeclared(&text, entries, declared);
}

/// [`parse_set`], the connections that `declared` lacks told by place. A second read of the text may be needed for
/// that, so it is done here too, off the async workers.
pub(super) fn parse_set_told(
    object: Object,
    key: &str,
    declared: &BTreeSet<String>,
    told: &BTreeMap<String, String>,
) -> (Object, SetParsed) {
    let (object, (mut parsed, mut claims_only)) = parse_set(object, key, told);
    let known = |name: &str| declared.contains(name);
    if let Ok(file) = &mut parsed {
        tell_undeclared(&object.body, file, known);
    }
    if let Some(file) = &mut claims_only {
        tell_undeclared(&object.body, Arc::make_mut(file), known);
    }
    (object, (parsed, claims_only))
}

/// The flag set file in `body`, or why it is refused. The second value is the file itself when only its API keys are
/// refused: it claims them still.
pub(super) fn read_set_file(body: &[u8], key: &str, told: &BTreeMap<String, String>) -> SetParsed {
    let decoded = crate::text::document(body)
        .ok_or(Refusal::NotUtf8)
        .and_then(|text| {
            SetFile::from_yaml_told(&text, told).map_err(|error| match error {
                ConfigError::SetFileKeys { .. } => Refusal::KeySettings(error.to_string()),
                ConfigError::Yaml(_)
                | ConfigError::Read(_)
                | ConfigError::NotSupported { .. }
                | ConfigError::Invalid { .. }
                | ConfigError::Many(_) => Refusal::Document(set_file_problem(&error)),
            })
        });
    let mut file = match decoded {
        Ok(file) => file,
        Err(reason) => return (Err(reason), None),
    };
    let entries = file.flags.iter_mut().chain(&mut file.segments);
    entries
        .filter_map(|entry| entry.prefix.as_mut())
        .for_each(semaffore_config::as_folder);
    // the merged public flag set is named `@public`: a name that breaks the rule must not reach it
    match check_set_file(&file, key) {
        Ok(()) => (Ok(file), None),
        Err(SetFault::Name(reason)) => (Err(Refusal::SetFile(reason)), None),
        Err(SetFault::Settings(reason)) => (Err(Refusal::KeySettings(reason.to_owned())), None),
        Err(SetFault::Keys(reason)) => (Err(Refusal::SetFile(reason)), Some(Arc::new(file))),
    }
}
