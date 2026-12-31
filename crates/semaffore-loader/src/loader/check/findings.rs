//! The findings of a check as they are told.

use super::super::EntryAt;
use super::super::FileKind;
use super::super::NO_SOURCE;
use super::super::SetFault;
use super::super::set_file_rules;
use super::Finding;
use semaffore_config::Entry;
use semaffore_config::SegmentDefinition;
use semaffore_config::SetFile;
use semaffore_config::UnreadEntry;
use semaffore_core::DEFINED_TWICE;
use std::collections::BTreeMap;
use std::collections::BTreeSet;

/// The entries of a flag set file as far as they read, and what of each is written and not read.
pub(super) fn listed(
    text: &str,
    told: &BTreeMap<String, String>,
) -> (Vec<(EntryAt, Entry)>, BTreeMap<EntryAt, UnreadEntry>) {
    let [flags, segments] = SetFile::sound_entries_told(text, told);
    let mut unread_entries = BTreeMap::new();
    let lists = [("flags", flags), ("segments", segments)];
    let entries = lists
        .into_iter()
        .flat_map(|(list, sound)| sound.into_iter().map(move |one| (list, one)))
        .map(|(list, one)| {
            if one.unread != UnreadEntry::default() {
                unread_entries.insert((list, one.at), one.unread);
            }
            ((list, one.at), one.entry)
        })
        .collect();
    (entries, unread_entries)
}

/// A set file that does not decode is told value by value, so the one line of the pass for it says nothing more.
pub(super) fn told_once(found: &mut BTreeSet<Finding>) {
    let by_value: BTreeSet<String> = found
        .iter()
        .filter(|finding| finding.text.starts_with("yaml: "))
        .map(|finding| finding.file.clone())
        .collect();
    // and a rule that the audit tells with its line and key path is not told again without them
    let located: Vec<(String, String)> = found
        .iter()
        .filter(|finding| finding.text.starts_with("line "))
        .map(|finding| (finding.file.clone(), finding.text.clone()))
        .collect();
    let found_fields: BTreeSet<(String, String)> = found
        .iter()
        .filter(|finding| {
            finding.text.starts_with("apiKeys: ") || finding.text.starts_with("public: ")
        })
        .map(|finding| (finding.file.clone(), finding.text.clone()))
        .collect();
    found.retain(|finding| {
        let again = located.iter().any(|(file, text)| {
            *file == finding.file
                && text
                    .strip_suffix(finding.text.as_str())
                    .is_some_and(|above| above.ends_with(": "))
        });
        // a key setting that is not written has no line: its rule starts with the field alone
        let again = again
            || ["apiKeys", "public"].iter().any(|field| {
                found_fields.contains(&(finding.file.clone(), format!("{field}: {}", finding.text)))
            });
        // the pass names the list alone, the audit the entry of it and its line
        let again = again
            || !finding.text.starts_with("line ")
                && finding.text.split_once(": ").is_some_and(|(list, what)| {
                    let entry = format!(": {list}[");
                    located.iter().any(|(file, text)| {
                        *file == finding.file
                            && text.contains(&entry)
                            && text
                                .strip_suffix(what)
                                .is_some_and(|above| above.ends_with("]: "))
                    })
                });
        if again {
            return false;
        }
        let whole = ["the object is not a valid document", "not a flag set file"]
            .iter()
            .any(|words| finding.text.starts_with(words));
        !(whole && by_value.contains(&finding.file))
    });
}

/// A warning for each later definition of a segment name of the flag set `set`, in the words for a set that is built.
pub(super) fn defined_twice(
    set: &str,
    definitions: &[SegmentDefinition],
    files: &[String],
) -> Vec<Finding> {
    let mut first: BTreeMap<&str, &str> = BTreeMap::new();
    let mut found = Vec::new();
    for (definition, file) in definitions.iter().zip(files) {
        let name = definition.name.as_str();
        if name.is_empty() {
            continue;
        }
        if let Some(kept) = first.get(name) {
            found.push(Finding::warning(
                set,
                format!("segment {name}, kept {kept}, skipped {file}: {DEFINED_TWICE}"),
            ));
        } else {
            first.insert(name, file);
        }
    }
    found
}

/// The kind of the files that the list `list` of a flag set file names.
pub(super) fn kind_of_list(list: &str) -> FileKind {
    if list == "flags" {
        FileKind::Flags
    } else {
        FileKind::Segments
    }
}

/// Add to `ruled` the rules that the fields of a flag set file break, each with its key path.
pub(super) fn judge_fields(
    fields: &SetFile,
    key: &str,
    (unread_flags, unread_keys): (bool, bool),
    ruled: &mut Vec<(String, String)>,
) {
    // semaphore `Consumer.finish`: a flag set needs a flag file, a segments file does not count
    if fields.flags.is_empty() && !unread_flags {
        ruled.push(("flags".to_owned(), NO_SOURCE.to_owned()));
    }
    for (path, fault) in set_file_rules(fields, key) {
        // of a value that does not decode, the key settings are judged by what reads of the text, below
        if unread_keys && !matches!(fault, SetFault::Name(_)) {
            continue;
        }
        ruled.push((path, fault.into_text()));
    }
}
