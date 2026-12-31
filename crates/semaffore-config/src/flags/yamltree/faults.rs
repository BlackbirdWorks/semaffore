//! What a document is refused for, part by part, and the lines that tell it.

use super::super::events::Event;
use super::super::events::Events;
use super::super::events::ScalarStyle;
use super::reader::Reader;
use super::tolerant::fields_of;
use super::{
    Beside, CONTAINS_ITSELF, Id, Keys, MAX_FAULTS, MAX_UNKNOWN_PATH_BYTES, Marked, Node, Notes,
    NullCounts, Partial, PathStep, ReadError, RepeatSearch, Scalar, Step, Stop, TOO_BIG, Tree,
    Values, path_text, push_capped,
};
use crate::Names;
use crate::Place;
use crate::Told;
use crate::UNWRITTEN;
use crate::error::ConfigError;
use crate::error::ReadFault;
use crate::error::YamlError;
use crate::error::YamlFault;
use crate::schema;
use serde::de;
use std::collections::BTreeMap;
use std::collections::BTreeSet;
use std::collections::HashMap;

/// A node of the document and where it stands: each is decoded and judged on its own.
#[derive(Debug, Clone)]
pub(in crate::flags) struct Part {
    pub(super) id: Id,
    pub(super) depth: usize,
    pub(super) aliased: bool,
    /// The steps to it, innermost first.
    pub(super) path: Vec<PathStep>,
}

impl Part {
    /// Its place in the list it is an item of.
    pub(super) fn index(&self) -> usize {
        match self.path.first() {
            Some(PathStep::Index(index)) => *index,
            Some(PathStep::Key(_)) | None => 0,
        }
    }
}

/// What decoding one [`Part`] as `T` gave.
pub(in crate::flags) struct Judged<T> {
    /// `T` read without the refused values; `None` when nothing could be read.
    pub(in crate::flags) value: Option<T>,
    pub(in crate::flags) faults: Vec<Marked>,
    /// More faults than [`MAX_FAULTS`]: the rest is not told.
    pub(in crate::flags) more: bool,
    /// The alias bound of the document is used up: nothing further can be judged.
    pub(in crate::flags) stop: bool,
}

/// What `T` makes of `part`. The decoder of `serde` stops at its first fault, so the part is read again without each
/// value it refused.
pub(in crate::flags) fn judge<T: de::DeserializeOwned>(tree: &mut Tree, part: &Part) -> Judged<T> {
    // a value one part refused is judged again where an alias brings it into another
    tree.skipped.clear();
    let mut judged = Judged {
        value: None,
        faults: Vec::new(),
        more: false,
        stop: false,
    };
    loop {
        *tree.notes.borrow_mut() = Notes::default();
        let reader = Reader {
            tree,
            id: part.id,
            depth: part.depth,
            top: Values::Plain,
            aliased: part.aliased,
            passed: None,
        };
        let at = tree.place(part.id);
        let error = match T::deserialize(reader) {
            Ok(value) => {
                judged.value = Some(value);
                return judged;
            }
            Err(error) => error,
        };
        let mut marked = error.at(at).marked();
        let node = marked.node;
        judged.stop = matches!(marked.error, ReadError::Reason(TOO_BIG | CONTAINS_ITSELF));
        // a field that is missing only because its refused value was left out is no fault of the file
        let lacking = node.unwrap_or(part.id);
        let message = marked.error.to_string();
        if !tree.left_out(lacking, &message) {
            if judged.faults.len() == MAX_FAULTS {
                judged.more = true;
                return judged;
            }
            marked.path.extend(part.path.iter().cloned());
            judged.faults.push(marked);
        }
        if judged.stop || !node.is_some_and(|node| tree.skipped.insert(node)) {
            return judged;
        }
    }
}

/// The required fields of the bootstrap file, each with a value that decodes.
pub(super) const REQUIRED: [(&str, Supplied); 8] = [
    ("name", Supplied::Text(UNWRITTEN)),
    ("sources", Supplied::List),
    ("connection", Supplied::Text(UNWRITTEN)),
    ("region", Supplied::Text(UNWRITTEN)),
    ("key", Supplied::Text(UNWRITTEN)),
    ("masterName", Supplied::Text(UNWRITTEN)),
    ("addresses", Supplied::List),
    ("version", Supplied::Text("2")),
];

/// The value written for a required field.
#[derive(Debug, Clone, Copy)]
pub(super) enum Supplied {
    Text(&'static str),
    /// An empty list.
    List,
}

impl Tree {
    /// The value the mapping `id` writes for `name`.
    pub(super) fn value_of(&self, id: Id, name: &str) -> Option<Id> {
        let Some(Node::Map(pairs, _)) = self.nodes.get(id) else {
            return None;
        };
        pairs
            .iter()
            .find(|(key, _)| {
                matches!(self.nodes.get(self.target(*key)), Some(Node::Scalar(key)) if key.text == name)
            })
            .map(|(_, value)| self.target(*value))
    }

    /// Write the field that `message` says the mapping `id` lacks; `false` when there is none to write.
    pub(super) fn supply(&mut self, id: Id, message: &str) -> bool {
        let field = message.strip_prefix("missing field `");
        let Some((field, _)) = field.and_then(|rest| rest.split_once('`')) else {
            return false;
        };
        let Some(&(name, value)) = REQUIRED.iter().find(|(name, _)| *name == field) else {
            return false;
        };
        // the reader of a connection names no path below it, so what a `sentinel` block requires is looked for there
        // first: the connection takes `addresses` of its own, and no `masterName`
        let sentinel = self
            .value_of(id, "sentinel")
            .filter(|_| matches!(name, "masterName" | "addresses"))
            .filter(|block| matches!(self.nodes.get(*block), Some(Node::Map(..))));
        let id = sentinel.unwrap_or(id);
        if self.value_of(id, name).is_some() {
            return false;
        }
        if !matches!(self.nodes.get(id), Some(Node::Map(..))) {
            return false;
        }
        let at = self.places.get(id).copied().unwrap_or_default();
        let scalar = |text: &str| {
            Node::Scalar(Scalar {
                text: text.to_owned(),
                style: ScalarStyle::Plain,
                tag: None,
            })
        };
        let value = match value {
            Supplied::Text(text) => scalar(text),
            Supplied::List => Node::Seq(Vec::new(), None),
        };
        let mut add = |node| {
            self.nodes.push(node);
            self.places.push(at);
            self.nodes.len().saturating_sub(1)
        };
        let (key, value) = (add(scalar(name)), add(value));
        if let Some(Node::Map(pairs, _)) = self.nodes.get_mut(id) {
            pairs.push((key, value));
        }
        true
    }

    /// Whether `message` is of a missing field that the mapping `id` writes, with a value that was left out as
    /// refused.
    pub(super) fn left_out(&mut self, id: Id, message: &str) -> bool {
        let field = message.strip_prefix("missing field `");
        let Some((field, _)) = field.and_then(|rest| rest.split_once('`')) else {
            return false;
        };
        // the entries of a mapping pass over what is skipped
        let skipped = std::mem::take(&mut self.skipped);
        let entries = self
            .entries(id, Keys::Scalars, 0, false)
            .unwrap_or_default();
        let left_out = entries
            .iter()
            .any(|(name, value, ..)| *name == field && skipped.contains(value));
        drop(entries);
        self.skipped = skipped;
        left_out
    }
}

/// The line for the faults of one part that are not told.
pub(in crate::flags) fn more_faults(part: &Part, count: usize) -> String {
    let mut path = String::new();
    push_capped(&mut path, &path_text(&part.path));
    let lead = if path.is_empty() { "" } else { ": " };
    format!("{path}{lead}{count} more faults are not told")
}

/// One fault of a flag or segments file: the path of keys and the line, never a value.
pub(in crate::flags) fn fault_line(marked: Marked) -> String {
    let mut path = String::new();
    push_capped(&mut path, &path_text(&marked.path));
    let at = marked.at.map(|(line, _)| line).filter(|line| *line > 0);
    let error = ConfigError::from(ReadError::Marked(Box::new(marked)));
    let checked = matches!(error, ConfigError::Read(ReadFault::Value { .. }));
    let line = match error {
        ConfigError::Read(ReadFault::Decode { .. } | ReadFault::Value { .. })
            if !path.is_empty() =>
        {
            format!("{path}: {error}")
        }
        other => other.to_string(),
    };
    // the reader of a load says no line for a value that the flag check refuses
    match at {
        Some(at) if checked => format!("{line} at line {at}"),
        Some(_) | None => line,
    }
}

impl Tree {
    /// The whole document as one part.
    pub(in crate::flags) fn whole(&self) -> Option<Part> {
        self.root.map(|id| Part {
            id,
            depth: 0,
            aliased: false,
            path: Vec::new(),
        })
    }

    /// The values of the root mapping by their keys, merge keys expanded; `None` for a document that is no mapping or
    /// whose keys are refused.
    pub(in crate::flags) fn root_parts(&self, strings: bool) -> Option<Vec<(String, Part)>> {
        let root = self.root?;
        if !matches!(self.nodes.get(self.target(root)), Some(Node::Map(..))) {
            return None;
        }
        let keys = if strings {
            Keys::Strings
        } else {
            Keys::Scalars
        };
        let entries = self.entries(root, keys, 0, false).ok()?;
        Some(
            entries
                .into_iter()
                .map(|(name, id, aliased, _)| {
                    let part = Part {
                        id,
                        depth: 1,
                        aliased,
                        path: vec![PathStep::Key(name.to_owned())],
                    };
                    (name.to_owned(), part)
                })
                .collect(),
        )
    }

    /// The items of a list that are not null (a null is no item of the typed lists), each with its path as the
    /// decoder counts it; `None` for a part that is no list.
    pub(in crate::flags) fn item_parts(&self, list: &Part) -> Option<Vec<Part>> {
        let Some(Node::Seq(items, _)) = self.nodes.get(self.target(list.id)) else {
            return None;
        };
        let aliased = list.aliased || matches!(self.nodes.get(list.id), Some(Node::Alias(_)));
        Some(
            items
                .iter()
                .enumerate()
                .filter(|(_, id)| !self.is_null(self.target(**id)))
                .map(|(index, id)| {
                    let mut path = vec![PathStep::Index(index)];
                    path.extend(list.path.iter().cloned());
                    Part {
                        id: *id,
                        depth: list.depth.saturating_add(1),
                        aliased,
                        path,
                    }
                })
                .collect(),
        )
    }

    /// The line of the deepest part of `path` (`members[2]`, `version.key`) that `part` writes.
    pub(in crate::flags) fn line_in(&self, part: &Part, path: &str) -> Option<usize> {
        Some(self.line_below(part.id, self.place(part.id).0, path, false)).filter(|line| *line > 0)
    }

    /// The line of the key `name` of the root mapping.
    pub(in crate::flags) fn root_key_line(&self, name: &str) -> Option<usize> {
        let entries = self.entries(self.root?, Keys::Strings, 0, false).ok()?;
        let (.., key) = entries.into_iter().find(|entry| entry.0 == name)?;
        Some(self.place(key).0).filter(|line| *line > 0)
    }
}

/// A fault of a file that is read with its reason told: the path, the reason without the value, and the place.
pub(super) fn told_fault(
    tree: &Tree,
    mut marked: Marked,
    bootstrap: bool,
    schema: Option<&'static schema::Node>,
) -> ConfigError {
    // where the schema ends, judged on the keys as written
    let kept = schema.map_or(marked.path.len(), |root| {
        root.told(marked.path.iter().rev().map(PathStep::step))
    });
    // names of the bootstrap file and of a flag set file can hold a secret; flag keys keep their `:`
    if bootstrap || tree.beside == Beside::ApiKeys {
        tree.show_keys(&mut marked.path);
    }
    // a reason of the tree itself is about the document, not about a value that does not fit
    let fault = match &marked.error {
        error if error.is_unknown_field() => YamlFault::UnknownField,
        ReadError::Decode(text) if !text.starts_with("duplicate field") => YamlFault::WrongType,
        ReadError::Decode(_) | ReadError::Reason(_) | ReadError::Marked(_) => YamlFault::Syntax,
    };
    tree.find_unknown(&mut marked);
    let mut message = path_text(&marked.path);
    let mut told = YamlError::told(&message, &marked.error.to_string(), marked.key_at);
    if kept < marked.path.len() {
        // innermost first: what is kept is the tail
        message = path_text(
            &marked
                .path
                .split_off(marked.path.len().saturating_sub(kept)),
        );
        // the reason holds no value; one that names a key would name the owner's data here
        if ["unknown field", "duplicate field"]
            .iter()
            .any(|names| told.contains(names))
        {
            YamlError::KEY_NOT_ALLOWED.clone_into(&mut told);
        }
    }
    if !message.is_empty() {
        message.push_str(": ");
    }
    message.push_str(&told);
    ConfigError::Yaml(YamlError::new(&message, marked.at).of(fault))
}

impl Tree {
    /// Each key of the path of a fault, innermost first, as it may be told: a key the schema knows and a name it
    /// accepts, whole, every other one by where it stands. For a text only: what is matched keeps the keys as written.
    pub(super) fn show_keys(&self, path: &mut [PathStep]) {
        let Some(root) = self.schema else {
            return;
        };
        let mut schema = Some(root);
        let mut node = self.root;
        let mut block = false;
        for (depth, step) in path.iter_mut().rev().enumerate() {
            let below = schema.and_then(|at| at.below(step.step()));
            let found = node.and_then(|id| self.entry(id, step));
            node = found.map(|(_, value)| value);
            if let PathStep::Key(key) = step {
                let place = found.map_or(Place::Unknown, |(at, _)| self.key_place(at));
                let told = if self.bootstrap && block && depth == 1 {
                    Some(Told::chosen(key, place).to_string())
                } else if schema.is_some_and(|at| at.knows(key)) {
                    None
                } else {
                    Some(Told::at(place).to_string())
                };
                block = block || (depth == 0 && is_named(key));
                if let Some(told) = told {
                    *key = told;
                }
            }
            schema = below;
        }
    }

    /// Where the key of an unknown field stands when the reading did not say: a mapping read by its `type` is taken
    /// apart first, so its fields have no marks there. A place is given only when it is certain: when one key of that
    /// name stands at or below the value the fault came through. The schema does not choose between two, as its
    /// settings of a connection or of credentials are those of every type together. With two or none, no place.
    pub(in crate::flags) fn find_unknown(&self, marked: &mut Marked) {
        const FIELD: &str = "unknown field `";
        let message = marked.error.to_string();
        let Some((_, rest)) = message.split_once(FIELD) else {
            return;
        };
        if marked.key_at != Place::Unknown {
            return;
        }
        // the name stands before what the reader says of the fields it knows, and may hold anything
        let name = rest
            .rsplit_once("`, expected ")
            .or_else(|| rest.rsplit_once("`, there are no fields"))
            .map_or(rest, |(name, _)| name);
        // the whole document where the value holds no key of that name, as a value the tolerant reading put there does
        let found = [marked.node, self.root]
            .into_iter()
            .flatten()
            .map(|id| self.keys_named(id, name))
            .find(|keys| !keys.is_empty());
        let found = match found.as_deref() {
            Some(&[only]) => Some(only),
            _ => None,
        };
        marked.key_at = found.map_or(Place::Unknown, |key| self.key_place(key));
        // the place of the value around the key is not that of the key
        marked.at = found.map(|key| self.place(key));
    }

    /// The keys `name` of the mappings at and below the node `id`, two at most: more say no more. Each node is looked
    /// at once, so aliases cost nothing.
    pub(super) fn keys_named(&self, id: Id, name: &str) -> Vec<Id> {
        let mut seen = BTreeSet::new();
        let mut open = vec![id];
        let mut found = Vec::new();
        while let Some(id) = open.pop() {
            let id = self.target(id);
            if !seen.insert(id) {
                continue;
            }
            match self.nodes.get(id) {
                Some(Node::Map(pairs, _)) => {
                    for (key, value) in pairs {
                        let named = matches!(self.nodes.get(self.target(*key)), Some(Node::Scalar(key)) if key.text == name);
                        if named && found.len() < 2 {
                            found.push(*key);
                        }
                        open.push(*value);
                    }
                }
                Some(Node::Seq(items, _)) => open.extend(items),
                Some(Node::Open | Node::Scalar(_) | Node::Alias(_)) | None => {}
            }
        }
        found
    }

    /// The key and value nodes one `step` below the node `id`; of an element of a list both are the element.
    pub(super) fn entry(&self, id: Id, step: &PathStep) -> Option<(Id, Id)> {
        match (self.nodes.get(self.target(id))?, step) {
            (Node::Map(pairs, _), PathStep::Key(wanted)) => pairs.iter().copied().find(|(key, _)| {
                matches!(self.nodes.get(self.target(*key)), Some(Node::Scalar(key)) if key.text == *wanted)
            }),
            (Node::Seq(items, _), PathStep::Index(at)) => items.get(*at).map(|item| (*item, *item)),
            (Node::Map(..), PathStep::Index(_))
            | (Node::Seq(..), PathStep::Key(_))
            | (Node::Open | Node::Scalar(_) | Node::Alias(_), _) => None,
        }
    }

    /// The line of what each `(flag, path)` names (`targeting[2]`, `defaultRule`, `scheduledRollout[0]`): the deepest
    /// part of it that the file writes. A list item that is null is no rule, so it is not counted.
    pub(in crate::flags) fn lines_of<'a>(
        &self,
        places: impl Iterator<Item = (&'a str, &'a str)>,
    ) -> Vec<Option<usize>> {
        let flags: BTreeMap<&str, (Id, Id)> = self
            .root
            .and_then(|root| self.entries(root, Keys::Scalars, 0, false).ok())
            .unwrap_or_default()
            .into_iter()
            .map(|(name, value, _, key)| (name, (value, key)))
            .collect();
        places
            .map(|(flag, path)| {
                let (value, key) = flags.get(flag)?;
                Some(self.line_below(*value, self.place(*key).0, path, true))
                    .filter(|line| *line > 0)
            })
            .collect()
    }

    /// The values of the root mapping by their keys, read once for many paths.
    pub(in crate::flags) fn root_values(&self) -> BTreeMap<&str, Id> {
        self.root
            .and_then(|root| self.entries(root, Keys::Scalars, 0, false).ok())
            .unwrap_or_default()
            .into_iter()
            .map(|(name, value, ..)| (name, value))
            .collect()
    }

    /// `path` of a value below a flag, its place in a list counted as the findings of the flag check count it: without
    /// the null items before it.
    pub(in crate::flags) fn without_null_items(
        &self,
        path: &str,
        flags: &BTreeMap<&str, Id>,
        counts: &mut NullCounts,
    ) -> String {
        // a flag name may hold dots: the longest one that starts the path is its flag
        let dots = path.rmatch_indices('.').map(|(at, _)| path.split_at(at));
        let found = dots
            .filter_map(|(name, below)| Some((name, *flags.get(name)?, below.get(1..)?)))
            .take(1)
            .find_map(|(name, flag, below)| {
                let (list, rest) = below.split_once('[')?;
                if list != RULES {
                    return None;
                }
                let (at, tail) = rest.split_once(']')?;
                let at: usize = at.parse().ok()?;
                let before = counts
                    .entry(flag)
                    .or_insert_with(|| self.nulls_before(flag));
                let nulls = before.get(at).or_else(|| before.last()).copied()?;
                Some(format!("{name}.{list}[{}]{tail}", at.saturating_sub(nulls)))
            });
        found.unwrap_or_else(|| path.to_owned())
    }

    /// How many null items the rules of `flag` have before each place, and before the end; empty without a list.
    pub(super) fn nulls_before(&self, flag: Id) -> Vec<usize> {
        let entries = self.entries(flag, Keys::Scalars, 0, false).ok();
        let list = entries.and_then(|entries| entries.into_iter().find(|entry| entry.0 == RULES));
        let Some(Node::Seq(items, _)) =
            list.and_then(|(_, value, ..)| self.nodes.get(self.target(value)))
        else {
            return Vec::new();
        };
        let nulls = items.iter().scan(0_usize, |count, item| {
            *count = count.saturating_add(usize::from(self.is_null(self.target(*item))));
            Some(*count)
        });
        std::iter::once(0).chain(nulls).collect()
    }

    /// `path` of a finding below the flag `name`, whose place in a list leaves the null items out, with the place the
    /// file has.
    pub(in crate::flags) fn with_null_items(&self, path: &str, flag: Id) -> Option<String> {
        let (list, rest) = path.split_once('[')?;
        if list != RULES {
            return None;
        }
        let (at, tail) = rest.split_once(']')?;
        let at: usize = at.parse().ok()?;
        let entries = self.entries(flag, Keys::Scalars, 0, false).ok()?;
        let (_, value, ..) = entries.into_iter().find(|entry| entry.0 == list)?;
        let Some(Node::Seq(items, _)) = self.nodes.get(self.target(value)) else {
            return None;
        };
        let mut written = items
            .iter()
            .enumerate()
            .filter(|(_, item)| !self.is_null(self.target(**item)));
        let (written, _) = written.nth(at)?;
        Some(format!("{list}[{written}]{tail}"))
    }

    pub(super) fn line_below(
        &self,
        mut at: Id,
        mut line: usize,
        path: &str,
        nulls_left_out: bool,
    ) -> usize {
        for part in path.split('.') {
            let (name, index) = part.split_once('[').map_or((part, None), |(name, rest)| {
                (name, rest.trim_end_matches(']').parse::<usize>().ok())
            });
            let entries = self
                .entries(at, Keys::Scalars, 0, false)
                .unwrap_or_default();
            // a refused name stands in the path as the place of its key
            // a written key that reads like such a place wins
            let at_place = |entry: &&(&str, Id, bool, Id)| {
                let (row, column) = self.place(entry.3);
                name.starts_with('<') && Told::at(Place::At(row, column)).to_string() == name
            };
            let named = entries.iter().find(|entry| entry.0 == name);
            let Some(&(_, value, _, key)) = named.or_else(|| entries.iter().find(at_place)) else {
                break;
            };
            (at, line) = (value, self.place(key).0);
            let Some(index) = index else {
                continue;
            };
            let Some(Node::Seq(items, _)) = self.nodes.get(self.target(at)) else {
                break;
            };
            let Some(item) = items
                .iter()
                .filter(|item| {
                    !(nulls_left_out && name == RULES && self.is_null(self.target(**item)))
                })
                .nth(index)
            else {
                break;
            };
            (at, line) = (*item, self.place(*item).0);
        }
        line
    }
}

/// The one list whose null items are no rules: a null step of `scheduledRollout` is a step that changes nothing.
pub(super) const RULES: &str = "targeting";

pub(super) const STRAY_ALIAS: &str = "an alias names no anchor";

/// The line of the first alias of `text` that names no anchor.
pub(super) fn stray_alias_line(text: &str) -> Option<usize> {
    let mut anchors = BTreeSet::new();
    let mut line = None;
    let _ = Events::new(text).for_each(|event, at| {
        match event {
            Event::Scalar(_, _, anchor, _)
            | Event::SequenceStart(anchor, _)
            | Event::MappingStart(anchor, _)
                if anchor != 0 =>
            {
                anchors.insert(anchor);
            }
            Event::Alias(anchor) if !anchors.contains(&anchor) => {
                line = Some(at.0);
                return Ok::<bool, Stop>(false);
            }
            Event::Scalar(..)
            | Event::SequenceStart(..)
            | Event::MappingStart(..)
            | Event::Alias(_)
            | Event::SequenceEnd
            | Event::MappingEnd
            | Event::DocumentStart
            | Event::DocumentEnd(_)
            | Event::StreamStart
            | Event::StreamEnd => {}
        }
        Ok(true)
    });
    line
}

/// A refusal of a whole text as a check tells it: with the line where the library gives one that the reader drops.
pub(in crate::flags) fn whole_fault(text: &str, error: &ConfigError) -> String {
    let told = error.to_string();
    let line = told
        .contains(STRAY_ALIAS)
        .then(|| stray_alias_line(text))
        .flatten();
    line.map_or_else(|| told.clone(), |line| format!("line {line}: {told}"))
}

/// The most repeated keys of a file that are told apart before the ignored ones are known. A path is walked for each,
/// so the ones past them are only counted.
pub(super) const KEPT_REPEATS: usize = 10_000;

/// The repeated keys of a file: the first ones, where they stand, and how many are past them.
pub(in crate::flags) struct Repeats {
    pub(super) found: Vec<(Option<usize>, Id)>,
    /// Each step once, with the one above it: a long name is not copied for everything below it.
    pub(super) steps: Vec<(Option<usize>, Step)>,
    pub(super) past: usize,
    pub(super) hidden: bool,
    pub(super) schema: Option<&'static schema::Node>,
}

/// The paths of the keys that no typed reader has, step by step: a dot in a name is not a step.
/// Kept as a tree, so that a repeated key is judged in one walk however deep it stands.
#[derive(Default)]
pub(in crate::flags) struct Ignored {
    /// Such a path ends here.
    pub(super) ends: bool,
    pub(super) below: HashMap<PathStep, Self>,
}

impl Ignored {
    /// A key of the file itself that no reader has.
    pub(in crate::flags) fn add_key(&mut self, name: String) {
        self.add([PathStep::Key(name)]);
    }

    pub(super) fn add(&mut self, path: impl IntoIterator<Item = PathStep>) {
        let mut at = self;
        for step in path {
            at = at.below.entry(step).or_default();
        }
        at.ends = true;
    }
}

/// The repeated keys that are not below an `ignored` key, [`MAX_FAULTS`] at most and then how many more, before the
/// other `faults` of the file. Those past [`KEPT_REPEATS`] count as more: where they stand is not looked at.
pub(in crate::flags) fn after_repeats(
    tree: &mut Tree,
    mut repeats: Repeats,
    ignored: &Ignored,
    faults: Vec<String>,
) -> Vec<String> {
    // each step once, after the one above it: where it leads among the ignored paths, or that it is below one
    let mut reached: Vec<(Option<&Ignored>, bool)> = Vec::with_capacity(repeats.steps.len());
    for &(above, step) in &repeats.steps {
        let (from, under) = above
            .and_then(|at| reached.get(at).copied())
            .unwrap_or((Some(ignored), false));
        let at = from.and_then(|from| from.below.get(&tree.step_name(step)));
        reached.push((at, under || at.is_some_and(|at| at.ends)));
    }
    repeats
        .found
        .retain(|(above, _)| !above.is_some_and(|at| reached.get(at).is_some_and(|step| step.1)));
    let more = repeats
        .found
        .len()
        .saturating_sub(MAX_FAULTS)
        .saturating_add(repeats.past);
    repeats.found.truncate(MAX_FAULTS);
    let mut lines = tree.repeat_lines(&repeats);
    lines.extend((more > 0).then(|| format!("{more} more faults are not told")));
    lines.extend(faults);
    lines
}

/// How the fault of a repeated key ends, before its line. Of a repeated key the first is read.
pub const WRITTEN_TWICE: &str = "is written twice";

impl Tree {
    /// Take out every key a mapping writes again, and tell each: a reader refuses the whole document for one, and a
    /// check still judges the rest.
    pub(in crate::flags) fn drop_repeated(&mut self) -> Vec<String> {
        self.drop_repeated_hiding(self.bootstrap, MAX_FAULTS)
    }

    /// Keep in `ignored` the paths of the keys of `part`, just judged, that no typed reader has: a value that is not
    /// read refuses nothing.
    pub(in crate::flags) fn note_ignored(&self, part: &Part, ignored: &mut Ignored) {
        let notes = self.notes.borrow();
        for below in &notes.all {
            let above = part.path.iter().rev().cloned();
            ignored.add(above.chain(below.iter().map(|step| self.step_name(*step))));
        }
    }

    /// As [`Tree::take_repeated`], with one line for those past `cap`.
    pub(super) fn drop_repeated_hiding(&mut self, hidden: bool, cap: usize) -> Vec<String> {
        let repeats = self.take_repeated(hidden, cap);
        let mut lines = self.repeat_lines(&repeats);
        lines.extend((repeats.past > 0).then(|| "more faults are not told".to_owned()));
        lines
    }

    /// As [`Tree::drop_repeated`]; with `hidden` a name of the path is shown only as [`Told`] allows, for a file
    /// that can hold a secret where a key name stands.
    pub(super) fn take_repeated(&mut self, hidden: bool, cap: usize) -> Repeats {
        let mut search = RepeatSearch {
            cap,
            found: Vec::new(),
            past: 0,
            steps: Vec::new(),
            inner: Vec::new(),
        };
        let mut open: Vec<(Id, Option<usize>)> =
            self.root.map(|id| (id, None)).into_iter().collect();
        // an alias is a leaf here, so each node is visited once
        while let Some((id, above)) = open.pop() {
            match self.nodes.get(id) {
                Some(Node::Seq(items, _)) => {
                    for (at, item) in items.iter().enumerate() {
                        search.enter(*item, above, Step::Index(at));
                    }
                }
                Some(Node::Map(pairs, _)) => {
                    let kept = self.without_repeats(pairs, above, &mut search);
                    if let Some(Node::Map(pairs, _)) = self.nodes.get_mut(id) {
                        *pairs = kept;
                    }
                }
                Some(Node::Open | Node::Scalar(_) | Node::Alias(_)) | None => {}
            }
            open.extend(search.inner.drain(..).rev());
        }
        self.repeats = !search.found.is_empty();
        Repeats {
            found: search.found,
            steps: search.steps,
            past: search.past,
            hidden,
            schema: self.schema,
        }
    }

    /// The pairs of a mapping without its repeated keys, which `search` takes down.
    pub(super) fn without_repeats(
        &self,
        pairs: &[(Id, Id)],
        above: Option<usize>,
        search: &mut RepeatSearch,
    ) -> Vec<(Id, Id)> {
        let mut written = BTreeSet::new();
        let mut kept = Vec::with_capacity(pairs.len());
        for (key, value) in pairs {
            let Some(Node::Scalar(scalar)) = self.nodes.get(self.target(*key)) else {
                kept.push((*key, *value));
                continue;
            };
            if written.insert(scalar.text.as_str()) {
                kept.push((*key, *value));
                search.enter(*value, above, Step::Key(*key));
            } else {
                search.repeated(above, *key);
            }
        }
        kept
    }

    /// A line for each repeated key of `repeats`.
    pub(super) fn repeat_lines(&mut self, repeats: &Repeats) -> Vec<String> {
        // the paths are cut by the schema the keys were found under
        let before = std::mem::replace(&mut self.schema, repeats.schema);
        let lines = repeats
            .found
            .iter()
            .map(|(above, key)| {
                let line = self.place(*key).0;
                let (path, cut) = self.path_of(&repeats.steps, *above, (*key, repeats.hidden));
                let fault = if cut {
                    format!("a key there is not allowed: it {WRITTEN_TWICE}")
                } else {
                    format!("the key {WRITTEN_TWICE}")
                };
                format!("{path}: {fault} at line {line}")
            })
            .collect();
        self.schema = before;
        lines
    }

    /// As [`Tree::drop_repeated`] for a file that is read without a schema: `schema` only says which keys may be
    /// named, since a key below data can be a member id.
    pub(in crate::flags) fn drop_repeated_under(
        &mut self,
        schema: &'static schema::Node,
    ) -> Repeats {
        let before = self.schema.replace(schema);
        // many more than are told: which lie below an ignored key is known later, and the cut is [`after_repeats`]'s
        let told = self.take_repeated(self.bootstrap, KEPT_REPEATS);
        self.schema = before;
        told
    }

    /// A step of a path as written.
    pub(super) fn step_name(&self, step: Step) -> PathStep {
        match step {
            Step::Index(at) => PathStep::Index(at),
            Step::Key(key) => {
                let Some(Node::Scalar(scalar)) = self.nodes.get(self.target(key)) else {
                    return PathStep::Key(String::new());
                };
                PathStep::Key(scalar.text.chars().take(MAX_UNKNOWN_PATH_BYTES).collect())
            }
        }
    }

    /// The steps that end at `above`, innermost first.
    pub(super) fn steps_above(
        &self,
        steps: &[(Option<usize>, Step)],
        mut above: Option<usize>,
    ) -> Vec<PathStep> {
        let mut path = Vec::new();
        while let Some(&(parent, step)) = above.and_then(|at| steps.get(at)) {
            path.push(self.step_name(step));
            above = parent;
        }
        path
    }

    /// The path of the key `key` below the steps that end at `above`, cut as every told path is: before the first key
    /// that the schema of the document does not let be told, and whether one was cut. With `hidden`, for a file that
    /// can hold a secret where a key stands, its keys are shown only as they may be.
    pub(super) fn path_of(
        &self,
        steps: &[(Option<usize>, Step)],
        above: Option<usize>,
        (key, hidden): (Id, bool),
    ) -> (String, bool) {
        let hidden = hidden || self.beside == Beside::ApiKeys;
        let mut path = vec![self.step_name(Step::Key(key))];
        path.extend(self.steps_above(steps, above));
        // where the schema ends, judged on the keys as written
        let kept = self.schema.map_or(path.len(), |root| {
            root.told(path.iter().rev().map(PathStep::step))
        });
        let cut = kept < path.len();
        self.show_repeated(&mut path, key, hidden);
        let kept = path.split_off(path.len().saturating_sub(kept));
        let mut shown = String::new();
        push_capped(&mut shown, &path_text(&kept));
        (shown, cut)
    }

    /// The keys of the path of the repeated key `key`, innermost first, as they may be told: the repeated one by its
    /// name where the schema knows it in that mapping, else by where it stands.
    pub(super) fn show_repeated(&self, path: &mut [PathStep], key: Id, hidden: bool) {
        // judged on the keys as written: the mapping that holds the repeated one
        let holder = self.schema.and_then(|root| {
            let mut above = path.iter().skip(1).rev();
            above.try_fold(root, |at, step| at.below(step.step()))
        });
        let entry_of_a_named_block =
            self.bootstrap && matches!(path, [_, PathStep::Key(block)] if is_named(block));
        let own = match path.first() {
            Some(PathStep::Key(own)) => Some(if entry_of_a_named_block {
                Told::chosen(own, self.key_place(key)).to_string()
            } else if holder.is_some_and(|at| at.knows(own)) {
                own.clone()
            } else {
                Told::at(self.key_place(key)).to_string()
            }),
            Some(PathStep::Index(_)) | None => None,
        };
        if hidden {
            self.show_keys(path);
        }
        if let (Some(told), Some(PathStep::Key(first))) = (own, path.first_mut()) {
            *first = told;
        }
    }
}

/// Is `block` one whose entries the owner names?
pub(super) fn is_named(block: &str) -> bool {
    block == "connections" || block == "exporters"
}

impl ConfigError {
    /// Where `text` writes its names; empty for a text that is not YAML.
    pub(crate) fn read_names(text: &str) -> Names {
        let tree = Tree::parse_as(text, false);
        tree.map_or_else(|_| Names::default(), |tree| tree.names())
    }

    /// Read `T` from the bootstrap file through the same tree, with the loader's extra rules.
    pub(crate) fn read_bootstrap<T: de::DeserializeOwned>(text: &str) -> Result<Option<T>, Self> {
        Self::read_config(text, schema::BOOTSTRAP, false, true)
    }

    /// Read `T` from a flag set file or document; `None` for a text without a document.
    pub(crate) fn read_yaml<T: de::DeserializeOwned>(text: &str) -> Result<Option<T>, Self> {
        Self::read_config(text, schema::FLAG_SET_DOCUMENT, false, false)
    }

    /// As [`ConfigError::read_yaml`] for a flag set file, which semaphore reads one document of.
    pub(crate) fn read_set_file<T: de::DeserializeOwned>(text: &str) -> Result<Option<T>, Self> {
        Self::read_config(text, schema::SET_FILE, true, false)
    }

    /// Every refusal is a reading error with its reason, the path to the node and its
    /// place, never a value.
    pub(super) fn read_config<T: de::DeserializeOwned>(
        text: &str,
        schema: &'static schema::Node,
        loose_tail: bool,
        bootstrap: bool,
    ) -> Result<Option<T>, Self> {
        let mut tree = Tree::parse_as(text, loose_tail).map_err(|error| match error {
            // the reasons of the tree are no fault of a flag variation here
            Self::Invalid { reason, .. } => Self::Yaml(YamlError::new(&reason, None)),
            other @ (Self::Yaml(_)
            | Self::Read(_)
            | Self::NotSupported { .. }
            | Self::SetFileKeys { .. }
            | Self::Many(_)) => other,
        })?;
        tree.bootstrap = bootstrap;
        tree.schema = Some(schema);
        // every file read here but the bootstrap file is a flag set file
        if !bootstrap {
            tree.beside = Beside::ApiKeys;
        }
        tree.deserializer()
            .map(|reader| {
                let at = tree.place(reader.id);
                T::deserialize(reader).map_err(|error| {
                    told_fault(&tree, error.at(at).marked(), bootstrap, tree.schema)
                })
            })
            .transpose()
    }

    /// Every fault of a flag set file that does not decode, as [`ConfigError::read_set_file`] words them.
    pub(crate) fn set_file_faults<T: de::DeserializeOwned>(text: &str) -> Vec<String> {
        let mut tree = match Tree::parse_as(text, true) {
            Ok(tree) => tree,
            Err(error) => return vec![whole_fault(text, &error)],
        };
        tree.schema = Some(schema::SET_FILE);
        tree.beside = Beside::ApiKeys;
        // a bootstrap file and a flag set file hold secrets
        let mut faults = tree.drop_repeated_hiding(true, MAX_FAULTS);
        let Some(whole) = tree.whole() else {
            return faults;
        };
        let judged = judge::<T>(&mut tree, &whole);
        let more = judged.more.then(|| {
            let untold = fields_of::<T>(&mut tree, &whole).lost.len();
            more_faults(&whole, untold.saturating_sub(judged.faults.len()).max(1))
        });
        let told = judged.faults.into_iter();
        faults.extend(told.map(|marked| told_fault(&tree, marked, false, tree.schema).to_string()));
        faults.extend(more);
        faults
    }

    /// The items of the lists `lists` of a flag set file, list by list, each decoded on its own and without the values
    /// it refuses: with its place in the list and the keys of those values.
    pub(crate) fn set_file_items<T: de::DeserializeOwned, const N: usize>(
        text: &str,
        lists: [&str; N],
    ) -> [Vec<(usize, T, Vec<String>)>; N] {
        Tree::parse_as(text, true).map_or_else(
            |_| lists.map(|_| Vec::new()),
            |tree| Self::items_of(tree, lists),
        )
    }

    /// [`ConfigError::set_file_items`] of a parsed file, within the bounds that its tree carries.
    pub(super) fn items_of<T: de::DeserializeOwned, const N: usize>(
        mut tree: Tree,
        lists: [&str; N],
    ) -> [Vec<(usize, T, Vec<String>)>; N] {
        tree.drop_repeated();
        let parts = tree.root_parts(true).unwrap_or_default();
        lists.map(|list| {
            let items = parts
                .iter()
                .find(|(name, _)| name == list)
                .and_then(|(_, part)| tree.item_parts(part))
                .unwrap_or_default();
            let mut read = Vec::new();
            for item in items {
                let judged = judge::<T>(&mut tree, &item);
                // a key that no field has leaves the rest of the entry to be read
                let unknown = judged
                    .faults
                    .iter()
                    .all(|fault| fault.error.is_unknown_field());
                let (value, lost) = if unknown || judged.stop {
                    (judged.value.filter(|_| unknown), Vec::new())
                } else {
                    let fields = fields_of::<T>(&mut tree, &item);
                    (fields.value, fields.lost)
                };
                read.extend(value.map(|value| (item.index(), value, lost)));
                if judged.stop {
                    break;
                }
            }
            read
        })
    }

    /// What `T` reads of a flag set file without the values it refuses.
    pub(crate) fn partial<T: de::DeserializeOwned>(text: &str) -> Option<Partial<T>> {
        let mut tree = Tree::parse_as(text, true).ok()?;
        tree.drop_repeated();
        let whole = tree.whole()?;
        let judged = judge::<T>(&mut tree, &whole);
        // past the cut of the faults the values are still read
        if judged.value.is_none() && !judged.stop {
            let fields = fields_of::<T>(&mut tree, &whole);
            return fields.value.map(|value| (value, fields.places));
        }
        judged.value.map(|value| (value, tree.places_left()))
    }

    /// The line of the deepest part of each path (`flags[2].connection`) that a file writes, from one reading of it.
    pub(crate) fn lines_of_paths<'a>(
        text: &str,
        paths: impl Iterator<Item = &'a str>,
    ) -> Vec<Option<usize>> {
        let tree = Tree::parse_as(text, true).ok().map(|mut tree| {
            tree.drop_repeated();
            tree
        });
        let line = |path: &str| {
            let tree = tree.as_ref()?;
            // a path whose first key the file does not write has no line
            let first = path.split(['.', '[']).next().unwrap_or(path);
            tree.root_key_line(first)?;
            tree.line_in(&tree.whole()?, path)
        };
        paths.map(line).collect()
    }
}
