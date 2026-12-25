//! The reading of a check: a refused value, an unknown key or a repeated key costs only its own field.
//!
//! The typed decode of the load judges: the document is built again entry by entry, each entry kept only when the
//! decode takes it, so nothing about a type is written here a second time and no fault of one field hides another.

use std::collections::BTreeMap;

use serde::de;

use super::{
    Id, MAX_DEPTH, MAX_FAULTS, Marked, Node, Notes, Part, Reader, Tree, Values, told_fault,
    whole_fault,
};
use crate::{error::ConfigError, shown_key};

/// The keys that say which kind a mapping is: nothing else of it can be judged without them.
const KINDS: [&str; 4] = ["type", "kind", "version", "name"];

/// The most decodes of one reading; what stands past it is told as not told.
const MAX_PROBES: usize = 4096;

const LACKS: &str = "missing field `";

/// What a tolerant reading of a file gives.
#[derive(Debug)]
pub(crate) struct Tolerant<T> {
    /// What decodes, a missing required field written in its place; `None` for a file with no readable mapping.
    pub value: Option<T>,
    /// Every fault, as the load words one.
    pub faults: Vec<String>,
    /// The key paths, as the file writes them, of what is not read.
    pub lost: Vec<String>,
    /// For each list an element was taken out of, the place in the file of each element that is left.
    pub places: BTreeMap<String, Vec<usize>>,
}

/// What one decode of the document says.
struct Probe<T> {
    value: Option<T>,
    missing: Vec<Marked>,
    refused: Option<Marked>,
}

struct Reading<'t> {
    tree: &'t mut Tree,
    root: Id,
    found: Vec<String>,
    lost: Vec<String>,
    places: BTreeMap<String, Vec<usize>>,
    probes: usize,
    more: bool,
}

/// One entry of the original document: its key, or none for a list element, its value and its place in the list.
struct Item {
    key: Option<(String, Id)>,
    value: Id,
    at: usize,
}

impl ConfigError {
    /// Read `T` of a bootstrap file field by field, and `R` of the whole text without its repeated keys.
    pub(crate) fn read_tolerant<T: de::DeserializeOwned, R: de::DeserializeOwned>(
        text: &str,
    ) -> (Tolerant<T>, Option<R>) {
        let mut answer = Tolerant {
            value: None,
            faults: Vec::new(),
            lost: Vec::new(),
            places: BTreeMap::new(),
        };
        let mut tree = match Tree::parse_as(text, false) {
            Ok(tree) => tree,
            Err(error) => {
                answer.faults.push(whole_fault(text, &error));
                return (answer, None);
            }
        };
        tree.bootstrap = true;
        answer.faults = tree.drop_repeated_hiding(true);
        let Some(root) = tree.root else {
            return (answer, None);
        };
        let raw = tree.whole().and_then(|_| {
            tree.reset();
            R::deserialize(tree.reader(root)).ok()
        });
        let mut reading = Reading {
            tree: &mut tree,
            root,
            found: Vec::new(),
            lost: Vec::new(),
            places: BTreeMap::new(),
            probes: 0,
            more: false,
        };
        answer.value = reading.run::<T>();
        answer.faults.append(&mut reading.found);
        answer
            .faults
            .extend(reading.more.then(|| "more faults are not told".to_owned()));
        answer.lost = reading.lost;
        answer.places = reading.places;
        (answer, raw)
    }
}

/// What a part of a flag or segments file gives field by field, and the places of its lists.
pub(in crate::flags) fn fields_of<T: de::DeserializeOwned>(
    tree: &mut Tree,
    part: &Part,
) -> (Option<T>, BTreeMap<String, Vec<usize>>) {
    // the alias budget of the file is not given anew to each part
    let spent = (tree.decodes.get(), tree.aliased.get());
    let mut reading = Reading {
        tree,
        root: part.id,
        found: Vec::new(),
        lost: Vec::new(),
        places: BTreeMap::new(),
        probes: 0,
        more: false,
    };
    let value = reading.run::<T>();
    let places = reading.places;
    tree.decodes.set(spent.0);
    tree.aliased.set(spent.1);
    (value, places)
}

/// `line` with each place in a list that an element was taken out of written as the file has it.
pub(crate) fn written_places(line: &str, places: &BTreeMap<String, Vec<usize>>) -> String {
    if places.is_empty() {
        return line.to_owned();
    }
    let subject = line.split_once(": ").map_or(line, |(path, _)| path);
    let part_of_path = |c: char| c.is_ascii_alphanumeric() || "_.-[]@".contains(c);
    let mut out = String::with_capacity(line.len());
    let mut own = String::new();
    let mut pieces = line.split('[');
    out.push_str(pieces.next().unwrap_or_default());
    for piece in pieces {
        let start = out.rfind(|c| !part_of_path(c)).map_or(0, |at| {
            at.saturating_add(out[at..].chars().next().map_or(1, char::len_utf8))
        });
        let list = out.get(start..).unwrap_or_default();
        // `protocols[0]` in the words of a rule is the list beside the one the line is about
        let kept = places.get(list).or_else(|| {
            places
                .iter()
                .find(|(path, _)| {
                    path.rsplit_once('.').is_some_and(|(above, name)| {
                        name == list && (own.starts_with(above) || subject.starts_with(above))
                    })
                })
                .map(|(_, kept)| kept)
        });
        out.push('[');
        let (number, rest) = piece.split_once(']').unwrap_or((piece, ""));
        let written = number
            .parse::<usize>()
            .ok()
            .and_then(|at| kept.and_then(|kept| kept.get(at)));
        match written {
            Some(at) => {
                out.push_str(&at.to_string());
                out.push(']');
                out.push_str(rest);
            }
            None => out.push_str(piece),
        }
        if own.is_empty() {
            own = out
                .split_once(": ")
                .map_or(out.as_str(), |(p, _)| p)
                .to_owned();
        }
    }
    out
}

impl Tree {
    fn reset(&mut self) {
        self.decodes.set(0);
        self.aliased.set(0);
        self.skipped.clear();
        *self.notes.borrow_mut() = Notes::default();
    }

    fn reader(&self, id: Id) -> Reader<'_> {
        Reader {
            tree: self,
            id,
            depth: 0,
            top: Values::Plain,
            aliased: false,
        }
    }

    fn pairs_of(&mut self, id: Id) -> Option<&mut Vec<(Id, Id)>> {
        match self.nodes.get_mut(id) {
            Some(Node::Map(pairs, _)) => Some(pairs),
            _ => None,
        }
    }

    /// Is `id` a value with nothing below it to read field by field?
    fn shell_less(&self, id: Id) -> bool {
        !matches!(self.nodes.get(id), Some(Node::Map(..) | Node::Seq(..)))
    }

    fn items_of(&mut self, id: Id) -> Option<&mut Vec<Id>> {
        match self.nodes.get_mut(id) {
            Some(Node::Seq(items, _)) => Some(items),
            _ => None,
        }
    }
}

impl Reading<'_> {
    /// One decode of the document as it stands. A missing required field is written for the length of the decode, so
    /// that it hides nothing; `keep` leaves them written.
    fn probe<T: de::DeserializeOwned>(&mut self, keep: bool) -> Probe<T> {
        self.probes = self.probes.saturating_add(1);
        let mut probe = Probe {
            value: None,
            missing: Vec::new(),
            refused: None,
        };
        let mut undo: Vec<(Id, Node)> = Vec::new();
        loop {
            self.tree.reset();
            let at = self.tree.places.get(self.root).copied().unwrap_or_default();
            let error = match T::deserialize(self.tree.reader(self.root)) {
                Ok(value) => {
                    probe.value = Some(value);
                    break;
                }
                Err(error) => error,
            };
            let marked = error.at(at).marked();
            let message = marked.error.to_string();
            if !message.contains(LACKS) {
                probe.refused = Some(marked);
                break;
            }
            let lacking = marked.node.unwrap_or(self.root);
            let sentinel = self.tree.value_of(lacking, "sentinel");
            for id in std::iter::once(lacking).chain(sentinel) {
                if let Some(node) = self.tree.nodes.get(id) {
                    undo.push((id, node.clone()));
                }
            }
            let from = message.find(LACKS).unwrap_or_default();
            let supplied = self
                .tree
                .supply(lacking, message.get(from..).unwrap_or_default());
            probe.missing.push(marked);
            if !supplied || probe.missing.len() > MAX_FAULTS {
                probe.refused = probe.missing.pop();
                break;
            }
        }
        if !keep {
            while let Some((id, node)) = undo.pop() {
                self.tree.fill(id, node);
            }
        }
        probe
    }

    fn run<T: de::DeserializeOwned>(&mut self) -> Option<T> {
        let original = self.root;
        let whole: Probe<T> = self.probe(false);
        let empty = match self.tree.nodes.get(self.tree.target(original)) {
            Some(Node::Map(_, tag)) => Node::Map(Vec::new(), tag.clone()),
            // no mapping: there is nothing to read field by field
            _ => {
                let probe: Probe<T> = self.probe(true);
                self.tell(probe.refused);
                for missing in probe.missing {
                    self.tell(Some(missing));
                }
                return probe.value;
            }
        };
        // a file that decodes but for what it lacks is read as it is
        if whole.refused.is_some() {
            let at = self.tree.places.get(original).copied().unwrap_or_default();
            self.root = self.tree.add(empty, at);
            self.fill_from::<T>(self.tree.target(original), self.root, "", 0);
        }
        let last: Probe<T> = self.probe(true);
        for missing in last.missing {
            let field = missing.error.to_string();
            let field = field
                .split_once(LACKS)
                .and_then(|(_, rest)| rest.split_once('`'))
                .map(|(field, _)| field.to_owned())
                .unwrap_or_default();
            let fault = self.line_of(missing);
            // a field whose value was refused is not missing from the file
            let path = fault.strip_prefix("yaml: ").unwrap_or(&fault);
            let above = path.split_once(": ").map_or("", |(path, _)| path);
            let written = if above.is_empty() || above.starts_with("missing") {
                field
            } else {
                format!("{above}.{field}")
            };
            if !self.lost.contains(&written) {
                self.push(fault);
            }
        }
        self.tell(last.refused);
        last.value
    }

    fn line_of(&self, mut marked: Marked) -> String {
        // names of the bootstrap file can hold a secret
        for step in &mut marked.path {
            *step = shown_key(step);
        }
        written_places(&told_fault(marked, true).to_string(), &self.places)
    }

    fn push(&mut self, fault: String) {
        if self.found.contains(&fault) {
            return;
        }
        if self.found.len() >= MAX_FAULTS {
            self.more = true;
        } else {
            self.found.push(fault);
        }
    }

    fn tell(&mut self, marked: Option<Marked>) {
        if let Some(marked) = marked {
            let fault = self.line_of(marked);
            self.push(fault);
        }
    }

    /// A fault of the field at `path`. The load words one of a connection at the connection, so the field is named.
    fn tell_field(&mut self, marked: Option<Marked>, path: &str, at: Id) {
        let Some(marked) = marked else {
            return;
        };
        let line = self.tree.places.get(at).map_or(0, |place| place.0);
        let mut fault = self.line_of(marked);
        let told = fault.strip_prefix("yaml: ").unwrap_or(&fault);
        let named = told.split_once(": ").map_or("", |(path, _)| path);
        let buffered = named.starts_with("connections.")
            && path.len() > named.len()
            && !told.contains("unknown field");
        if buffered {
            fault = format!("{fault} ({path}, line {line})");
        }
        self.push(fault);
    }

    fn items(&mut self, original: Id) -> Vec<Item> {
        match self.tree.nodes.get(original) {
            Some(Node::Seq(items, _)) => items
                .iter()
                .enumerate()
                .map(|(at, value)| Item {
                    key: None,
                    value: *value,
                    at,
                })
                .collect(),
            Some(Node::Map(pairs, _)) => {
                // merge keys are not expanded here: the bootstrap file takes none, and the decode refuses one
                let mut items: Vec<Item> = pairs
                    .iter()
                    .enumerate()
                    .map(|(at, (key, value))| Item {
                        key: Some(match self.tree.nodes.get(self.tree.target(*key)) {
                            Some(Node::Scalar(scalar)) => (scalar.text.clone(), *key),
                            _ => (String::new(), *key),
                        }),
                        value: *value,
                        at,
                    })
                    .collect();
                items.sort_by_key(|item| {
                    !item
                        .key
                        .as_ref()
                        .is_some_and(|(name, _)| KINDS.contains(&name.as_str()))
                });
                items
            }
            _ => Vec::new(),
        }
    }

    /// An empty collection of the kind of `id`, with the keys that say which kind it is.
    fn shell(&mut self, id: Id) -> Option<Id> {
        let node = match self.tree.nodes.get(id)? {
            Node::Seq(_, tag) => Node::Seq(Vec::new(), tag.clone()),
            Node::Map(pairs, tag) => {
                let kinds = pairs
                    .iter()
                    .filter(|(key, _)| {
                        matches!(self.tree.nodes.get(self.tree.target(*key)),
                            Some(Node::Scalar(key)) if KINDS.contains(&key.text.as_str()))
                    })
                    .copied()
                    .collect();
                Node::Map(kinds, tag.clone())
            }
            Node::Open | Node::Scalar(_) | Node::Alias(_) => return None,
        };
        if self.tree.is_null(id) {
            return None;
        }
        let at = self.tree.places.get(id).copied().unwrap_or_default();
        Some(self.tree.add(node, at))
    }

    /// Put the entry into `into`, with `value` for its value.
    fn put(&mut self, into: Id, item: &Item, value: Id) {
        if let Some((_, key)) = &item.key {
            if let Some(pairs) = self.tree.pairs_of(into) {
                pairs.push((*key, value));
            }
        } else if let Some(items) = self.tree.items_of(into) {
            items.push(value);
        }
    }

    fn take_back(&mut self, into: Id, item: &Item) {
        if item.key.is_some() {
            if let Some(pairs) = self.tree.pairs_of(into) {
                pairs.pop();
            }
        } else if let Some(items) = self.tree.items_of(into) {
            items.pop();
        }
    }

    /// Fill `into` with the entries of `original` that decode.
    fn fill_from<T: de::DeserializeOwned>(
        &mut self,
        original: Id,
        into: Id,
        path: &str,
        depth: usize,
    ) {
        let holds = |tree: &Tree, key: Id| matches!(tree.nodes.get(into), Some(Node::Map(pairs, _)) if pairs.iter().any(|(k, _)| *k == key));
        let items: Vec<Item> = self
            .items(original)
            .into_iter()
            .filter(|item| {
                !item
                    .key
                    .as_ref()
                    .is_some_and(|(_, key)| holds(self.tree, *key))
            })
            .collect();
        let mut kept = Vec::new();
        self.fill_range::<T>(into, &items, (path, depth), &mut kept);
        if kept.len() < items.len() && matches!(self.tree.nodes.get(into), Some(Node::Seq(..))) {
            self.places.insert(path.to_owned(), kept);
        }
    }

    /// Put `items` into `into`, all at once if the decode takes them, else by halves.
    fn fill_range<T: de::DeserializeOwned>(
        &mut self,
        into: Id,
        items: &[Item],
        (path, depth): (&str, usize),
        kept: &mut Vec<usize>,
    ) {
        if self.probes >= MAX_PROBES || depth > MAX_DEPTH {
            self.more = true;
            return;
        }
        if let [item] = items {
            self.fill_one::<T>(into, item, (path, depth), kept);
            return;
        }
        if items.is_empty() {
            return;
        }
        for item in items {
            self.put(into, item, item.value);
        }
        if self.probe::<T>(false).refused.is_none() {
            kept.extend(items.iter().map(|item| item.at));
            return;
        }
        for item in items {
            self.take_back(into, item);
        }
        let (first, second) = items.split_at(items.len() / 2);
        self.fill_range::<T>(into, first, (path, depth), kept);
        self.fill_range::<T>(into, second, (path, depth), kept);
    }

    fn fill_one<T: de::DeserializeOwned>(
        &mut self,
        into: Id,
        item: &Item,
        (path, depth): (&str, usize),
        kept: &mut Vec<usize>,
    ) {
        let name = item.key.as_ref().map(|(name, _)| shown_key(name));
        let here = match &name {
            Some(name) if path.is_empty() => name.clone(),
            Some(name) => format!("{path}.{name}"),
            None => format!("{path}[{}]", item.at),
        };
        // a field that no value written here gives is told at the end, not held against this one
        let taken = |probe: &Probe<T>| {
            probe
                .refused
                .as_ref()
                .is_none_or(|fault| fault.error.to_string().contains(LACKS))
        };
        let value = self.tree.target(item.value);
        if let Some(shell) = self.shell(value) {
            self.put(into, item, shell);
            let probe: Probe<T> = self.probe(false);
            if probe.refused.is_none() {
                self.fill_from::<T>(value, shell, &here, depth.saturating_add(1));
                kept.push(item.at);
                return;
            }
            self.take_back(into, item);
        }
        // a scalar, or a collection that is taken as a whole or not at all
        self.put(into, item, item.value);
        let probe: Probe<T> = self.probe(false);
        // a mapping that lacks what it must have is not taken: it would hold back its siblings
        if probe.refused.is_none() || (self.tree.shell_less(value) && taken(&probe)) {
            kept.push(item.at);
            return;
        }
        self.take_back(into, item);
        let at = item.key.as_ref().map_or(item.value, |(_, key)| *key);
        self.tell_field(probe.refused, &here, at);
        self.lost.push(here);
    }
}
