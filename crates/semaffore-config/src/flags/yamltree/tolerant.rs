//! The reading of a check: a refused value, an unknown key or a repeated key costs only its own field.
//!
//! The typed decode of the load judges: the document is built again entry by entry, each entry kept only when the
//! decode takes it, so nothing about a type is written here a second time and no fault of one field hides another.

use std::collections::{BTreeMap, BTreeSet};

use serde::de;

use super::{
    Id, MAX_DEPTH, MAX_FAULTS, Marked, Node, Notes, Part, PathStep, Reader, Scalar, ScalarStyle,
    Tree, Values, is_named, path_text, told_fault, whole_fault,
};
use crate::Names;
use crate::error::{ConfigError, YamlError};
use crate::rules::{Tolerant, written_places};
use crate::{Told, UNWRITTEN, schema};

/// The keys that say which kind a mapping of a document without a schema is: nothing else of it can be judged without
/// them. A file with a schema names the one of each mapping there.
const KINDS: [&str; 3] = ["type", "kind", "version"];

/// Where a reading is in the schema of its document.
#[derive(Clone, Copy)]
enum At {
    /// The document has none: every key is told.
    Free,
    Known(&'static schema::Node),
    /// Below a key that is not told.
    Cut,
}

impl At {
    fn below(self, step: schema::Step<'_>) -> Self {
        match self {
            Self::Known(node) => node.below(step).map_or(Self::Cut, Self::Known),
            Self::Free | Self::Cut => self,
        }
    }

    /// Whether `key` of the mapping here is a setting or a name the schema accepts.
    fn knows(self, key: &str) -> bool {
        match self {
            Self::Free => true,
            Self::Known(node) => node.knows(key),
            Self::Cut => false,
        }
    }

    /// The keys that say which kind the mapping here is.
    const fn kinds(self) -> &'static [&'static str] {
        match self {
            Self::Free => &KINDS,
            Self::Known(schema::Node::Struct { tag: Some(tag), .. }) => std::slice::from_ref(tag),
            Self::Known(_) | Self::Cut => &[],
        }
    }
}

fn below_key(path: &str, key: &str) -> String {
    if path.is_empty() {
        key.to_owned()
    } else {
        format!("{path}.{key}")
    }
}

/// Each entry is judged in a document that holds nothing but the mappings around it, so a reading costs one decode for
/// each value. The bound, this many decodes for each node of the file, only stops aliases that multiply.
const PROBES_PER_NODE: usize = 4;
const PROBES_AT_LEAST: usize = 4096;

/// The most entries of one mapping or list that are added one by one, which costs a decode of all of them each.
const MAX_JOINT: usize = 256;

const CUT: &str = "parts of the file hold more values than are read and are not checked";

/// The most missing fields that one decode supplies: each costs a decode of its own.
const MAX_SUPPLIED: usize = 256;

const LACKS: &str = "missing field `";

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
    told: BTreeSet<String>,
    lost: Vec<String>,
    places: BTreeMap<String, Vec<usize>>,
    probes: usize,
    /// The text that was copied before this reading ([`Tree::copy`]): each decode starts from it.
    copied: usize,
    /// The most probes, from the size of the file as it was written: the reading adds nodes of its own.
    bound: usize,
    cut: bool,
    stand_in: bool,
    /// The lists that stand below a merge key, among those the reading added.
    merged: BTreeSet<Id>,
    /// Where `root` is in the schema of the document.
    at: At,
}

/// One entry of the original document: its key, or none for a list element, its value and its place in the list.
struct Item {
    key: Option<(String, Id)>,
    value: Id,
    at: usize,
}

impl ConfigError {
    /// Read `T` of a bootstrap file field by field, and `R` of the whole text without its repeated keys. With
    /// `stand_in` a refused value that a stand-in fits still counts as written, so that the rules of a value's presence
    /// hold; it is told and listed as not read all the same.
    pub(crate) fn read_tolerant<T: de::DeserializeOwned, R: de::DeserializeOwned>(
        text: &str,
        stand_in: bool,
    ) -> (Tolerant<T>, Option<R>) {
        let mut answer = Tolerant {
            value: None,
            faults: Vec::new(),
            lost: Vec::new(),
            places: BTreeMap::new(),
            cut: false,
            written: Names::default(),
        };
        let mut tree = match Tree::parse_as(text, false) {
            Ok(tree) => tree,
            Err(error) => {
                answer.faults.push(whole_fault(text, &error));
                return (answer, None);
            }
        };
        tree.bootstrap = true;
        tree.schema = Some(schema::BOOTSTRAP);
        // before a repeated key is dropped: every place that is shown counts the keys as written
        answer.written = tree.names();
        answer.faults = tree.drop_repeated_hiding(true, MAX_FAULTS);
        let Some(root) = tree.root else {
            return (answer, None);
        };
        let raw = tree.whole().and_then(|_| {
            tree.reset();
            R::deserialize(tree.reader(root)).ok()
        });
        let mut reading = Reading::new(&mut tree, root);
        reading.stand_in = stand_in;
        reading.at = At::Known(schema::BOOTSTRAP);
        answer.value = reading.run::<T>();
        let more = reading.found.len().saturating_sub(MAX_FAULTS);
        reading.found.truncate(MAX_FAULTS);
        answer.faults.append(&mut reading.found);
        answer
            .faults
            .extend((more > 0).then(|| format!("{more} more faults are not told")));
        answer.faults.extend(reading.cut.then(|| CUT.to_owned()));
        answer.cut = reading.cut;
        answer.lost = reading.lost;
        answer.places = reading.places;
        (answer, raw)
    }
}

/// What a part of a flag, flag set or segments file gives field by field.
pub(in crate::flags) struct Fields<T> {
    pub(in crate::flags) value: Option<T>,
    /// For each list an element was taken out of, the place in the file of each element that is left.
    pub(in crate::flags) places: BTreeMap<String, Vec<usize>>,
    /// The key paths, below the part, of every value that is not read.
    pub(in crate::flags) lost: Vec<String>,
}

pub(in crate::flags) fn fields_of<T: de::DeserializeOwned>(
    tree: &mut Tree,
    part: &Part,
) -> Fields<T> {
    // the alias budget of the file is not given anew to each part
    let spent = (tree.decodes.get(), tree.aliased.get());
    let copied = tree.copied.get();
    let mut reading = Reading::new(tree, part.id);
    // what the value that is kept copies stays counted
    reading.copied = copied;
    let value = reading.run::<T>();
    let (places, lost) = (reading.places, reading.lost);
    tree.decodes.set(spent.0);
    tree.aliased.set(spent.1);
    Fields {
        value,
        places,
        lost,
    }
}

impl Tree {
    fn reset(&mut self) {
        self.decodes.set(0);
        self.aliased.set(0);
        self.copied.set(0);
        self.skipped.clear();
        *self.notes.borrow_mut() = Notes::default();
    }

    const fn reader(&self, id: Id) -> Reader<'_> {
        Reader {
            tree: self,
            id,
            depth: 0,
            top: Values::Plain,
            aliased: false,
            passed: None,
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

impl<'t> Reading<'t> {
    fn new(tree: &'t mut Tree, root: Id) -> Self {
        let bound = tree
            .nodes
            .len()
            .saturating_mul(PROBES_PER_NODE)
            .max(PROBES_AT_LEAST);
        Self {
            bound,
            tree,
            root,
            found: Vec::new(),
            told: BTreeSet::new(),
            lost: Vec::new(),
            places: BTreeMap::new(),
            probes: 0,
            copied: 0,
            cut: false,
            stand_in: false,
            merged: BTreeSet::new(),
            at: At::Free,
        }
    }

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
            self.tree.copied.set(self.copied);
            let at = self.tree.places.get(self.root).copied().unwrap_or_default();
            let error = match T::deserialize(self.tree.reader(self.root)) {
                Ok(value) => {
                    probe.value = Some(value);
                    break;
                }
                Err(error) => error,
            };
            probe.refused = self.supply_missing(error.at(at).marked(), &mut probe, &mut undo);
            if probe.refused.is_some() {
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

    /// Write the field that `marked` says is missing, for one more decode.
    /// Returns `marked` when it is what the decode refuses: not a missing field, or one that is not written.
    fn supply_missing<T>(
        &mut self,
        marked: Marked,
        probe: &mut Probe<T>,
        undo: &mut Vec<(Id, Node)>,
    ) -> Option<Marked> {
        let message = marked.error.to_string();
        if !message.contains(LACKS) {
            return Some(marked);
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
        // each retry is one more decode: the bound of the reading stops them, not how many faults are told
        self.probes = self.probes.saturating_add(1);
        if !supplied || probe.missing.len() >= MAX_SUPPLIED || self.spent() {
            self.cut |= supplied;
            return Some(marked);
        }
        probe.missing.push(marked);
        None
    }

    fn run<T: de::DeserializeOwned>(&mut self) -> Option<T> {
        let original = self.root;
        let whole: Probe<T> = self.probe(false);
        // no mapping: there is nothing to read field by field
        let Some(Node::Map(_, tag)) = self.tree.nodes.get(self.tree.target(original)) else {
            let probe: Probe<T> = self.probe(true);
            self.tell(probe.refused);
            for missing in probe.missing {
                self.tell(Some(missing));
            }
            return probe.value;
        };
        let empty = Node::Map(Vec::new(), tag.clone());
        // a file that decodes but for what it lacks is read as it is
        if whole.refused.is_some() {
            let at = self.tree.places.get(original).copied().unwrap_or_default();
            self.root = self.tree.add(empty, at);
            self.fill_from::<T>(self.tree.target(original), self.root, ("", self.at), 0);
        }
        let last: Probe<T> = self.probe(true);
        let mut absent = Vec::new();
        for missing in last.missing {
            let field = missing.error.to_string();
            let field = field
                .split_once(LACKS)
                .and_then(|(_, rest)| rest.split_once('`'))
                .map_or_default(|(field, _)| field.to_owned());
            // the reader places the list of a `sentinel` block at its connection, whose own list is written
            if self.tree.bootstrap && !missing.path.is_empty() && field != "addresses" {
                let mut told = missing.path.clone();
                self.tree.show_keys(&mut told);
                let above = written_places(&path_text(&told), &self.places);
                absent.push(format!("{above}.{field}"));
            }
            let fault = self.line_of(missing);
            // a field whose value was refused is not missing from the file
            let path = fault.strip_prefix("yaml: ").unwrap_or(&fault);
            let above = path.split_once(": ").map_or("", |(path, _)| path);
            let written = if above.is_empty() || above.starts_with("missing") {
                field
            } else {
                format!("{above}.{field}")
            };
            // the line of a `sentinel` block names its connection
            let below = format!("{above}.sentinel");
            let refused = |lost: &String| {
                *lost == written
                    || *lost == below
                    || lost
                        .strip_prefix(&below)
                        .is_some_and(|rest| rest.strip_prefix('.') == written.rsplit('.').next())
            };
            if !self.lost.iter().any(refused) {
                self.push(fault);
            }
        }
        self.lost.extend(absent);
        self.tell(last.refused);
        last.value
    }

    fn line_of(&self, marked: Marked) -> String {
        let schema = self.tree.schema;
        written_places(
            &told_fault(self.tree, marked, true, schema).to_string(),
            &self.places,
        )
    }

    /// A line says its path and place, so only one told twice is left out.
    fn push(&mut self, fault: String) {
        if self.told.insert(fault.clone()) {
            self.found.push(fault);
        }
    }

    fn tell(&mut self, marked: Option<Marked>) {
        if let Some(marked) = marked {
            let fault = self.line_of(marked);
            self.push(fault);
        }
    }

    /// A fault of the field at `path`. The reader of a block that says its own kind names no path below it, so the
    /// field is named.
    fn tell_field(&mut self, marked: Option<Marked>, (path, here): (&str, At), at: Id) {
        let Some(marked) = marked else {
            return;
        };
        let line = self.tree.places.get(at).map_or(0, |place| place.0);
        // a path cut where the schema ends already says all that may be said of what is below it
        let cut = self.tree.schema.is_some_and(|root| {
            root.told(marked.path.iter().rev().map(PathStep::step)) < marked.path.len()
        });
        let mut fault = self.line_of(marked);
        let told = fault.strip_prefix("yaml: ").unwrap_or(&fault);
        let named = told.split_once(": ").map_or("", |(path, _)| path);
        let buffered = !named.is_empty()
            && !named.contains(' ')
            && (path.len() > named.len() || matches!(here, At::Cut) && !cut)
            && path.starts_with(named)
            && !told.contains("unknown field");
        if buffered {
            let not = if matches!(here, At::Cut) {
                format!(": {}", YamlError::KEY_NOT_ALLOWED)
            } else {
                String::new()
            };
            fault = format!("{fault} ({path}, line {line}{not})");
        }
        self.push(fault);
    }

    /// The path of `item` of `into`, below `path`, as it may be told, and where that is in the schema: the path stops
    /// above a key that is not told. A merge key, and a place in its list, are no part of it: what they hold is of the
    /// mapping they are merged into.
    fn here_of(&self, (path, at): (&str, At), into: Id, item: &Item) -> (String, At) {
        let below = at.below(
            item.key
                .as_ref()
                .map_or(schema::Step::Item, |(name, _)| schema::Step::Key(name)),
        );
        if matches!(below, At::Cut)
            || is_merge(item)
            || (item.key.is_none() && self.merged.contains(&into))
        {
            return (path.to_owned(), below);
        }
        let here = match &item.key {
            Some((key, id)) => {
                // names of the bootstrap file can hold a secret: the path is built of what may be told, and that is
                // also what is matched against the rules, which are built the same way
                if self.tree.bootstrap {
                    let place = self.tree.key_place(*id);
                    let told = if is_named(path) {
                        Told::chosen(key, place)
                    } else if at.knows(key) {
                        Told::accepted(key)
                    } else {
                        Told::at(place)
                    };
                    below_key(path, &told.to_string())
                } else {
                    below_key(path, key)
                }
            }
            None => format!("{path}[{}]", item.at),
        };
        (here, below)
    }

    fn items(&self, original: Id, kinds: &[&str]) -> Vec<Item> {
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
                        .is_some_and(|(name, _)| kinds.contains(&name.as_str()))
                });
                items
            }
            _ => Vec::new(),
        }
    }

    /// An empty collection of the kind of `id`, with the keys that say which kind it is.
    fn shell(&mut self, id: Id, kinds: &[&str]) -> Option<Id> {
        let node = match self.tree.nodes.get(id)? {
            Node::Seq(_, tag) => Node::Seq(Vec::new(), tag.clone()),
            Node::Map(pairs, tag) => {
                let kept = pairs
                    .iter()
                    .filter(|(key, _)| {
                        matches!(self.tree.nodes.get(self.tree.target(*key)),
                            Some(Node::Scalar(key)) if kinds.contains(&key.text.as_str()))
                    })
                    .copied()
                    .collect();
                Node::Map(kept, tag.clone())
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

    const fn spent(&self) -> bool {
        self.probes >= self.bound
    }

    /// What the decode refuses the document for as it stands, a field it lacks aside.
    fn refuses<T: de::DeserializeOwned>(&mut self) -> Option<Marked> {
        let refused = self.probe::<T>(false).refused;
        refused.filter(|fault| !fault.error.to_string().contains(LACKS))
    }

    /// Fill `into` with the entries of `original` that decode, each judged without the others.
    fn fill_from<T: de::DeserializeOwned>(
        &mut self,
        original: Id,
        into: Id,
        (path, at): (&str, At),
        depth: usize,
    ) {
        let kinds = at.kinds();
        // the places of a list below a cut path, or below a merge key, would be taken for those of the setting it
        // stands below
        let placed = !matches!(at, At::Cut) && !self.merged.contains(&into);
        let items = self.items_not_held(original, into, kinds);
        let listed = placed && matches!(self.tree.nodes.get(into), Some(Node::Seq(..)));
        let mut good = self.fill_alone::<T>(into, &items, (path, at, depth), listed);
        let rest: Vec<(&Item, Id)> = good
            .iter()
            .filter(|(item, _)| !says_kind(item, kinds))
            .copied()
            .collect();
        for (item, value) in &rest {
            self.put(into, item, *value);
        }
        self.add_jointly::<T>(into, &rest, &mut good, (path, at));
        if listed && good.len() < items.len() {
            let mut kept: Vec<usize> = good.iter().map(|(item, _)| item.at).collect();
            kept.sort_unstable();
            self.places.insert(path.to_owned(), kept);
        }
    }

    /// The entries of `original` whose key `into` does not hold.
    fn items_not_held(&self, original: Id, into: Id, kinds: &[&str]) -> Vec<Item> {
        let holds = |tree: &Tree, key: Id| matches!(tree.nodes.get(into), Some(Node::Map(pairs, _)) if pairs.iter().any(|(k, _)| *k == key));
        self.items(original, kinds)
            .into_iter()
            .filter(|item| {
                !item
                    .key
                    .as_ref()
                    .is_some_and(|(_, key)| holds(self.tree, *key))
            })
            .collect()
    }

    /// The entries that decode, each judged alone, with the value that fits `into`. A list whose places are told
    /// (`listed`) names the place of the one at hand.
    fn fill_alone<'i, T: de::DeserializeOwned>(
        &mut self,
        into: Id,
        items: &'i [Item],
        (path, at, depth): (&str, At, usize),
        listed: bool,
    ) -> Vec<(&'i Item, Id)> {
        let kinds = at.kinds();
        let mut good: Vec<(&Item, Id)> = Vec::with_capacity(items.len());
        for item in items {
            if depth > MAX_DEPTH || self.spent() {
                self.cut = true;
                self.lost.push(path.to_owned());
                break;
            }
            // the only element of the probe stands for the one of this place in the file
            if listed {
                self.places.insert(path.to_owned(), vec![item.at]);
            }
            if let Some(value) = self.fill_one::<T>(into, item, (path, at), depth) {
                // what says the kind of the mapping stays for the entries after it
                if says_kind(item, kinds) {
                    self.put(into, item, value);
                }
                good.push((item, value));
            }
        }
        if listed {
            self.places.remove(path);
        }
        good
    }

    /// Entries that decode alone and not together are added to `into` one by one; the one that does not fit is told and
    /// leaves `good`.
    fn add_jointly<T: de::DeserializeOwned>(
        &mut self,
        into: Id,
        rest: &[(&Item, Id)],
        good: &mut Vec<(&Item, Id)>,
        (path, at): (&str, At),
    ) {
        if !rest.is_empty() && self.refuses::<T>().is_some() {
            for (item, _) in rest.iter().rev() {
                self.take_back(into, item);
            }
            for (added, (item, value)) in rest.iter().enumerate() {
                if added >= MAX_JOINT {
                    self.cut = true;
                    self.lost.push(path.to_owned());
                    break;
                }
                self.put(into, item, *value);
                if let Some(fault) = self.refuses::<T>() {
                    self.take_back(into, item);
                    good.retain(|(kept, _)| kept.at != item.at);
                    let (here, below) = self.here_of((path, at), into, item);
                    let node = item.key.as_ref().map_or(item.value, |(_, key)| *key);
                    self.tell_field(Some(fault), (&here, below), node);
                    self.lost.push(here);
                }
            }
        }
    }

    /// The value to keep for `item`, judged in `into` and taken out of it again; `None` for one that is refused.
    fn fill_one<T: de::DeserializeOwned>(
        &mut self,
        into: Id,
        item: &Item,
        (path, at): (&str, At),
        depth: usize,
    ) -> Option<Id> {
        let (here, below) = self.here_of((path, at), into, item);
        // a field that no value written here gives is told at the end, not held against this one
        let taken = |probe: &Probe<T>| {
            probe
                .refused
                .as_ref()
                .is_none_or(|fault| fault.error.to_string().contains(LACKS))
        };
        let value = self.tree.target(item.value);
        if let Some(shell) = self.shell(value, below.kinds()) {
            if is_merge(item) && matches!(self.tree.nodes.get(shell), Some(Node::Seq(..))) {
                self.merged.insert(shell);
            }
            self.put(into, item, shell);
            let probe: Probe<T> = self.probe(false);
            if probe.refused.is_none() {
                self.fill_from::<T>(value, shell, (&here, below), depth.saturating_add(1));
                self.take_back(into, item);
                return Some(shell);
            }
            self.take_back(into, item);
        }
        // a scalar, or a collection that is taken as a whole or not at all
        self.put(into, item, item.value);
        let probe: Probe<T> = self.probe(false);
        self.take_back(into, item);
        // a mapping that lacks what it must have is not taken: it would hold back its siblings
        if probe.refused.is_none() || (self.tree.shell_less(value) && taken(&probe)) {
            return Some(item.value);
        }
        let node = item.key.as_ref().map_or(item.value, |(_, key)| *key);
        self.tell_field(probe.refused, (&here, below), node);
        self.lost.push(here);
        if self.stand_in && !says_kind(item, at.kinds()) {
            return self.stand_in_for::<T>(into, item);
        }
        None
    }

    /// The first stand-in that the decode takes where the value of `item` stands: a name, a number, a duration, a
    /// switch or an empty list.
    fn stand_in_for<T: de::DeserializeOwned>(&mut self, into: Id, item: &Item) -> Option<Id> {
        let at = self
            .tree
            .places
            .get(item.value)
            .copied()
            .unwrap_or_default();
        let stands = [Some(UNWRITTEN), Some("1"), Some("1s"), Some("false"), None];
        for stand in stands {
            let node = stand.map_or_else(
                || Node::Seq(Vec::new(), None),
                |text| {
                    Node::Scalar(Scalar {
                        text: text.to_owned(),
                        style: ScalarStyle::Plain,
                        tag: None,
                    })
                },
            );
            let value = self.tree.add(node, at);
            self.put(into, item, value);
            let refused = self.probe::<T>(false).refused;
            self.take_back(into, item);
            if refused.is_none() {
                return Some(value);
            }
        }
        None
    }
}

fn is_merge(item: &Item) -> bool {
    item.key.as_ref().is_some_and(|(name, _)| name == "<<")
}

fn says_kind(item: &Item, kinds: &[&str]) -> bool {
    item.key
        .as_ref()
        .is_some_and(|(name, _)| kinds.contains(&name.as_str()))
}
