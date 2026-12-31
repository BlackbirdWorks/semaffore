//! The walks over a parsed [`Tree`].

use super::super::events::Event;
use super::super::events::Events;
use super::super::events::read_ahead;
use super::reader::Reader;
use super::reader::Walked;
use super::scalars::Resolved;
use super::scalars::node_tag;
use super::scalars::scalar_value;
use super::{
    ALIAS_MIN_COUNT, ALIAS_MIN_DECODES, Beside, Builder, Entry, Id, Keys, MAX_ALIASED_BYTES,
    MAX_CHECKED_PATHS, MAX_CLIENT_DEPTH, MAX_DEPTH, NOT_STRING, NameReading, Named, Node, Notes,
    ReadError, SECOND_DOCUMENT, Scalar, Step, Stop, TAG_AT, TOO_BIG, Tree, UnknownKeys, Values,
    after_close, allowed_alias_ratio, is_merge_key, push_capped,
};
use crate::Names;
use crate::Place;
use crate::Told;
use crate::error::ConfigError;
use crate::error::YamlError;
use serde::Deserialize;
use std::cell::Cell;
use std::cell::RefCell;
use std::cmp::Ordering;
use std::collections::BTreeMap;
use std::collections::BTreeSet;
use std::sync::Arc;

impl Tree {
    pub(super) fn fill(&mut self, id: Id, node: Node) {
        if let Some(slot) = self.nodes.get_mut(id) {
            *slot = node;
        }
    }

    pub(super) fn add(&mut self, node: Node, at: (usize, usize)) -> Id {
        self.nodes.push(node);
        self.places.push(at);
        self.nodes.len().saturating_sub(1)
    }

    /// Read the first document of `text`; a second document, a syntax error and a size over the bounds are refused.
    ///
    /// # Errors
    /// The reason the file is refused.
    pub(in crate::flags) fn parse(text: &str) -> Result<Self, ConfigError> {
        Self::parse_as(text, false)
    }

    /// As [`Tree::parse`]; with `loose_tail` the text is read as semaphore reads a flag set file: a second document is
    /// refused only if it can be read to its end, and a fault behind the first one is looked at only as far as
    /// `yaml.v3` reads ahead ([`read_ahead`]).
    pub(super) fn parse_as(text: &str, loose_tail: bool) -> Result<Self, ConfigError> {
        Self::build(text, loose_tail).map_err(|stop| match stop {
            Stop::Refused(reason) => ConfigError::invalid("variations", reason),
            Stop::Syntax(problem, at) => ConfigError::Yaml(YamlError::new(problem, at)),
        })
    }

    pub(super) fn build(text: &str, loose_tail: bool) -> Result<Self, Stop> {
        let mut builder = Builder {
            tree: Self::empty(),
            anchors: BTreeMap::new(),
            stack: Vec::new(),
        };
        // where the first document ended
        let mut closed = None;
        let mut second = false;
        let read = Events::new(text).for_each(|event, at| {
            if closed.is_some() {
                return after_close(text, &event, loose_tail, &mut second);
            }
            if let Event::DocumentEnd(end) = event {
                closed = Some(end);
            }
            builder.take(event, at)?;
            Ok(true)
        });
        let tree = builder.tree;
        match closed {
            // something stands behind the first document; a second one that was read whole stays refused
            Some(end)
                if loose_tail
                    && (second || read.is_err())
                    && !matches!(read, Err(Stop::Refused(SECOND_DOCUMENT))) =>
            {
                read_ahead(text, end)?;
                Ok(tree)
            }
            Some(_) | None => read.map(|()| tree),
        }
    }

    /// The walk of the flag check of `semaphore` (`checkYAMLNode`) before its decode: every alias of the document is
    /// followed, one that no field reads too, down to [`MAX_DEPTH`] and for `steps` nodes reached through aliases. An
    /// alias inside its own anchor never ends, and so is refused. `semaphore` decodes a file without an alias flag by
    /// flag and walks nothing (`FlagsTree.Entries`).
    pub(in crate::flags) fn expands_within(&self, steps: usize) -> bool {
        // the node of the document is at depth 0, its content at 1
        let aliased = self.nodes.iter().any(|node| matches!(node, Node::Alias(_)));
        !aliased
            || self
                .root
                .is_none_or(|root| self.walk_within(root, 1, false, &mut { steps }))
    }

    pub(super) fn walk_within(
        &self,
        id: Id,
        depth: usize,
        expanding: bool,
        left: &mut usize,
    ) -> bool {
        if depth > MAX_DEPTH {
            return false;
        }
        if expanding {
            let Some(rest) = left.checked_sub(1) else {
                return false;
            };
            *left = rest;
        }
        let below = depth.saturating_add(1);
        let mut within = |id: &Id, expanding| self.walk_within(*id, below, expanding, left);
        match self.nodes.get(id) {
            Some(Node::Alias(target)) => within(target, true),
            Some(Node::Seq(items, _)) => items.iter().all(|item| within(item, expanding)),
            Some(Node::Map(pairs, _)) => pairs
                .iter()
                .all(|(key, value)| within(key, expanding) && within(value, expanding)),
            Some(Node::Open | Node::Scalar(_)) | None => true,
        }
    }

    pub(super) fn empty() -> Self {
        Self {
            nodes: Vec::new(),
            places: Vec::new(),
            root: None,
            cyclic: BTreeSet::new(),
            decodes: Cell::new(0),
            aliased: Cell::new(0),
            copied: Cell::new(0),
            max_copied: MAX_ALIASED_BYTES,
            walking: Cell::new(false),
            any_keys: Cell::new(false),
            notes: RefCell::default(),
            tagged_null_collections_kept: false,
            bootstrap: false,
            schema: None,
            skipped: BTreeSet::new(),
            repeats: false,
            beside: Beside::Names,
        }
    }

    pub(super) fn enter(&self, step: Step) {
        self.notes.borrow_mut().stack.push(step);
    }

    pub(super) fn leave(&self) {
        self.notes.borrow_mut().stack.pop();
    }

    /// The key being read is one no typed struct has: count it, and keep its path if it is among the first.
    pub(super) fn note_unknown(&self) {
        let mut notes = self.notes.borrow_mut();
        let Notes {
            stack,
            first,
            all,
            count,
        } = &mut *notes;
        *count = count.saturating_add(1);
        if self.repeats {
            all.push(stack.clone());
        }
        let at = first.partition_point(|kept| self.path_order(kept, stack).is_le());
        if at < MAX_CHECKED_PATHS {
            first.truncate(MAX_CHECKED_PATHS - 1);
            first.insert(at, stack.clone());
        }
    }

    pub(super) fn path_order(&self, left: &[Step], right: &[Step]) -> Ordering {
        left.iter()
            .zip(right)
            .map(|(left, right)| match (left, right) {
                // the same key node: its name, however long, is not compared with itself
                (Step::Key(left), Step::Key(right)) if left == right => Ordering::Equal,
                _ => self.named(*left).cmp(&self.named(*right)),
            })
            .find(|order| order.is_ne())
            .unwrap_or_else(|| left.len().cmp(&right.len()))
    }

    pub(super) fn named(&self, step: Step) -> Named<'_> {
        match step {
            Step::Index(index) => Named::Index(index),
            Step::Key(id) => match self.nodes.get(self.target(id)) {
                Some(Node::Scalar(key)) => Named::Key(&key.text),
                Some(Node::Open | Node::Seq(..) | Node::Map(..) | Node::Alias(_)) | None => {
                    Named::Key("")
                }
            },
        }
    }

    /// The pairs of the mapping `id`, none for a node that is no mapping.
    pub(super) fn mapping(&self, id: Option<Id>) -> &[(Id, Id)] {
        match id.and_then(|id| self.nodes.get(self.target(id))) {
            Some(Node::Map(pairs, _)) => pairs,
            Some(Node::Open | Node::Scalar(_) | Node::Seq(..) | Node::Alias(_)) | None => &[],
        }
    }

    /// The value of the first key `name` of the mapping `id`, else of the first mapping that its merge keys bring in
    /// and that has one.
    pub(super) fn field_in(&self, id: Id, name: &str, reading: &mut NameReading) -> Option<Id> {
        // a list, not a recursion: anchors can chain any number of merges
        let (mut next, mut seen) = (vec![id], BTreeSet::new());
        while let Some(id) = next.pop() {
            if !seen.insert(self.target(id)) {
                continue;
            }
            match self.own_field(id, name, reading) {
                Ok(value) => return Some(value),
                // last in, first out: the first one written is looked at first
                Err(merged) => {
                    for value in merged.into_iter().rev() {
                        self.look_at_merged(value, &mut next, reading);
                    }
                }
            }
        }
        None
    }

    /// The value of the first key `name` that the mapping `id` writes itself, else what its merge keys name.
    pub(super) fn own_field(
        &self,
        id: Id,
        name: &str,
        reading: &mut NameReading,
    ) -> Result<Id, Vec<Id>> {
        let mut merged = Vec::new();
        for (key, value) in self.mapping(Some(id)).iter().take_while(|_| reading.pay(0)) {
            if self.scalar_text(*key) == Some(name) {
                return Ok(*value);
            }
            if self.is_merge(*key) {
                merged.push(*value);
            }
        }
        Err(merged)
    }

    /// Put what the merge value `value` names on `next`, the first one on top.
    pub(super) fn look_at_merged(&self, value: Id, next: &mut Vec<Id>, reading: &mut NameReading) {
        if let Some(Node::Seq(items, _)) = self.nodes.get(self.target(value)) {
            let items = items.iter().take_while(|_| reading.pay(0));
            next.extend(items.copied().collect::<Vec<_>>().into_iter().rev());
        } else {
            next.push(value);
        }
    }

    pub(super) fn is_merge(&self, key: Id) -> bool {
        match self.nodes.get(self.target(key)) {
            Some(Node::Scalar(scalar)) => is_merge_key(scalar, &node_tag(scalar)),
            Some(Node::Open | Node::Map(..) | Node::Seq(..) | Node::Alias(_)) | None => false,
        }
    }

    /// Every key of the mapping `block` of the root, a repeated one too, in the order of the file, with where it
    /// stands. All are kept, as they are no more than the file writes; past the budget a key has no place.
    pub(super) fn written_keys(
        &self,
        block: &str,
        reading: &mut NameReading,
    ) -> Vec<(Arc<str>, Place)> {
        let pairs = self.mapping(self.node_at(&[block]));
        pairs
            .iter()
            .map(|(key, _)| {
                let place = if reading.pay(0) {
                    self.key_place(*key)
                } else {
                    Place::Unknown
                };
                (reading.text(self, *key), place)
            })
            .collect()
    }

    /// Of each mapping `block` of the root, the values of its entries by their names, the first of a name only.
    pub(super) fn entries_of(
        &self,
        block: &str,
        reading: &mut NameReading,
    ) -> Vec<(Arc<str>, Id, Place)> {
        let (mut nodes, mut names) = (BTreeSet::new(), BTreeSet::new());
        let mut found = Vec::new();
        for (key, value) in self.mapping(self.node_at(&[block])) {
            // by node first: a long name that many aliases name is then not compared once for each
            if !reading.pay(0) {
                break;
            }
            if nodes.insert(self.target(*key)) {
                let name = reading.text(self, *key);
                if names.insert(Arc::clone(&name)) {
                    found.push((name, *value, self.key_place(*key)));
                }
            }
        }
        found
    }

    /// Of each list of the root that was read without some elements ([`judge`]), where in the file those that are
    /// left stand.
    pub(super) fn places_left(&self) -> BTreeMap<String, Vec<usize>> {
        let lists = ["flags", "segments"].into_iter().filter_map(|list| {
            let Node::Seq(items, _) = self.nodes.get(self.target(self.node_at(&[list])?))? else {
                return None;
            };
            let kept = items.iter().enumerate();
            let kept = kept.filter(|(_, id)| !self.skipped.contains(*id));
            let kept: Vec<usize> = kept.map(|(at, _)| at).collect();
            (kept.len() < items.len()).then(|| (list.to_owned(), kept))
        });
        lists.collect()
    }

    /// The node at `path`: a step is a key of a mapping or the index of a list.
    pub(super) fn node_at(&self, path: &[&str]) -> Option<Id> {
        path.iter().try_fold(self.root?, |id, wanted| {
            match self.nodes.get(self.target(id))? {
                Node::Map(pairs, _) => pairs
                    .iter()
                    .find(|(key, _)| self.scalar_text(*key) == Some(wanted))
                    .map(|(_, value)| *value),
                Node::Seq(items, _) => items.get(wanted.parse::<usize>().ok()?).copied(),
                Node::Open | Node::Scalar(_) | Node::Alias(_) => None,
            }
        })
    }

    pub(super) fn scalar_text(&self, id: Id) -> Option<&str> {
        match self.nodes.get(self.target(id)) {
            Some(Node::Scalar(scalar)) => Some(&scalar.text),
            Some(Node::Open | Node::Seq(..) | Node::Map(..) | Node::Alias(_)) | None => None,
        }
    }

    /// The keys of the mapping `id` and of the mappings below it, `\0` between the steps of a nested one. No setting
    /// is deeper than three steps.
    pub(super) fn keys_below(
        &self,
        id: Id,
        (depth, prefix): (usize, &str),
        keys: &mut Vec<(String, Place)>,
        reading: &mut NameReading,
    ) {
        for (key, value) in self.mapping(Some(id)) {
            let text = self.scalar_text(*key).unwrap_or_default();
            if !reading.pay(prefix.len().saturating_add(text.len())) {
                return;
            }
            let joined = format!("{prefix}{text}");
            // an alias that names its own anchor ends here too
            if depth < MAX_CLIENT_DEPTH {
                let below = format!("{joined}\0");
                self.keys_below(*value, (depth.saturating_add(1), &below), keys, reading);
            }
            keys.push((joined, self.key_place(*key)));
        }
    }

    /// The values that name a connection, and the `name` of a flag set file: by key path, as written. `exporters` are
    /// the entries of that block.
    pub(super) fn references(
        &self,
        exporters: &[(Arc<str>, Id, Place)],
        reading: &mut NameReading,
    ) -> BTreeMap<String, (Arc<str>, Place)> {
        let mut found = BTreeMap::new();
        let mut add = |value: Option<Id>, told: String, reading: &mut NameReading| {
            if let Some(id) = value
                && self.scalar_text(id).is_some()
            {
                found.insert(told, (reading.text(self, id), self.key_place(id)));
            }
        };
        add(self.node_at(&["name"]), "name".to_owned(), reading);
        let lists: [&[&str]; 5] = [
            &["flags"],
            &["segments"],
            &["flags", "sources"],
            &["flags", "segments"],
            &["flagSets", "sources"],
        ];
        // each entry is looked through once, however many aliases name it
        let mut connections: BTreeMap<Id, Option<Id>> = BTreeMap::new();
        for list in lists {
            let id = self.node_at(list).map(|id| self.target(id));
            let Some(Node::Seq(items, _)) = id.and_then(|id| self.nodes.get(id)) else {
                continue;
            };
            let name = list.join(".");
            for (at, item) in items.iter().enumerate() {
                if !reading.pay(0) {
                    break;
                }
                let value = *connections
                    .entry(self.target(*item))
                    .or_insert_with(|| self.field_in(*item, "connection", reading));
                add(value, format!("{name}[{at}].connection"), reading);
            }
        }
        for (exporter, entry, place) in exporters {
            // the path as a text tells it
            let name = Told::chosen(exporter, *place);
            for key in ["connection", "readConnection"] {
                let value = self.field_in(*entry, key, reading);
                add(value, format!("exporters.{name}.{key}"), reading);
            }
        }
        found
    }

    /// Where the file writes its names; read it before the repeated keys are dropped. Nothing is read of a document
    /// that a typed read refuses for its aliases.
    pub(super) fn names(&self) -> Names {
        if self.refuses_aliases() {
            return Names::default();
        }
        let mut reading = NameReading::new();
        let connections = self.written_keys("connections", &mut reading);
        let mut clients = BTreeMap::new();
        for (name, connection, _) in self.entries_of("connections", &mut reading) {
            let mut keys = Vec::new();
            if let Some(block) = self.field_in(connection, "client", &mut reading) {
                self.keys_below(block, (0, ""), &mut keys, &mut reading);
            }
            clients.insert(name, keys);
        }
        let exporters = self.entries_of("exporters", &mut reading);
        Names {
            connections,
            references: self.references(&exporters, &mut reading),
            exporters: self.written_keys("exporters", &mut reading),
            clients,
        }
    }

    /// Would a read of the whole document be refused for what its aliases expand to? Nothing is kept of the walk.
    pub(super) fn refuses_aliases(&self) -> bool {
        if !self.nodes.iter().any(|node| matches!(node, Node::Alias(_))) {
            return false;
        }
        let Some(reader) = self.deserializer() else {
            return false;
        };
        let spent = (self.decodes.get(), self.aliased.get(), self.copied.get());
        let any_keys = self.any_keys.replace(true);
        let read = Walked::deserialize(reader);
        self.any_keys.set(any_keys);
        self.decodes.set(spent.0);
        self.aliased.set(spent.1);
        self.copied.set(spent.2);
        // inside a mapping or a sequence the reason comes with where it was found
        matches!(
            read.map_err(|error| error.marked().error),
            Err(ReadError::Reason(TOO_BIG))
        )
    }

    /// Where the node `id` stands.
    pub(super) fn key_place(&self, id: Id) -> Place {
        Place::from(Some(self.place(id)))
    }

    /// The path of an unknown key: the last step is that key, told by where it stands.
    pub(super) fn path_text(&self, path: &[Step]) -> String {
        let mut text = String::new();
        for (at, step) in path.iter().enumerate() {
            let told = match *step {
                Step::Key(id) if at.saturating_add(1) == path.len() => {
                    Some(Told::at(self.key_place(id)).to_string())
                }
                Step::Key(_) | Step::Index(_) => None,
            };
            let named = told
                .as_deref()
                .map_or_else(|| self.named(*step), Named::Key);
            let whole = match named {
                Named::Index(index) => push_capped(&mut text, &format!("[{index}]")),
                Named::Key(key) => {
                    (text.is_empty() || push_capped(&mut text, ".")) && push_capped(&mut text, key)
                }
            };
            if !whole {
                break;
            }
        }
        text
    }

    /// The unknown keys met while reading.
    pub(in crate::flags) fn unknown_keys(&self) -> UnknownKeys {
        let notes = self.notes.borrow();
        UnknownKeys {
            count: notes.count,
            paths: notes
                .first
                .iter()
                .map(|path| self.path_text(path))
                .collect(),
        }
    }

    /// The deserializer of the root, or `None` for a file without a document.
    pub(in crate::flags) fn deserializer(&self) -> Option<Reader<'_>> {
        self.root.map(|id| Reader {
            tree: self,
            id,
            depth: 0,
            top: Values::Plain,
            aliased: false,
            passed: None,
        })
    }

    pub(in crate::flags) const fn keep_tagged_null_collections(&mut self) {
        self.tagged_null_collections_kept = true;
    }

    /// Put `mark` back where the text that was parsed had `stand_in` in its place.
    pub(in crate::flags) fn restore(&mut self, stand_in: &str, mark: &str) {
        for node in &mut self.nodes {
            if let Node::Scalar(scalar) = node
                && scalar.text.contains(stand_in)
            {
                scalar.text = scalar.text.replace(stand_in, mark);
            }
        }
    }

    /// The texts of the scalars `keys` of the root mapping as written, merge keys expanded (`headerOf`). semaphore
    /// walks the nodes for them and decodes nothing, so this walk is not held to the alias ratio: call it only after
    /// the typed read, which has bounded what the root expands to.
    pub(in crate::flags) fn written_at_root<const N: usize>(
        &self,
        keys: [&str; N],
    ) -> [Option<String>; N] {
        let Some(root) = self.root else {
            return keys.map(|_| None);
        };
        self.walking.set(true);
        let entries = self
            .entries(root, Keys::Strings, 0, false)
            .unwrap_or_default();
        self.walking.set(false);
        keys.map(|key| {
            let (_, value, ..) = entries.iter().find(|entry| entry.0 == key)?;
            match self.nodes.get(self.target(*value)) {
                Some(Node::Scalar(scalar)) => Some(scalar.text.clone()),
                Some(Node::Open | Node::Seq(..) | Node::Map(..) | Node::Alias(_)) | None => None,
            }
        })
    }

    pub(super) fn place(&self, id: Id) -> (usize, usize) {
        self.places.get(id).copied().unwrap_or(TAG_AT)
    }

    /// The node an alias names, the node itself otherwise.
    pub(super) fn target(&self, mut id: Id) -> Id {
        while let Some(Node::Alias(next)) = self.nodes.get(id) {
            id = *next;
        }
        id
    }

    /// One decode of a node, as `decoder.unmarshal` of `yaml.v3` counts it: a node reached through an alias (or a merge)
    /// also counts as alias-driven, and a document whose alias-driven share is too large is refused.
    pub(super) fn step(&self, aliased: bool) -> Result<(), ReadError> {
        if self.walking.get() {
            return Ok(());
        }
        let decodes = self.decodes.get().saturating_add(1);
        self.decodes.set(decodes);
        if !aliased {
            return Ok(());
        }
        let through = self.aliased.get().saturating_add(1);
        self.aliased.set(through);
        if through > ALIAS_MIN_COUNT
            && decodes > ALIAS_MIN_DECODES
            && through.saturating_mul(1_000_000)
                > allowed_alias_ratio(decodes).saturating_mul(decodes)
        {
            return Err(ReadError::Reason(TOO_BIG));
        }
        Ok(())
    }

    /// The text of a scalar that is read through an alias, held to [`MAX_ALIASED_BYTES`].
    pub(super) fn copy(&self, bytes: usize) -> Result<(), ReadError> {
        if self.walking.get() {
            return Ok(());
        }
        let copied = self.copied.get().saturating_add(bytes);
        self.copied.set(copied);
        if copied > self.max_copied {
            return Err(ReadError::Reason(TOO_BIG));
        }
        Ok(())
    }

    /// The entries of the map `id`, merge keys expanded as the walker of semaphore does it (`walker.entries`). Each
    /// entry says whether it is read through an alias, so that its descendants count against the alias ratio.
    pub(super) fn entries(
        &self,
        id: Id,
        keys: Keys,
        merging: usize,
        aliased: bool,
    ) -> Result<Vec<Entry<'_>>, ReadError> {
        if merging > MAX_DEPTH {
            return Err(self.merges_itself());
        }
        let Some(Node::Map(pairs, _)) = self.nodes.get(self.target(id)) else {
            return Err(ReadError::Reason("a merge key needs a mapping"));
        };
        let mut explicit: BTreeSet<&str> = BTreeSet::new();
        // the decoder of yaml.v3 refuses a mapping with two keys of one text, a merge key included
        let mut written: BTreeSet<&str> = BTreeSet::new();
        let mut list: Vec<Entry<'_>> = Vec::with_capacity(pairs.len());
        let mut merged: Vec<Entry<'_>> = Vec::new();
        for (key_id, value) in pairs {
            let (key, key_at) = self.entry_key(*key_id, aliased, &mut written)?;
            let tag = node_tag(key);
            if is_merge_key(key, &tag) {
                merged.extend(self.merge_key(*value, key_at, (keys, merging, aliased))?);
                continue;
            }
            if !self.takes_key(&tag, keys) {
                return Err(ReadError::Reason(NOT_STRING).at(key_at));
            }
            explicit.insert(key.text.as_str());
            if self.skipped.contains(value) {
                continue;
            }
            list.push((key.text.as_str(), *value, aliased, *key_id));
        }
        for entry in merged {
            if explicit.insert(entry.0) {
                list.push(entry);
            }
        }
        Ok(list)
    }

    /// The refusal of a map that merges itself: the walker of semaphore tells line 1.
    pub(super) fn merges_itself(&self) -> ReadError {
        if self.cyclic.is_empty() {
            ReadError::Reason(TOO_BIG)
        } else {
            ReadError::Decode("a map merges itself".to_owned()).at(TAG_AT)
        }
    }

    /// The scalar of one key and where it stands, counted as decoded and as not written before in its mapping.
    pub(super) fn entry_key<'a>(
        &'a self,
        key_id: Id,
        aliased: bool,
        written: &mut BTreeSet<&'a str>,
    ) -> Result<(&'a Scalar, (usize, usize)), ReadError> {
        // a key that is an alias is two decodes, the second one alias-driven, as any alias
        self.step(aliased)?;
        if matches!(self.nodes.get(key_id), Some(Node::Alias(_))) {
            self.step(true)?;
        }
        let key_at = self.place(key_id);
        let Some(Node::Scalar(key)) = self.nodes.get(self.target(key_id)) else {
            return Err(ReadError::Reason(NOT_STRING).at(key_at));
        };
        if aliased || matches!(self.nodes.get(key_id), Some(Node::Alias(_))) {
            self.copy(key.text.len())?;
        }
        if !written.insert(key.text.as_str()) {
            return Err(ReadError::Reason("a key is repeated").at(key_at));
        }
        Ok((key, key_at))
    }

    /// What the merge key at `key_at` brings in; a bootstrap file has none.
    pub(super) fn merge_key(
        &self,
        value: Id,
        key_at: (usize, usize),
        (keys, merging, aliased): (Keys, usize, bool),
    ) -> Result<Vec<Entry<'_>>, ReadError> {
        if self.bootstrap {
            return Err(ReadError::Decode("merge keys are not supported".to_owned()).at(key_at));
        }
        self.merged(value, keys, merging, aliased)
            .map_err(|error| error.at(self.place(value)))
    }

    /// Is a key of the tag `tag` read where `keys` are asked for?
    pub(super) fn takes_key(&self, tag: &str, keys: Keys) -> bool {
        match (tag, keys) {
            ("!!str", _) => true,
            (_, Keys::Strings) => false,
            _ if self.any_keys.get() => true,
            ("!!bool" | "!!int" | "!!float" | "!!timestamp", _) => true,
            ("!!null", _) => keys == Keys::ScalarsOrNull,
            ("!!binary", _) => false,
            _ => self.bootstrap,
        }
    }

    /// The entries a merge key brings in: a map, or a list of maps (`walker.mergeEntries`; the decoder of yaml.v3
    /// takes no list inside the list, nor an alias that names anything but a map). Only what is reached through an
    /// alias counts as alias-driven, as in `yaml.v3`.
    pub(super) fn merged(
        &self,
        value: Id,
        keys: Keys,
        merging: usize,
        aliased: bool,
    ) -> Result<Vec<Entry<'_>>, ReadError> {
        let target = self.target(value);
        let through = aliased || matches!(self.nodes.get(value), Some(Node::Alias(_)));
        match self.nodes.get(target) {
            Some(Node::Map(..)) => self.merged_map(target, keys, merging, through),
            // `failWantMap` of yaml.v3 has no node, so its line is the first
            Some(Node::Seq(..)) if value != target => {
                Err(ReadError::Reason("a merge key needs a mapping").at(TAG_AT))
            }
            Some(Node::Seq(items, _)) => {
                let mut all = Vec::new();
                for item in items {
                    let item_through =
                        through || matches!(self.nodes.get(*item), Some(Node::Alias(_)));
                    let item = self.target(*item);
                    if !matches!(self.nodes.get(item), Some(Node::Map(..))) {
                        return Err(ReadError::Reason("a merge key needs a mapping"));
                    }
                    all.extend(self.merged_map(item, keys, merging, item_through)?);
                }
                Ok(all)
            }
            Some(Node::Open | Node::Scalar(_) | Node::Alias(_)) | None => {
                Err(ReadError::Reason("a merge key needs a mapping"))
            }
        }
    }

    pub(super) fn merged_map(
        &self,
        id: Id,
        keys: Keys,
        merging: usize,
        aliased: bool,
    ) -> Result<Vec<Entry<'_>>, ReadError> {
        self.step(aliased)?;
        self.entries(id, keys, merging.saturating_add(1), aliased)
    }

    pub(super) fn is_null(&self, id: Id) -> bool {
        match self.nodes.get(id) {
            Some(Node::Scalar(scalar)) => matches!(scalar_value(scalar), Ok(Resolved::Null)),
            Some(Node::Seq(_, Some(tag)) | Node::Map(_, Some(tag))) => {
                !self.tagged_null_collections_kept && tag == "!!null"
            }
            Some(Node::Open | Node::Seq(_, None) | Node::Map(_, None) | Node::Alias(_)) | None => {
                false
            }
        }
    }
}
