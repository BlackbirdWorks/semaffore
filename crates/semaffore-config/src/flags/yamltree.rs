//! The flag file as `gopkg.in/yaml.v3` and semaphore's reader see it: one reader for the structure and for the values.
//! The text is read once, as events (`libyaml-rs`, which keeps the tag, the style and the text of a scalar), into a
//! tree whose aliases stay aliases (an anchor is known from the start of its node, so an alias may name a node that is
//! still open, as in yaml.v3). The typed flag structs are then deserialized from that tree by [`Tree::deserializer`]:
//! it follows an alias when it reaches one, expands a merge key as the walker of semaphore does (an explicit key wins,
//! the first of the merged maps wins, a list of maps is merged in order, a duplicate explicit key is refused) and
//! resolves each scalar by the rules of yaml.v3. A key the typed structs do not know is never read, so a cycle that no
//! struct field reaches costs nothing, as in Go; a cycle that a field reaches ends at the depth bound.

mod walk;

mod faults;
pub(super) use faults::Ignored;
pub(super) use faults::Part;
pub use faults::WRITTEN_TWICE;
pub(super) use faults::after_repeats;
pub(super) use faults::fault_line;
use faults::is_named;
pub(super) use faults::judge;
pub(super) use faults::more_faults;
use faults::told_fault;
pub(super) use faults::whole_fault;

mod reader;
pub(super) use reader::Reader;
pub(super) use reader::read;

mod scalars;
use scalars::node_tag;

use std::cell::{Cell, RefCell};
use std::collections::BTreeMap;
use std::collections::BTreeSet;
use std::collections::HashMap;
use std::sync::Arc;

use serde::de::{self};

mod blocks;
mod tolerant;

pub(super) use tolerant::fields_of;
mod json;

use super::events::{Event, Fault, ScalarStyle, read_ahead};
use crate::error::{ConfigError, ReadFault};
use crate::{Place, schema};
pub(super) use json::is_json;

/// The alias ratio of `yaml.v3` (`allowedAliasRatio`): up to this many decodes a document may take 99% of them from alias
/// expansion; from the upper bound on, 10%. Plain nodes need no budget: the size of the input bounds them.
const ALIAS_RATIO_LOW: usize = 400_000;
const ALIAS_RATIO_HIGH: usize = 4_000_000;
/// The alias-driven decodes and the decodes below which `yaml.v3` does not check the ratio.
const ALIAS_MIN_COUNT: usize = 100;
const ALIAS_MIN_DECODES: usize = 1_000;
/// The bytes of scalars that may be read through aliases. Each such read copies its text, and the alias ratio counts
/// decodes, not bytes: a long text named by many aliases would be copied once for each.
const MAX_ALIASED_BYTES: usize = 64 << 20;
/// What [`NameReading`] may spend on one document: the nodes it steps over, and the bytes it copies.
const MAX_NAME_VISITS: usize = ALIAS_RATIO_HIGH;
const MAX_NAME_BYTES: usize = 1 << 20;
/// How many mappings below a `client` block are walked for the places of their keys.
const MAX_CLIENT_DEPTH: usize = 3;
/// The deepest nesting the Go reader walks.
const MAX_DEPTH: usize = 200;
/// The struct name that tells the deserializer the values of the map are variation values.
pub(super) const VARIATIONS: &str = "$variations";
/// The struct name that tells the deserializer the values of the map are metadata: a timestamp stays a timestamp.
pub(super) const METADATA: &str = "$metadata";

/// What the values of a map are, for the scalars that read differently there.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum Values {
    /// Any other value.
    Plain,
    /// A variation value: a timestamp or an unsigned integer is refused as a whole value.
    Variation,
    /// A metadata value: a timestamp is not a string (the answer leaves it out, as semaphore's does).
    Metadata,
    /// A value of the context enrichment: read as any other one, but its map takes a null key.
    Enrichment,
}

/// What a file holds beside its names.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum Beside {
    /// Nothing secret: its names are told.
    Names,
    /// API keys, as a flag set file does: a name there may be one of them.
    ApiKeys,
}

/// Which scalars a mapping takes for a key.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum Keys {
    /// Strings only: a struct, or a map inside a free-form value.
    Strings,
    /// A map with string keys: a bool, a number or a date is its written text; in the bootstrap file a tag of the
    /// file's own too.
    Scalars,
    /// As `Scalars`, and a null key, whose entry the reader leaves out.
    ScalarsOrNull,
}

const TOO_BIG: &str = "the document is too deep or too large";
/// An alias inside its own anchor in a value that is read: `yaml.v3` fails there, and its error has no line.
const CONTAINS_ITSELF: &str = "an alias is inside its own anchor";
const NOT_YAML: &str = "the file is not valid YAML";
const NOT_STRING: &str = "a key is not a string";

/// The reason of a variation that `semaphore` refuses in its flag check, not in its decoder (the log names the flag).
const UNSIGNED: &str = "a variation is an unsigned integer";
const TIMESTAMP: &str = "a variation is a timestamp";
/// The line `yaml.v3` reports for a scalar whose text does not fit its tag: the decoder works on a node of its own.
const TAG_AT: (usize, usize) = (1, 1);
const MISFIT: &str = "a variation does not fit its tag";
/// How the reason of a date that does not read begins (`ScalarError::Date`); `semaphore` names the path for these.
const DATE_EXPECTED: &str = "expected a timestamp:";

/// Why a flag file is not read: a reason of the Go reader, or the text of a decode failure.
#[derive(Debug)]
pub(super) enum ReadError {
    Reason(&'static str),
    Decode(String),
    /// An error with the place the reader found it: the line of the node, the path to it and the flag it lies in.
    Marked(Box<Marked>),
}

/// One step of a path that is told: a key and a list index stay apart however the key is spelled.
#[derive(Debug, Clone, PartialEq, Eq, Hash)]
enum PathStep {
    Key(String),
    Index(usize),
}

impl PathStep {
    fn step(&self) -> schema::Step<'_> {
        match self {
            Self::Key(key) => schema::Step::Key(key),
            Self::Index(_) => schema::Step::Item,
        }
    }

    fn is_key(&self, name: &str) -> bool {
        matches!(self, Self::Key(key) if key == name)
    }
}

#[derive(Debug)]
pub(super) struct Marked {
    /// Where an unknown key stands.
    key_at: Place,
    error: ReadError,
    at: Option<(usize, usize)>,
    /// The steps of the path, innermost first.
    path: Vec<PathStep>,
    flag: Option<String>,
    /// The innermost value the error came through.
    node: Option<Id>,
}

impl Marked {
    /// Whether the fault lies in a step of a step of `scheduledRollout`: the format reader of `semaphore` does not know
    /// those, so only the decode of its flag check finds a fault there, which tells no place.
    fn in_nested_step(&self) -> bool {
        // innermost first: the flag, the list, the index, the list again
        let mut outward = self.path.iter().rev().skip(1).step_by(2);
        outward
            .next()
            .is_some_and(|step| step.is_key("scheduledRollout"))
            && outward
                .next()
                .is_some_and(|step| step.is_key("scheduledRollout"))
    }
}

impl ReadError {
    fn marked(self) -> Marked {
        match self {
            Self::Marked(marked) => *marked,
            error @ (Self::Reason(_) | Self::Decode(_)) => Marked {
                error,
                at: None,
                path: Vec::new(),
                flag: None,
                node: None,
                key_at: Place::Unknown,
            },
        }
    }

    /// The error at `place`, unless it already has that of a deeper node.
    fn at(self, place: (usize, usize)) -> Self {
        let mut marked = self.marked();
        marked.at = marked.at.or(Some(place));
        Self::Marked(Box::new(marked))
    }

    /// The error in the value `id`; the first (innermost) value wins.
    fn in_node(self, id: Id) -> Self {
        let mut marked = self.marked();
        marked.node = marked.node.or(Some(id));
        Self::Marked(Box::new(marked))
    }

    /// The error of an unknown key, with where that key stands: it is not told by its name.
    fn keyed(self, place: impl FnOnce() -> Place) -> Self {
        if !self.is_unknown_field() {
            return self;
        }
        let mut marked = self.marked();
        marked.key_at = place();
        Self::Marked(Box::new(marked))
    }

    fn is_unknown_field(&self) -> bool {
        match self {
            Self::Decode(message) => message.starts_with("unknown field"),
            Self::Marked(marked) => marked.error.is_unknown_field(),
            Self::Reason(_) => false,
        }
    }

    /// The error one step further out: the key or index that led to the node.
    fn through(self, step: PathStep) -> Self {
        let mut marked = self.marked();
        marked.path.push(step);
        Self::Marked(Box::new(marked))
    }

    /// The error inside the flag `key`; the first (innermost) flag wins.
    fn in_flag(self, key: &str) -> Self {
        let mut marked = self.marked();
        if marked.flag.is_none() {
            marked.flag = Some(key.to_owned());
        }
        Self::Marked(Box::new(marked))
    }
}

impl std::fmt::Display for ReadError {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            Self::Reason(reason) => f.write_str(reason),
            Self::Decode(text) => f.write_str(text),
            Self::Marked(marked) => marked.error.fmt(f),
        }
    }
}

impl std::error::Error for ReadError {}

impl de::Error for ReadError {
    fn custom<T: std::fmt::Display>(msg: T) -> Self {
        Self::Decode(msg.to_string())
    }
}

/// The path of a marked error as `semaphore` writes it: keys joined by a dot, an index in brackets.
fn path_text(steps: &[PathStep]) -> String {
    let mut text = String::new();
    for step in steps.iter().rev() {
        match step {
            PathStep::Index(index) => {
                text.push('[');
                text.push_str(&index.to_string());
                text.push(']');
            }
            PathStep::Key(key) => {
                if !text.is_empty() {
                    text.push('.');
                }
                text.push_str(key);
            }
        }
    }
    text
}

impl From<ReadError> for ConfigError {
    fn from(error: ReadError) -> Self {
        let Marked {
            error,
            at,
            path,
            flag,
            node: _,
            key_at: _,
        } = error.marked();
        // a node of a JSON text has no line (`jsonTree` gives it none)
        let line = at.map(|(line, _)| line).filter(|line| *line > 0);
        match error {
            ReadError::Reason(TOO_BIG) => Self::invalid("variations", TOO_BIG),
            ReadError::Reason(CONTAINS_ITSELF) => Self::Read(ReadFault::Decode { line: None }),
            ReadError::Reason(UNSIGNED | TIMESTAMP) => Self::Read(ReadFault::Value { flag }),
            ReadError::Decode(text) if text.starts_with(DATE_EXPECTED) => {
                Self::Read(ReadFault::Date {
                    path: path_text(&path),
                    reason: text,
                    line,
                })
            }
            ReadError::Reason(_) | ReadError::Decode(_) | ReadError::Marked(_) => {
                Self::Read(ReadFault::Decode { line })
            }
        }
    }
}

#[derive(Clone, Debug)]
struct Scalar {
    text: String,
    style: ScalarStyle,
    /// The tag as `yaml.v3` keeps it: `!!str` for a tag of the core schema, `!custom`, or none.
    tag: Option<String>,
}

type Id = usize;

/// For each flag asked about, [`Tree::nulls_before`] of it.
pub(super) type NullCounts = HashMap<Id, Vec<usize>>;

/// A key, its value node, and whether the value is read through an alias.
/// A key's text, its value node, whether the value is read through an alias, and the key node (for the path).
type Entry<'a> = (&'a str, Id, bool, Id);

#[derive(Clone, Debug)]
enum Node {
    /// A collection that is still open: only an alias inside it can name it.
    Open,
    Scalar(Scalar),
    Seq(Vec<Id>, Option<String>),
    Map(Vec<(Id, Id)>, Option<String>),
    Alias(Id),
}

/// An event after the first document ended: whether to read on.
fn after_close(
    text: &str,
    event: &Event,
    loose_tail: bool,
    second: &mut bool,
) -> Result<bool, Stop> {
    match *event {
        Event::DocumentStart if !loose_tail => Err(Stop::Refused(SECOND_DOCUMENT)),
        Event::DocumentStart => {
            *second = true;
            Ok(true)
        }
        Event::DocumentEnd(end) if *second => match read_ahead(text, end) {
            Ok(()) => Err(Stop::Refused(SECOND_DOCUMENT)),
            // `yaml.v3` can not read this one, so it does not count
            Err(_) => Ok(false),
        },
        // an alias of no anchor cannot be read either
        Event::Alias(0) if *second => Err(Stop::Refused(NOT_YAML)),
        Event::Scalar(..)
        | Event::Alias(_)
        | Event::SequenceStart(..)
        | Event::SequenceEnd
        | Event::MappingStart(..)
        | Event::MappingEnd
        | Event::DocumentEnd(_)
        | Event::StreamStart
        | Event::StreamEnd => Ok(true),
    }
}

/// The first document of a flag file.
#[derive(Debug)]
pub(super) struct Tree {
    nodes: Vec<Node>,
    /// The line and column each node starts at.
    places: Vec<(usize, usize)>,
    root: Option<Id>,
    /// The aliases that stand inside their own anchor: what reads one comes to it again.
    cyclic: BTreeSet<Id>,
    decodes: Cell<usize>,
    aliased: Cell<usize>,
    /// The bytes of the scalars read through aliases ([`MAX_ALIASED_BYTES`]).
    copied: Cell<usize>,
    /// The bound of `copied`.
    max_copied: usize,
    /// The nodes are walked, not decoded: nothing counts.
    walking: Cell<bool>,
    /// Set while a value is only looked at for its keys (see [`AnyKeys`]).
    any_keys: Cell<bool>,
    notes: RefCell<Notes>,
    /// A mapping or list tagged `!!null` is read as what it holds, not as a null.
    tagged_null_collections_kept: bool,
    /// The bootstrap file is stricter than `yaml.v3`: semaphore's loader takes no merge key, no empty list entry and no
    /// fraction for an integer, and a null is not the zero of a number or a flag.
    bootstrap: bool,
    /// What the settings of the document are, where a finding may name only those (see [`crate::schema`]).
    schema: Option<&'static schema::Node>,
    /// Values already told as faulty, read as if they were not written (see [`faults`]).
    skipped: BTreeSet<Id>,
    /// The file holds API keys beside its names: a flag set file.
    beside: Beside,
    /// A repeated key was told: the path of every unknown key is kept, to take back what stands below one.
    repeats: bool,
}

/// One step of the path from the root to the node being read.
#[derive(Debug, Clone, Copy)]
enum Step {
    Key(Id),
    Index(usize),
}

/// The path of the node being read, and what is kept of the keys no typed struct knows (never their values).
#[derive(Debug, Default)]
struct Notes {
    stack: Vec<Step>,
    /// The first paths in the order of the walker, [`MAX_UNKNOWN_PATHS`] at most.
    first: Vec<Vec<Step>>,
    /// Every such path, kept only when something is told that may stand below one of them.
    all: Vec<Vec<Step>>,
    count: usize,
}

/// The one budget of all that reads names and their places from a document. Aliases can name one node any number of
/// times over, so a text is copied once for each node that writes it ([`NameReading::text`]), and every step over a
/// node and every copied byte is paid from here. Past it a walk stops, and the names that are left have no place.
struct NameReading {
    visits: usize,
    bytes: usize,
    texts: BTreeMap<Id, Arc<str>>,
}

impl NameReading {
    const fn new() -> Self {
        Self {
            visits: MAX_NAME_VISITS,
            bytes: MAX_NAME_BYTES,
            texts: BTreeMap::new(),
        }
    }

    /// Pay one step and `bytes`; `false` once the budget is spent, and from then on.
    const fn pay(&mut self, bytes: usize) -> bool {
        if let (Some(visits), Some(bytes)) =
            (self.visits.checked_sub(1), self.bytes.checked_sub(bytes))
        {
            (self.visits, self.bytes) = (visits, bytes);
            return true;
        }
        (self.visits, self.bytes) = (0, 0);
        false
    }

    /// The text of the node `id`, empty for one that is no scalar. All that name one node share one copy, so the
    /// copies of one document are never more than it writes.
    fn text(&mut self, tree: &Tree, id: Id) -> Arc<str> {
        let node = self.texts.entry(tree.target(id));
        Arc::clone(node.or_insert_with(|| tree.scalar_text(id).unwrap_or_default().into()))
    }
}

/// A step of an unknown key's path by name. The name is borrowed: a long name above many unknown keys must not be
/// copied once per key.
#[derive(Debug, PartialEq, Eq, PartialOrd, Ord)]
enum Named<'a> {
    Key(&'a str),
    Index(usize),
}

/// How many paths of unknown keys one document keeps, and how long a path is (semaphore:
/// `flagruntime.MaxUnknownFieldPaths`, `MaxUnknownFieldPathBytes`).
const MAX_UNKNOWN_PATHS: usize = 10;
/// How many of them a check is told: the bound of its other lists.
const MAX_CHECKED_PATHS: usize = 2 * MAX_UNKNOWN_PATHS;
const MAX_UNKNOWN_PATH_BYTES: usize = 128;

/// What was read of a text that does not decode, and where in the file each element of a list stands that another one
/// was taken out before ([`written_places`](crate::rules::written_places)).
pub(super) type Partial<T> = (T, BTreeMap<String, Vec<usize>>);

/// The keys of a document that no field knows: how many, and the first paths of them. Never a value.
///
/// Returned by [`Flags::from_yaml_noting`](super::Flags::from_yaml_noting), which has an example.
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct UnknownKeys {
    count: usize,
    paths: Vec<String>,
}

impl UnknownKeys {
    /// The number of unknown keys, those without a kept path included.
    #[must_use]
    pub const fn count(&self) -> usize {
        self.count
    }

    /// The first ten paths as `flag.rule[0].key`, in the order of semaphore's reader (the keys of each mapping sorted,
    /// a list in order). A path is at most 128 bytes, and its control characters are spaces.
    #[must_use]
    pub fn paths(&self) -> &[String] {
        let logged = self.paths.len().min(MAX_UNKNOWN_PATHS);
        self.paths.get(..logged).unwrap_or_default()
    }

    /// The first twenty such paths, for a check.
    #[must_use]
    pub fn checked_paths(&self) -> &[String] {
        &self.paths
    }
}

/// Add `piece` to a path, control characters as spaces (`sanitizeUnknownFieldPath`). `false` when the path is full: it
/// is cut at a character boundary.
fn push_capped(path: &mut String, piece: &str) -> bool {
    for c in piece.chars() {
        let c = if c.is_control() { ' ' } else { c };
        if path.len().saturating_add(c.len_utf8()) > MAX_UNKNOWN_PATH_BYTES {
            return false;
        }
        path.push(c);
    }
    true
}

/// The tag as `yaml.v3` shortens it.
fn tag_text(tag: &str) -> String {
    tag.strip_prefix("tag:yaml.org,2002:")
        .map_or_else(|| tag.to_owned(), |core| format!("!!{core}"))
}

const SECOND_DOCUMENT: &str = "only one YAML document is allowed";

/// Why the events give no tree.
enum Stop {
    Refused(&'static str),
    Syntax(&'static str, Option<(usize, usize)>),
}

impl From<Fault> for Stop {
    fn from(fault: Fault) -> Self {
        match fault {
            Fault::Syntax(problem, at) => Self::Syntax(problem, at),
            Fault::TooDeep => Self::Refused(TOO_BIG),
        }
    }
}

enum Frame {
    Seq(Id, Vec<Id>, Option<String>),
    Map(Id, Vec<(Id, Id)>, Option<Id>, Option<String>),
}

/// The tree as the events build it.
struct Builder {
    tree: Tree,
    anchors: BTreeMap<usize, Id>,
    stack: Vec<Frame>,
}

impl Builder {
    fn take(&mut self, event: Event, at: (usize, usize)) -> Result<(), Stop> {
        let done = match event {
            Event::Scalar(text, style, anchor, tag) => {
                let id = self.tree.add(
                    Node::Scalar(Scalar {
                        text,
                        style,
                        tag: tag.as_deref().map(tag_text),
                    }),
                    at,
                );
                note_anchor(&mut self.anchors, anchor, id);
                Some(id)
            }
            Event::Alias(anchor) => Some(self.alias(anchor, at)?),
            Event::SequenceStart(anchor, tag) => {
                let id = self.open(anchor, at);
                self.stack
                    .push(Frame::Seq(id, Vec::new(), tag.as_deref().map(tag_text)));
                None
            }
            Event::MappingStart(anchor, tag) => {
                let id = self.open(anchor, at);
                self.stack.push(Frame::Map(
                    id,
                    Vec::new(),
                    None,
                    tag.as_deref().map(tag_text),
                ));
                None
            }
            Event::SequenceEnd | Event::MappingEnd => Some(self.close()?),
            Event::DocumentEnd(_)
            | Event::StreamStart
            | Event::StreamEnd
            | Event::DocumentStart => None,
        };
        if let Some(id) = done {
            self.hang(id);
        }
        Ok(())
    }

    fn alias(&mut self, anchor: usize, at: (usize, usize)) -> Result<Id, Stop> {
        let target = *self
            .anchors
            .get(&anchor)
            .ok_or(Stop::Refused("an alias names no anchor"))?;
        // a collection that is still open holds this alias
        let inside = matches!(self.tree.nodes.get(target), Some(Node::Open));
        let id = self.tree.add(Node::Alias(target), at);
        if inside {
            self.tree.cyclic.insert(id);
        }
        Ok(id)
    }

    /// The node of a collection that starts here.
    fn open(&mut self, anchor: usize, at: (usize, usize)) -> Id {
        let id = self.tree.add(Node::Open, at);
        note_anchor(&mut self.anchors, anchor, id);
        id
    }

    /// Fill the node of the innermost open collection.
    fn close(&mut self) -> Result<Id, Stop> {
        let (id, node) = match self.stack.pop() {
            Some(Frame::Seq(id, items, tag)) => (id, Node::Seq(items, tag)),
            Some(Frame::Map(id, pairs, _, tag)) => (id, Node::Map(pairs, tag)),
            None => return Err(Stop::Refused(NOT_YAML)),
        };
        self.tree.fill(id, node);
        Ok(id)
    }

    /// Put a whole node into the collection around it.
    fn hang(&mut self, id: Id) {
        match self.stack.last_mut() {
            None => self.tree.root = Some(id),
            Some(Frame::Seq(_, items, _)) => items.push(id),
            Some(Frame::Map(_, pairs, pending, _)) => match pending.take() {
                Some(key) => pairs.push((key, id)),
                None => *pending = Some(id),
            },
        }
    }
}

/// What [`Tree::take_repeated`] has found so far.
struct RepeatSearch {
    /// How many repeats are told.
    cap: usize,
    found: Vec<(Option<usize>, Id)>,
    past: usize,
    steps: Vec<(Option<usize>, Step)>,
    /// The nodes of the collection at hand that are still to be searched.
    inner: Vec<(Id, Option<usize>)>,
}

impl RepeatSearch {
    fn enter(&mut self, child: Id, above: Option<usize>, step: Step) {
        self.inner.push((child, Some(self.steps.len())));
        self.steps.push((above, step));
    }

    fn repeated(&mut self, above: Option<usize>, key: Id) {
        if self.found.len() == self.cap {
            self.past = self.past.saturating_add(1);
        } else {
            self.found.push((above, key));
        }
    }
}

/// `allowedAliasRatio` of `yaml.v3`, in millionths.
const fn allowed_alias_ratio(decodes: usize) -> usize {
    if decodes <= ALIAS_RATIO_LOW {
        return 990_000;
    }
    if decodes >= ALIAS_RATIO_HIGH {
        return 100_000;
    }
    let past = decodes.saturating_sub(ALIAS_RATIO_LOW);
    990_000_usize
        .saturating_sub(past.saturating_mul(890_000) / (ALIAS_RATIO_HIGH - ALIAS_RATIO_LOW))
}

fn note_anchor(anchors: &mut BTreeMap<usize, Id>, anchor: usize, id: Id) {
    if anchor != 0 {
        anchors.insert(anchor, id);
    }
}

/// `isMergeKey` of semaphore: the tag alone does not make a merge key, the text must be `<<` too.
fn is_merge_key(key: &Scalar, tag: &str) -> bool {
    key.text == "<<" && tag == "!!merge"
}

/// How many faults of one entry (a flag, a definition, a flag set file) are told.
pub const MAX_FAULTS: usize = 20;

// here because the bound is a constant of 64 MiB: the public API reaches it only with a text that the interpreter of
// the nightly run, which takes no unit tests, does not get through
#[cfg(test)]
mod tests {
    use super::Tree;
    use crate::{ConfigError, Entry};
    use rstest::rstest;

    /// The bound on text that aliases repeat holds over the whole file, past the entries that are read field by field.
    #[rstest]
    fn faulty_entries_do_not_restart_the_bound_on_aliased_text() {
        let entry = format!("&e {{key: \"{}\"}}", "k".repeat(900));
        let text = format!("flags: [{entry}{}]\n", ", {key: [1]}, *e".repeat(10));
        let mut tree = Tree::parse_as(&text, true).unwrap();
        tree.max_copied = 4_000;
        let [flags] = ConfigError::items_of::<Entry, 1>(tree, ["flags"]);
        let kept = flags
            .iter()
            .filter(|(_, entry, _)| entry.key.as_ref().is_some_and(|key| key.len() > 1))
            .count();
        // the written entry and, of the 10 aliases, those that fit into the bound
        assert!((2..=5).contains(&kept), "{kept}");
    }
}
