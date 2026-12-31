//! The flag file as `gopkg.in/yaml.v3` and semaphore's reader see it: one reader for the structure and for the values.
//! The text is read once, as events (`libyaml-rs`, which keeps the tag, the style and the text of a scalar), into a
//! tree whose aliases stay aliases (an anchor is known from the start of its node, so an alias may name a node that is
//! still open, as in yaml.v3). The typed flag structs are then deserialized from that tree by [`Tree::deserializer`]:
//! it follows an alias when it reaches one, expands a merge key as the walker of semaphore does (an explicit key wins,
//! the first of the merged maps wins, a list of maps is merged in order, a duplicate explicit key is refused) and
//! resolves each scalar by the rules of yaml.v3. A key the typed structs do not know is never read, so a cycle that no
//! struct field reaches costs nothing, as in Go; a cycle that a field reaches ends at the depth bound.

use std::cell::{Cell, RefCell};
use std::cmp::Ordering;
use std::collections::BTreeMap;
use std::collections::BTreeSet;
use std::collections::HashMap;
use std::fmt::Write as _;
use std::sync::Arc;

use base64::Engine as _;
use serde::Deserialize;
use serde::de::value::StrDeserializer;
use serde::de::{self, IntoDeserializer, Visitor};
use yaml_serde::{Number, Value};

mod blocks;
mod tolerant;

pub(super) use tolerant::fields_of;
mod json;

use super::events::{Event, Events, Fault, ScalarStyle, read_ahead};
use crate::error::{ConfigError, ReadFault, YamlError, YamlFault};
use crate::{ANY_KEYS, ENRICHMENT, MEMBER, Names, Place, Told, UNWRITTEN, schema};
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

impl Tree {
    fn fill(&mut self, id: Id, node: Node) {
        if let Some(slot) = self.nodes.get_mut(id) {
            *slot = node;
        }
    }

    fn add(&mut self, node: Node, at: (usize, usize)) -> Id {
        self.nodes.push(node);
        self.places.push(at);
        self.nodes.len().saturating_sub(1)
    }

    /// Read the first document of `text`; a second document, a syntax error and a size over the bounds are refused.
    ///
    /// # Errors
    /// The reason the file is refused.
    pub(super) fn parse(text: &str) -> Result<Self, ConfigError> {
        Self::parse_as(text, false)
    }

    /// As [`Tree::parse`]; with `loose_tail` the text is read as semaphore reads a flag set file: a second document is
    /// refused only if it can be read to its end, and a fault behind the first one is looked at only as far as
    /// `yaml.v3` reads ahead ([`read_ahead`]).
    fn parse_as(text: &str, loose_tail: bool) -> Result<Self, ConfigError> {
        Self::build(text, loose_tail).map_err(|stop| match stop {
            Stop::Refused(reason) => ConfigError::invalid("variations", reason),
            Stop::Syntax(problem, at) => ConfigError::Yaml(YamlError::new(problem, at)),
        })
    }

    fn build(text: &str, loose_tail: bool) -> Result<Self, Stop> {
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
    pub(super) fn expands_within(&self, steps: usize) -> bool {
        // the node of the document is at depth 0, its content at 1
        let aliased = self.nodes.iter().any(|node| matches!(node, Node::Alias(_)));
        !aliased
            || self
                .root
                .is_none_or(|root| self.walk_within(root, 1, false, &mut { steps }))
    }

    fn walk_within(&self, id: Id, depth: usize, expanding: bool, left: &mut usize) -> bool {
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

    fn empty() -> Self {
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

    fn enter(&self, step: Step) {
        self.notes.borrow_mut().stack.push(step);
    }

    fn leave(&self) {
        self.notes.borrow_mut().stack.pop();
    }

    /// The key being read is one no typed struct has: count it, and keep its path if it is among the first.
    fn note_unknown(&self) {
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

    fn path_order(&self, left: &[Step], right: &[Step]) -> Ordering {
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

    fn named(&self, step: Step) -> Named<'_> {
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
    fn mapping(&self, id: Option<Id>) -> &[(Id, Id)] {
        match id.and_then(|id| self.nodes.get(self.target(id))) {
            Some(Node::Map(pairs, _)) => pairs,
            Some(Node::Open | Node::Scalar(_) | Node::Seq(..) | Node::Alias(_)) | None => &[],
        }
    }

    /// The value of the first key `name` of the mapping `id`, else of the first mapping that its merge keys bring in
    /// and that has one.
    fn field_in(&self, id: Id, name: &str, reading: &mut NameReading) -> Option<Id> {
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
    fn own_field(&self, id: Id, name: &str, reading: &mut NameReading) -> Result<Id, Vec<Id>> {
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
    fn look_at_merged(&self, value: Id, next: &mut Vec<Id>, reading: &mut NameReading) {
        if let Some(Node::Seq(items, _)) = self.nodes.get(self.target(value)) {
            let items = items.iter().take_while(|_| reading.pay(0));
            next.extend(items.copied().collect::<Vec<_>>().into_iter().rev());
        } else {
            next.push(value);
        }
    }

    fn is_merge(&self, key: Id) -> bool {
        match self.nodes.get(self.target(key)) {
            Some(Node::Scalar(scalar)) => is_merge_key(scalar, &node_tag(scalar)),
            Some(Node::Open | Node::Map(..) | Node::Seq(..) | Node::Alias(_)) | None => false,
        }
    }

    /// Every key of the mapping `block` of the root, a repeated one too, in the order of the file, with where it
    /// stands. All are kept, as they are no more than the file writes; past the budget a key has no place.
    fn written_keys(&self, block: &str, reading: &mut NameReading) -> Vec<(Arc<str>, Place)> {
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
    fn entries_of(&self, block: &str, reading: &mut NameReading) -> Vec<(Arc<str>, Id, Place)> {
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
    fn places_left(&self) -> BTreeMap<String, Vec<usize>> {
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
    fn node_at(&self, path: &[&str]) -> Option<Id> {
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

    fn scalar_text(&self, id: Id) -> Option<&str> {
        match self.nodes.get(self.target(id)) {
            Some(Node::Scalar(scalar)) => Some(&scalar.text),
            Some(Node::Open | Node::Seq(..) | Node::Map(..) | Node::Alias(_)) | None => None,
        }
    }

    /// The keys of the mapping `id` and of the mappings below it, `\0` between the steps of a nested one. No setting
    /// is deeper than three steps.
    fn keys_below(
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
    fn references(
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
    fn names(&self) -> Names {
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
    fn refuses_aliases(&self) -> bool {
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
    fn key_place(&self, id: Id) -> Place {
        Place::from(Some(self.place(id)))
    }

    /// The path of an unknown key: the last step is that key, told by where it stands.
    fn path_text(&self, path: &[Step]) -> String {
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
    pub(super) fn unknown_keys(&self) -> UnknownKeys {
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
    pub(super) fn deserializer(&self) -> Option<Reader<'_>> {
        self.root.map(|id| Reader {
            tree: self,
            id,
            depth: 0,
            top: Values::Plain,
            aliased: false,
            passed: None,
        })
    }

    pub(super) const fn keep_tagged_null_collections(&mut self) {
        self.tagged_null_collections_kept = true;
    }

    /// Put `mark` back where the text that was parsed had `stand_in` in its place.
    pub(super) fn restore(&mut self, stand_in: &str, mark: &str) {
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
    pub(super) fn written_at_root<const N: usize>(&self, keys: [&str; N]) -> [Option<String>; N] {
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

    /// The line of each key of the root mapping, keys taken as the flag reader takes them. Held to the alias ratio,
    /// since nothing says a typed read has bounded what this text expands to.
    pub(super) fn root_lines(&self) -> BTreeMap<String, usize> {
        let Some(root) = self.root else {
            return BTreeMap::new();
        };
        self.entries(root, Keys::Scalars, 0, false)
            .unwrap_or_default()
            .into_iter()
            .map(|(name, _, _, key)| (name.to_owned(), self.place(key).0))
            .collect()
    }

    fn place(&self, id: Id) -> (usize, usize) {
        self.places.get(id).copied().unwrap_or(TAG_AT)
    }

    /// The node an alias names, the node itself otherwise.
    fn target(&self, mut id: Id) -> Id {
        while let Some(Node::Alias(next)) = self.nodes.get(id) {
            id = *next;
        }
        id
    }

    /// One decode of a node, as `decoder.unmarshal` of `yaml.v3` counts it: a node reached through an alias (or a merge)
    /// also counts as alias-driven, and a document whose alias-driven share is too large is refused.
    fn step(&self, aliased: bool) -> Result<(), ReadError> {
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
    fn copy(&self, bytes: usize) -> Result<(), ReadError> {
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
    fn entries(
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
    fn merges_itself(&self) -> ReadError {
        if self.cyclic.is_empty() {
            ReadError::Reason(TOO_BIG)
        } else {
            ReadError::Decode("a map merges itself".to_owned()).at(TAG_AT)
        }
    }

    /// The scalar of one key and where it stands, counted as decoded and as not written before in its mapping.
    fn entry_key<'a>(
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
    fn merge_key(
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
    fn takes_key(&self, tag: &str, keys: Keys) -> bool {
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
    fn merged(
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

    fn merged_map(
        &self,
        id: Id,
        keys: Keys,
        merging: usize,
        aliased: bool,
    ) -> Result<Vec<Entry<'_>>, ReadError> {
        self.step(aliased)?;
        self.entries(id, keys, merging.saturating_add(1), aliased)
    }

    fn is_null(&self, id: Id) -> bool {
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

/// A value that is read through, as a typed read would, and dropped.
struct Walked;

impl<'de> Deserialize<'de> for Walked {
    fn deserialize<D: de::Deserializer<'de>>(deserializer: D) -> Result<Self, D::Error> {
        deserializer.deserialize_any(Self)
    }
}

impl<'de> Visitor<'de> for Walked {
    type Value = Self;

    fn expecting(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str("a value")
    }

    fn visit_unit<E: de::Error>(self) -> Result<Self, E> {
        Ok(Self)
    }

    fn visit_bool<E: de::Error>(self, _: bool) -> Result<Self, E> {
        Ok(Self)
    }

    fn visit_i64<E: de::Error>(self, _: i64) -> Result<Self, E> {
        Ok(Self)
    }

    fn visit_u64<E: de::Error>(self, _: u64) -> Result<Self, E> {
        Ok(Self)
    }

    fn visit_f64<E: de::Error>(self, _: f64) -> Result<Self, E> {
        Ok(Self)
    }

    fn visit_str<E: de::Error>(self, _: &str) -> Result<Self, E> {
        Ok(Self)
    }

    fn visit_seq<A: de::SeqAccess<'de>>(self, mut items: A) -> Result<Self, A::Error> {
        while items.next_element::<Self>()?.is_some() {}
        Ok(Self)
    }

    fn visit_map<A: de::MapAccess<'de>>(self, mut pairs: A) -> Result<Self, A::Error> {
        while pairs.next_entry::<Self, Self>()?.is_some() {}
        Ok(Self)
    }
}

/// The deserializer of one node of the tree.
#[derive(Debug, Clone, Copy)]
pub(super) struct Reader<'a> {
    tree: &'a Tree,
    id: Id,
    depth: usize,
    /// The node is the value of a variation: a timestamp or an unsigned integer is refused as a whole value.
    top: Values,
    /// The node lies below an alias, so each decode of it counts against the alias ratio.
    aliased: bool,
    /// The last alias inside its own anchor that was read through to get here.
    passed: Option<Id>,
}

impl<'a> Reader<'a> {
    fn child(&self, id: Id, top: Values) -> Self {
        Reader {
            tree: self.tree,
            id,
            depth: self.depth.saturating_add(1),
            top,
            aliased: self.aliased || matches!(self.tree.nodes.get(self.id), Some(Node::Alias(_))),
            passed: if self.tree.cyclic.contains(&self.id) {
                Some(self.id)
            } else {
                self.passed
            },
        }
    }

    /// The node after aliases, counted against the bounds.
    fn node(&self) -> Result<(Id, &'a Node), ReadError> {
        // as `yaml.v3`, which fails when it comes to an alias that it is already inside
        if self.passed == Some(self.id) {
            return Err(ReadError::Reason(CONTAINS_ITSELF));
        }
        // `yaml.v3` decodes the alias itself and then the node it names; only the second is alias-driven
        let alias = matches!(self.tree.nodes.get(self.id), Some(Node::Alias(_)));
        if alias {
            self.tree.step(self.aliased)?;
        }
        self.tree.step(self.aliased || alias)?;
        if self.depth > MAX_DEPTH {
            return Err(ReadError::Reason(TOO_BIG));
        }
        let id = self.tree.target(self.id);
        let node = self.tree.nodes.get(id).ok_or(ReadError::Reason(NOT_YAML))?;
        if let Node::Scalar(scalar) = node
            && (self.aliased || alias)
        {
            self.tree.copy(scalar.text.len())?;
        }
        Ok((id, node))
    }
}

fn visit_value<'de, V: Visitor<'de>>(value: Value, visitor: V) -> Result<V::Value, ReadError> {
    match value {
        Value::Null => visitor.visit_unit(),
        Value::Bool(b) => visitor.visit_bool(b),
        Value::String(text) => visitor.visit_str(&text),
        Value::Number(n) => {
            if let Some(i) = n.as_i64() {
                visitor.visit_i64(i)
            } else if let Some(u) = n.as_u64() {
                visitor.visit_u64(u)
            } else {
                visitor.visit_f64(n.as_f64().unwrap_or(f64::NAN))
            }
        }
        Value::Tagged(_) => de::Deserializer::deserialize_any(value, visitor)
            .map_err(|_| ReadError::Reason(NOT_YAML)),
        Value::Sequence(_) | Value::Mapping(_) => Err(ReadError::Reason(NOT_YAML)),
    }
}

impl<'de> de::Deserializer<'de> for Reader<'de> {
    type Error = ReadError;

    fn deserialize_any<V: Visitor<'de>>(self, visitor: V) -> Result<V::Value, ReadError> {
        let (id, node) = self.node()?;
        if self.tree.is_null(id) {
            return visitor.visit_unit();
        }
        match node {
            // a fraction stays a float for the bootstrap file, which takes no `3.0` for an integer
            Node::Scalar(scalar) if self.tree.bootstrap && fraction_of(scalar).is_some() => {
                visitor.visit_f64(fraction_of(scalar).unwrap_or_default())
            }
            // semaphore takes a date of the bootstrap file for nothing, not for its text: a newtype is taken by no field
            Node::Scalar(scalar)
                if self.tree.bootstrap && matches!(scalar_value(scalar), Ok(Resolved::Time(_))) =>
            {
                visitor.visit_newtype_struct(IntoDeserializer::<ReadError>::into_deserializer(()))
            }
            Node::Scalar(scalar) => visit_value(
                scalar_to_value(scalar, self.top).map_err(|reason| {
                    let error = ReadError::Reason(reason);
                    if reason == MISFIT {
                        error.at(TAG_AT)
                    } else {
                        error
                    }
                })?,
                visitor,
            ),
            Node::Seq(items, _) => visitor.visit_seq(Items {
                parent: self,
                ids: items.iter(),
                next: 0,
            }),
            Node::Map(..) => {
                let keys = if self.tree.any_keys.get() {
                    Keys::Scalars
                } else {
                    Keys::Strings
                };
                self.map(id, keys, Values::Plain, visitor)
            }
            Node::Open | Node::Alias(_) => Err(ReadError::Reason(NOT_YAML)),
        }
    }

    fn deserialize_option<V: Visitor<'de>>(self, visitor: V) -> Result<V::Value, ReadError> {
        // `yaml.v3` decodes into a pointer in one step: a value that is there is counted by what reads it
        if self.tree.is_null(self.tree.target(self.id)) {
            self.node()?;
            return visitor.visit_none();
        }
        visitor.visit_some(self)
    }

    fn deserialize_str<V: Visitor<'de>>(self, visitor: V) -> Result<V::Value, ReadError> {
        let (_, node) = self.node()?;
        match node {
            // a string of the bootstrap file is a node semaphore resolves to a string (`tagMatches`)
            Node::Scalar(scalar) if self.tree.bootstrap && node_tag(scalar) != "!!str" => {
                Err(ReadError::Decode("expected a string".to_owned()))
            }
            Node::Scalar(scalar) => visitor.visit_str(&text_of(scalar)?),
            Node::Open | Node::Seq(..) | Node::Map(..) | Node::Alias(_) => Err(
                de::Error::invalid_type(de::Unexpected::Other("a collection"), &visitor),
            ),
        }
    }

    fn deserialize_string<V: Visitor<'de>>(self, visitor: V) -> Result<V::Value, ReadError> {
        self.deserialize_str(visitor)
    }

    fn deserialize_identifier<V: Visitor<'de>>(self, visitor: V) -> Result<V::Value, ReadError> {
        self.deserialize_str(visitor)
    }

    fn deserialize_ignored_any<V: Visitor<'de>>(self, visitor: V) -> Result<V::Value, ReadError> {
        self.tree.note_unknown();
        visitor.visit_unit()
    }

    fn deserialize_map<V: Visitor<'de>>(self, visitor: V) -> Result<V::Value, ReadError> {
        self.map_or_null(Keys::Scalars, Values::Plain, visitor)
    }

    fn deserialize_struct<V: Visitor<'de>>(
        self,
        name: &'static str,
        _fields: &'static [&'static str],
        visitor: V,
    ) -> Result<V::Value, ReadError> {
        // `yaml.v3` decodes a list or a definition tagged `!!null`, but not the block of a pointer field
        if matches!(name, "SegmentVersion" | "SegmentLru") {
            let (_, node) = self.node()?;
            if matches!(node, Node::Map(_, Some(tag)) if tag == "!!null") {
                return Err(ReadError::Decode("a block tagged !!null".to_owned()));
            }
        }
        let values = match name {
            VARIATIONS => Values::Variation,
            METADATA => Values::Metadata,
            ENRICHMENT => Values::Enrichment,
            _ => Values::Plain,
        };
        let keys = match values {
            Values::Plain => Keys::Strings,
            Values::Variation | Values::Metadata => Keys::Scalars,
            Values::Enrichment => Keys::ScalarsOrNull,
        };
        self.map_or_null(keys, values, visitor)
    }

    fn deserialize_seq<V: Visitor<'de>>(self, visitor: V) -> Result<V::Value, ReadError> {
        let (id, node) = self.node()?;
        match node {
            Node::Seq(items, _) => visitor.visit_seq(Items {
                parent: self,
                ids: items.iter(),
                next: 0,
            }),
            Node::Open | Node::Scalar(_) | Node::Map(..) | Node::Alias(_)
                if self.tree.is_null(id) =>
            {
                visitor.visit_seq(Items {
                    parent: self,
                    ids: [].iter(),
                    next: 0,
                })
            }
            Node::Open | Node::Scalar(_) | Node::Map(..) | Node::Alias(_) => Err(
                de::Error::invalid_type(de::Unexpected::Other("not a list"), &visitor),
            ),
        }
    }

    fn deserialize_enum<V: Visitor<'de>>(
        self,
        _name: &'static str,
        _variants: &'static [&'static str],
        visitor: V,
    ) -> Result<V::Value, ReadError> {
        let (_, node) = self.node()?;
        match node {
            Node::Scalar(scalar) => visitor.visit_enum(
                IntoDeserializer::<ReadError>::into_deserializer(text_of(scalar)?.as_str()),
            ),
            Node::Open | Node::Seq(..) | Node::Map(..) | Node::Alias(_) => Err(
                de::Error::invalid_type(de::Unexpected::Other("a collection"), &visitor),
            ),
        }
    }

    fn deserialize_newtype_struct<V: Visitor<'de>>(
        self,
        name: &'static str,
        visitor: V,
    ) -> Result<V::Value, ReadError> {
        if name == MEMBER {
            let node = self.tree.nodes.get(self.tree.target(self.id));
            if !matches!(node, Some(Node::Scalar(scalar)) if node_tag(scalar) == "!!str") {
                return Err(ReadError::Decode("expected a string".to_owned()));
            }
        }
        if name == ANY_KEYS {
            let before = self.tree.any_keys.replace(true);
            let read = visitor.visit_newtype_struct(self);
            self.tree.any_keys.set(before);
            return read;
        }
        visitor.visit_newtype_struct(self)
    }

    /// An integer field takes a scalar that `yaml.v3` resolves to an integer: not `1.0` or `1e3`.
    fn deserialize_i64<V: Visitor<'de>>(self, visitor: V) -> Result<V::Value, ReadError> {
        let (_, node) = self.node()?;
        match node {
            Node::Scalar(scalar) => match scalar_value(scalar) {
                Ok(Resolved::Int(n)) => visitor.visit_i64(n),
                Ok(
                    Resolved::Null
                    | Resolved::Bool(_)
                    | Resolved::Str(_)
                    | Resolved::Unsigned(_)
                    | Resolved::Float(_)
                    | Resolved::Time(_)
                    | Resolved::Merge,
                )
                | Err(()) => Err(ReadError::Decode("expected an integer".to_owned())),
            },
            Node::Open | Node::Seq(..) | Node::Map(..) | Node::Alias(_) => {
                Err(ReadError::Decode("expected an integer".to_owned()))
            }
        }
    }

    fn deserialize_bool<V: Visitor<'de>>(self, visitor: V) -> Result<V::Value, ReadError> {
        self.number_or_zero(false, visitor)
    }

    fn deserialize_f64<V: Visitor<'de>>(self, visitor: V) -> Result<V::Value, ReadError> {
        self.number_or_zero(true, visitor)
    }

    fn deserialize_f32<V: Visitor<'de>>(self, visitor: V) -> Result<V::Value, ReadError> {
        self.number_or_zero(true, visitor)
    }

    serde::forward_to_deserialize_any! {
        i8 i16 i32 i128 u8 u16 u32 u64 u128 char bytes byte_buf unit unit_struct
        tuple tuple_struct
    }
}

/// The value of a scalar that `yaml.v3` resolves to a float.
fn fraction_of(scalar: &Scalar) -> Option<f64> {
    match scalar_value(scalar) {
        Ok(Resolved::Float(f)) => Some(f),
        Ok(
            Resolved::Null
            | Resolved::Bool(_)
            | Resolved::Str(_)
            | Resolved::Int(_)
            | Resolved::Unsigned(_)
            | Resolved::Time(_)
            | Resolved::Merge,
        )
        | Err(()) => None,
    }
}

/// The text a scalar gives a string or enum field, as `yaml.v3` decodes it: a tag the text does not fit is refused, a
/// `!!binary` is decoded from base64, any other scalar keeps its written text.
fn text_of(scalar: &Scalar) -> Result<String, ReadError> {
    if scalar.tag.as_deref() == Some("!!binary") {
        let compact: String = scalar.text.chars().filter(|c| !c.is_whitespace()).collect();
        let bytes = base64::engine::general_purpose::STANDARD
            .decode(compact)
            .map_err(|_| {
                ReadError::Decode("a !!binary value is not base64".to_owned()).at(TAG_AT)
            })?;
        return String::from_utf8(bytes)
            .map_err(|_| ReadError::Decode("a !!binary value is not text".to_owned()).at(TAG_AT));
    }
    scalar_value(scalar)
        .map_err(|()| ReadError::Decode("a value does not fit its tag".to_owned()).at(TAG_AT))?;
    Ok(scalar.text.clone())
}

impl<'de> Reader<'de> {
    /// A bool or a float field: a null is the zero value, as `yaml.v3` sets it; any other node goes the way of any value.
    fn number_or_zero<V: Visitor<'de>>(
        self,
        float: bool,
        visitor: V,
    ) -> Result<V::Value, ReadError> {
        // as in `deserialize_option`: the node is counted once, by whichever of the two reads it
        if self.tree.is_null(self.tree.target(self.id)) && !self.tree.bootstrap {
            self.node()?;
            return if float {
                visitor.visit_f64(0.0)
            } else {
                visitor.visit_bool(false)
            };
        }
        de::Deserializer::deserialize_any(self, visitor)
    }

    fn map<V: Visitor<'de>>(
        &self,
        id: Id,
        keys: Keys,
        top_values: Values,
        visitor: V,
    ) -> Result<V::Value, ReadError> {
        // the keys of a map named by an alias are alias-driven, as its values are
        let through = self.aliased || matches!(self.tree.nodes.get(self.id), Some(Node::Alias(_)));
        let entries = self.tree.entries(id, keys, 0, through)?;
        visitor.visit_map(Entries {
            parent: *self,
            pairs: entries.into_iter(),
            value: None,
            top_values,
        })
    }

    /// A map or a struct; a null is an empty one, as yaml.v3 decodes it.
    fn map_or_null<V: Visitor<'de>>(
        self,
        keys: Keys,
        top_values: Values,
        visitor: V,
    ) -> Result<V::Value, ReadError> {
        let (id, node) = self.node()?;
        match node {
            Node::Map(..) if !self.tree.is_null(id) => self.map(id, keys, top_values, visitor),
            Node::Open | Node::Scalar(_) | Node::Seq(..) | Node::Map(..) | Node::Alias(_)
                if self.tree.is_null(id) =>
            {
                visitor.visit_map(Entries {
                    parent: self,
                    pairs: Vec::new().into_iter(),
                    value: None,
                    top_values,
                })
            }
            Node::Open | Node::Scalar(_) | Node::Seq(..) | Node::Map(..) | Node::Alias(_) => Err(
                de::Error::invalid_type(de::Unexpected::Other("not a mapping"), &visitor),
            ),
        }
    }
}

struct Items<'a> {
    parent: Reader<'a>,
    ids: std::slice::Iter<'a, Id>,
    next: usize,
}

impl<'de> de::SeqAccess<'de> for Items<'de> {
    type Error = ReadError;

    fn next_element_seed<T: de::DeserializeSeed<'de>>(
        &mut self,
        seed: T,
    ) -> Result<Option<T::Value>, ReadError> {
        let (id, index) = loop {
            let Some(id) = self.ids.next() else {
                return Ok(None);
            };
            let index = self.next;
            self.next = index.saturating_add(1);
            if !self.parent.tree.skipped.contains(id) {
                break (id, index);
            }
        };
        if self.parent.tree.bootstrap && self.parent.tree.is_null(self.parent.tree.target(*id)) {
            return Err(ReadError::Decode("empty list entry".to_owned())
                .at(self.parent.tree.place(*id))
                .through(PathStep::Index(index)));
        }
        self.parent.tree.enter(Step::Index(index));
        let read = seed.deserialize(self.parent.child(*id, Values::Plain));
        self.parent.tree.leave();
        read.map(Some).map_err(|error| {
            error
                .in_node(*id)
                // an error at an alias is one of the node it names, as `yaml.v3` tells it
                .at(self.parent.tree.place(self.parent.tree.target(*id)))
                .through(PathStep::Index(index))
        })
    }

    fn size_hint(&self) -> Option<usize> {
        Some(self.ids.len())
    }
}

struct Entries<'a> {
    parent: Reader<'a>,
    pairs: std::vec::IntoIter<Entry<'a>>,
    value: Option<(Id, &'a str, bool, Id)>,
    top_values: Values,
}

impl<'de> de::MapAccess<'de> for Entries<'de> {
    type Error = ReadError;

    fn next_key_seed<K: de::DeserializeSeed<'de>>(
        &mut self,
        seed: K,
    ) -> Result<Option<K::Value>, ReadError> {
        let (key, value, aliased, key_id) = loop {
            let Some(entry) = self.pairs.next() else {
                return Ok(None);
            };
            let left_out = self.top_values == Values::Enrichment
                && self.parent.tree.is_null(self.parent.tree.target(entry.3));
            if !left_out {
                break entry;
            }
            // semaphore checks the value all the same
            self.value = Some((entry.1, entry.0, entry.2, entry.3));
            de::MapAccess::next_value_seed(self, std::marker::PhantomData::<Value>)?;
        };
        self.value = Some((value, key, aliased, key_id));
        let key: StrDeserializer<'_, ReadError> = key.into_deserializer();
        seed.deserialize(key).map(Some).map_err(|error: ReadError| {
            error
                .keyed(|| self.parent.tree.key_place(key_id))
                .in_node(value)
                .at(self.parent.tree.place(key_id))
        })
    }

    fn next_value_seed<T: de::DeserializeSeed<'de>>(
        &mut self,
        seed: T,
    ) -> Result<T::Value, ReadError> {
        let (id, key, aliased, key_id) = self.value.take().ok_or(ReadError::Reason(NOT_YAML))?;
        let mut child = self.parent.child(id, self.top_values);
        child.aliased |= aliased;
        self.parent.tree.enter(Step::Key(key_id));
        let read = seed.deserialize(child);
        self.parent.tree.leave();
        read.map_err(|error| {
            let error = error
                .in_node(id)
                // an error at an alias is one of the node it names, as `yaml.v3` tells it
                .at(self.parent.tree.place(self.parent.tree.target(id)))
                .through(PathStep::Key(key.to_owned()));
            if self.parent.depth == 0 {
                error.in_flag(key)
            } else {
                error
            }
        })
    }

    fn size_hint(&self) -> Option<usize> {
        Some(self.pairs.len())
    }
}

/// Read `T` from the first document, as the walker and the decoder of the Go reader do.
///
/// # Errors
/// [`ConfigError::Invalid`] for a reason of the Go reader, [`ConfigError::Yaml`] for a text that does not fit.
pub(super) fn read<'a, T: Deserialize<'a>>(tree: &'a Tree) -> Result<Option<T>, ConfigError> {
    tree.deserializer()
        .map(|reader| {
            let at = tree.place(reader.id);
            T::deserialize(reader).map_err(|error| {
                let marked = error.at(at).marked();
                let nested = marked.in_nested_step();
                match ConfigError::from(ReadError::Marked(Box::new(marked))) {
                    ConfigError::Read(ReadFault::Decode { .. } | ReadFault::Date { .. })
                        if nested =>
                    {
                        ConfigError::Read(ReadFault::Unchecked)
                    }
                    error => error,
                }
            })
        })
        .transpose()
}

/// How many faults of one entry (a flag, a definition, a flag set file) are told.
pub const MAX_FAULTS: usize = 20;

/// A node of the document and where it stands: each is decoded and judged on its own.
#[derive(Debug, Clone)]
pub(super) struct Part {
    id: Id,
    depth: usize,
    aliased: bool,
    /// The steps to it, innermost first.
    path: Vec<PathStep>,
}

impl Part {
    /// Its place in the list it is an item of.
    fn index(&self) -> usize {
        match self.path.first() {
            Some(PathStep::Index(index)) => *index,
            Some(PathStep::Key(_)) | None => 0,
        }
    }
}

/// What decoding one [`Part`] as `T` gave.
pub(super) struct Judged<T> {
    /// `T` read without the refused values; `None` when nothing could be read.
    pub(super) value: Option<T>,
    pub(super) faults: Vec<Marked>,
    /// More faults than [`MAX_FAULTS`]: the rest is not told.
    pub(super) more: bool,
    /// The alias bound of the document is used up: nothing further can be judged.
    pub(super) stop: bool,
}

/// What `T` makes of `part`. The decoder of `serde` stops at its first fault, so the part is read again without each
/// value it refused.
pub(super) fn judge<T: de::DeserializeOwned>(tree: &mut Tree, part: &Part) -> Judged<T> {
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
const REQUIRED: [(&str, Supplied); 8] = [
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
enum Supplied {
    Text(&'static str),
    /// An empty list.
    List,
}

impl Tree {
    /// The value the mapping `id` writes for `name`.
    fn value_of(&self, id: Id, name: &str) -> Option<Id> {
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
    fn supply(&mut self, id: Id, message: &str) -> bool {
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
    fn left_out(&mut self, id: Id, message: &str) -> bool {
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
pub(super) fn more_faults(part: &Part, count: usize) -> String {
    let mut path = String::new();
    push_capped(&mut path, &path_text(&part.path));
    let lead = if path.is_empty() { "" } else { ": " };
    format!("{path}{lead}{count} more faults are not told")
}

/// One fault of a flag or segments file: the path of keys and the line, never a value.
pub(super) fn fault_line(marked: Marked) -> String {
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
    pub(super) fn whole(&self) -> Option<Part> {
        self.root.map(|id| Part {
            id,
            depth: 0,
            aliased: false,
            path: Vec::new(),
        })
    }

    /// The values of the root mapping by their keys, merge keys expanded; `None` for a document that is no mapping or
    /// whose keys are refused.
    pub(super) fn root_parts(&self, strings: bool) -> Option<Vec<(String, Part)>> {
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
    pub(super) fn item_parts(&self, list: &Part) -> Option<Vec<Part>> {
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
    pub(super) fn line_in(&self, part: &Part, path: &str) -> Option<usize> {
        Some(self.line_below(part.id, self.place(part.id).0, path, false)).filter(|line| *line > 0)
    }

    /// The line of the key `name` of the root mapping.
    pub(super) fn root_key_line(&self, name: &str) -> Option<usize> {
        let entries = self.entries(self.root?, Keys::Strings, 0, false).ok()?;
        let (.., key) = entries.into_iter().find(|entry| entry.0 == name)?;
        Some(self.place(key).0).filter(|line| *line > 0)
    }
}

/// A fault of a file that is read with its reason told: the path, the reason without the value, and the place.
fn told_fault(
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
    fn show_keys(&self, path: &mut [PathStep]) {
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
    pub(super) fn find_unknown(&self, marked: &mut Marked) {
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
    fn keys_named(&self, id: Id, name: &str) -> Vec<Id> {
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
    fn entry(&self, id: Id, step: &PathStep) -> Option<(Id, Id)> {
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
    pub(super) fn lines_of<'a>(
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
    pub(super) fn root_values(&self) -> BTreeMap<&str, Id> {
        self.root
            .and_then(|root| self.entries(root, Keys::Scalars, 0, false).ok())
            .unwrap_or_default()
            .into_iter()
            .map(|(name, value, ..)| (name, value))
            .collect()
    }

    /// `path` of a value below a flag, its place in a list counted as the findings of the flag check count it: without
    /// the null items before it.
    pub(super) fn without_null_items(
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
    fn nulls_before(&self, flag: Id) -> Vec<usize> {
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
    pub(super) fn with_null_items(&self, path: &str, flag: Id) -> Option<String> {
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

    fn line_below(&self, mut at: Id, mut line: usize, path: &str, nulls_left_out: bool) -> usize {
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
const RULES: &str = "targeting";

const STRAY_ALIAS: &str = "an alias names no anchor";

/// The line of the first alias of `text` that names no anchor.
fn stray_alias_line(text: &str) -> Option<usize> {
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
pub(super) fn whole_fault(text: &str, error: &ConfigError) -> String {
    let told = error.to_string();
    let line = told
        .contains(STRAY_ALIAS)
        .then(|| stray_alias_line(text))
        .flatten();
    line.map_or_else(|| told.clone(), |line| format!("line {line}: {told}"))
}

/// The most repeated keys of a file that are told apart before the ignored ones are known. A path is walked for each,
/// so the ones past them are only counted.
const KEPT_REPEATS: usize = 10_000;

/// The repeated keys of a file: the first ones, where they stand, and how many are past them.
pub(super) struct Repeats {
    found: Vec<(Option<usize>, Id)>,
    /// Each step once, with the one above it: a long name is not copied for everything below it.
    steps: Vec<(Option<usize>, Step)>,
    past: usize,
    hidden: bool,
    schema: Option<&'static schema::Node>,
}

/// The paths of the keys that no typed reader has, step by step: a dot in a name is not a step.
/// Kept as a tree, so that a repeated key is judged in one walk however deep it stands.
#[derive(Default)]
pub(super) struct Ignored {
    /// Such a path ends here.
    ends: bool,
    below: HashMap<PathStep, Self>,
}

impl Ignored {
    /// A key of the file itself that no reader has.
    pub(super) fn add_key(&mut self, name: String) {
        self.add([PathStep::Key(name)]);
    }

    fn add(&mut self, path: impl IntoIterator<Item = PathStep>) {
        let mut at = self;
        for step in path {
            at = at.below.entry(step).or_default();
        }
        at.ends = true;
    }
}

/// The repeated keys that are not below an `ignored` key, [`MAX_FAULTS`] at most and then how many more, before the
/// other `faults` of the file. Those past [`KEPT_REPEATS`] count as more: where they stand is not looked at.
pub(super) fn after_repeats(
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
    pub(super) fn drop_repeated(&mut self) -> Vec<String> {
        self.drop_repeated_hiding(self.bootstrap, MAX_FAULTS)
    }

    /// Keep in `ignored` the paths of the keys of `part`, just judged, that no typed reader has: a value that is not
    /// read refuses nothing.
    pub(super) fn note_ignored(&self, part: &Part, ignored: &mut Ignored) {
        let notes = self.notes.borrow();
        for below in &notes.all {
            let above = part.path.iter().rev().cloned();
            ignored.add(above.chain(below.iter().map(|step| self.step_name(*step))));
        }
    }

    /// As [`Tree::take_repeated`], with one line for those past `cap`.
    fn drop_repeated_hiding(&mut self, hidden: bool, cap: usize) -> Vec<String> {
        let repeats = self.take_repeated(hidden, cap);
        let mut lines = self.repeat_lines(&repeats);
        lines.extend((repeats.past > 0).then(|| "more faults are not told".to_owned()));
        lines
    }

    /// As [`Tree::drop_repeated`]; with `hidden` a name of the path is shown only as [`Told`] allows, for a file
    /// that can hold a secret where a key name stands.
    fn take_repeated(&mut self, hidden: bool, cap: usize) -> Repeats {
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
    fn without_repeats(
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
    fn repeat_lines(&mut self, repeats: &Repeats) -> Vec<String> {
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
    pub(super) fn drop_repeated_under(&mut self, schema: &'static schema::Node) -> Repeats {
        let before = self.schema.replace(schema);
        // many more than are told: which lie below an ignored key is known later, and the cut is [`after_repeats`]'s
        let told = self.take_repeated(self.bootstrap, KEPT_REPEATS);
        self.schema = before;
        told
    }

    /// A step of a path as written.
    fn step_name(&self, step: Step) -> PathStep {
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
    fn steps_above(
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
    fn path_of(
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
    fn show_repeated(&self, path: &mut [PathStep], key: Id, hidden: bool) {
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
fn is_named(block: &str) -> bool {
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
    fn read_config<T: de::DeserializeOwned>(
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
    fn items_of<T: de::DeserializeOwned, const N: usize>(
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

/// What a scalar resolves to.
#[derive(Debug, PartialEq)]
enum Resolved {
    Null,
    Bool(bool),
    Str(String),
    Int(i64),
    /// Above `i64::MAX`: an unsigned integer, which a variation does not accept.
    Unsigned(u64),
    Float(f64),
    Time(Stamp),
    Merge,
}

/// A timestamp as `yaml.v3` reads it, served as Go formats a `time.Time` in JSON.
#[derive(Debug, PartialEq)]
struct Stamp(String);

/// The tag of a scalar as `yaml.v3` keeps it in the node: the tag written, else `!!str` for a quoted or block scalar,
/// else what its text resolves to.
fn node_tag(scalar: &Scalar) -> String {
    match scalar.tag.as_deref() {
        Some(tag) if tag != "!" => tag.to_owned(),
        _ if scalar.style != ScalarStyle::Plain => "!!str".to_owned(),
        _ => resolve("", &scalar.text).map_or_else(|()| "!!str".to_owned(), |(tag, _)| tag),
    }
}

/// The value of a scalar: a string for a tag `!!str`, a quoted or block scalar without a tag, else `resolve`.
fn scalar_value(scalar: &Scalar) -> Result<Resolved, ()> {
    let tag = node_tag(scalar);
    let indicated = tag == "!!str";
    if indicated {
        return Ok(Resolved::Str(scalar.text.clone()));
    }
    resolve(&tag, &scalar.text).map(|(_, resolved)| resolved)
}

fn is_resolvable(tag: &str) -> bool {
    matches!(
        tag,
        "" | "!!str" | "!!bool" | "!!int" | "!!float" | "!!null" | "!!timestamp"
    )
}

/// `resolve` of yaml.v3: the tag the text resolves to and its value; an error where yaml.v3 fails to decode.
fn resolve(tag: &str, text: &str) -> Result<(String, Resolved), ()> {
    if !is_resolvable(tag) {
        return Ok((tag.to_owned(), Resolved::Str(text.to_owned())));
    }
    let (rtag, value) = resolve_text(tag, text);
    match (tag, rtag) {
        ("" | "!!str", _) => Ok((rtag.to_owned(), value)),
        (want, got) if want == got => Ok((rtag.to_owned(), value)),
        ("!!float", "!!int") => match value {
            Resolved::Int(n) => Ok(("!!float".to_owned(), Resolved::Float(float_of(n)))),
            Resolved::Null
            | Resolved::Bool(_)
            | Resolved::Str(_)
            | Resolved::Unsigned(_)
            | Resolved::Float(_)
            | Resolved::Time(_)
            | Resolved::Merge => Err(()),
        },
        _ => Err(()),
    }
}

/// `float64(n)`: the nearest float, ties to even, which the decimal parse gives too.
fn float_of(n: i64) -> f64 {
    n.to_string().parse().unwrap_or(f64::NAN)
}

fn resolve_text(tag: &str, text: &str) -> (&'static str, Resolved) {
    let first = text.as_bytes().first().copied();
    let hint = match first {
        None => b'N',
        Some(b'+' | b'-') => b'S',
        Some(b'0'..=b'9') => b'D',
        Some(b'y' | b'Y' | b'n' | b'N' | b't' | b'T' | b'f' | b'F' | b'o' | b'O' | b'~' | b'<') => {
            b'M'
        }
        Some(b'.') => b'.',
        Some(_) => 0,
    };
    if hint == 0 || tag == "!!str" {
        return ("!!str", Resolved::Str(text.to_owned()));
    }
    if let Some(item) = resolve_map(text) {
        return item;
    }
    match hint {
        b'.' => {
            if let Ok(f) = text.parse::<f64>()
                && f.is_finite()
            {
                return ("!!float", Resolved::Float(f));
            }
        }
        b'D' | b'S' => {
            if let Some(found) = resolve_number(tag, text) {
                return found;
            }
        }
        _ => {}
    }
    ("!!str", Resolved::Str(text.to_owned()))
}

fn resolve_map(text: &str) -> Option<(&'static str, Resolved)> {
    Some(match text {
        "true" | "True" | "TRUE" => ("!!bool", Resolved::Bool(true)),
        "false" | "False" | "FALSE" => ("!!bool", Resolved::Bool(false)),
        "" | "~" | "null" | "Null" | "NULL" => ("!!null", Resolved::Null),
        ".nan" | ".NaN" | ".NAN" => ("!!float", Resolved::Float(f64::NAN)),
        ".inf" | ".Inf" | ".INF" | "+.inf" | "+.Inf" | "+.INF" => {
            ("!!float", Resolved::Float(f64::INFINITY))
        }
        "-.inf" | "-.Inf" | "-.INF" => ("!!float", Resolved::Float(f64::NEG_INFINITY)),
        "<<" => ("!!merge", Resolved::Merge),
        _ => return None,
    })
}

fn resolve_number(tag: &str, text: &str) -> Option<(&'static str, Resolved)> {
    if (tag.is_empty() || tag == "!!timestamp")
        && let Some(stamp) = parse_timestamp(text)
    {
        return Some(("!!timestamp", Resolved::Time(Stamp(stamp))));
    }
    let plain: String = text.chars().filter(|c| *c != '_').collect();
    match parse_int(&plain) {
        Some(Int::Fits(n)) => return Some(("!!int", Resolved::Int(n))),
        Some(Int::Unsigned(n)) => return Some(("!!int", Resolved::Unsigned(n))),
        None => {}
    }
    if is_yaml_float(&plain)
        && let Ok(f) = plain.parse::<f64>()
        && f.is_finite()
    {
        return Some(("!!float", Resolved::Float(f)));
    }
    None
}

enum Int {
    Fits(i64),
    Unsigned(u64),
}

/// `strconv.ParseInt(s, 0, 64)` and then `ParseUint(s, 0, 64)`.
fn parse_int(plain: &str) -> Option<Int> {
    let (negative, body) = match plain.as_bytes().first()? {
        b'-' => (true, plain.get(1..)?),
        b'+' => (false, plain.get(1..)?),
        _ => (false, plain),
    };
    let (radix, digits) = match body.as_bytes() {
        [b'0', b'x' | b'X', ..] => (16, body.get(2..)?),
        [b'0', b'b' | b'B', ..] => (2, body.get(2..)?),
        [b'0', b'o' | b'O', ..] => (8, body.get(2..)?),
        [b'0', _, ..] => (8, body.get(1..)?),
        _ => (10, body),
    };
    if digits.is_empty() || !digits.bytes().all(|b| b.is_ascii_alphanumeric()) {
        return None;
    }
    let magnitude = u128::from_str_radix(digits, radix).ok()?;
    if negative {
        let n = i128::try_from(magnitude).ok()?.checked_neg()?;
        return i64::try_from(n).ok().map(Int::Fits);
    }
    if let Ok(n) = i64::try_from(magnitude) {
        return Some(Int::Fits(n));
    }
    // `ParseUint` takes no sign, so a signed text above `i64::MAX` is a float
    if plain.starts_with('+') {
        return None;
    }
    u64::try_from(magnitude).ok().map(Int::Unsigned)
}

/// `^[-+]?(\.[0-9]+|[0-9]+(\.[0-9]*)?)([eE][-+]?[0-9]+)?$`
fn is_yaml_float(s: &str) -> bool {
    let s = s.strip_prefix(['-', '+']).unwrap_or(s);
    let (mantissa, exponent) = s
        .split_once(['e', 'E'])
        .map_or((s, None), |(mantissa, exponent)| (mantissa, Some(exponent)));
    let digits = |t: &str| !t.is_empty() && t.bytes().all(|b| b.is_ascii_digit());
    let mantissa_ok = match mantissa.split_once('.') {
        None => digits(mantissa),
        Some(("", fraction)) => digits(fraction),
        Some((whole, fraction)) => digits(whole) && (fraction.is_empty() || digits(fraction)),
    };
    let exponent_ok = exponent.is_none_or(|e| digits(e.strip_prefix(['-', '+']).unwrap_or(e)));
    mantissa_ok && exponent_ok
}

/// The value of a scalar as the walker of semaphore lets it into a free-form position: a tag outside the core scalars,
/// NaN and infinity are refused; a timestamp and an unsigned integer are refused as the whole value of a variation.
fn scalar_to_value(scalar: &Scalar, top: Values) -> Result<Value, &'static str> {
    let tag = node_tag(scalar);
    if !matches!(
        tag.as_str(),
        "!!str" | "!!bool" | "!!timestamp" | "!!int" | "!!null" | "!!float"
    ) {
        return Err("a variation has a type that is not a flag value");
    }
    let resolved = scalar_value(scalar).map_err(|()| MISFIT)?;
    Ok(match resolved {
        Resolved::Null => Value::Null,
        Resolved::Bool(b) => Value::Bool(b),
        Resolved::Int(n) => Value::Number(Number::from(n)),
        Resolved::Unsigned(_) if top == Values::Variation => {
            return Err(UNSIGNED);
        }
        Resolved::Unsigned(n) => Value::Number(Number::from(n)),
        Resolved::Float(f) if !f.is_finite() => return Err("a number is not finite"),
        Resolved::Float(f) => float_value(f),
        Resolved::Time(_) if top == Values::Variation => return Err(TIMESTAMP),
        Resolved::Time(Stamp(text)) if top == Values::Metadata => {
            Value::Tagged(Box::new(yaml_serde::value::TaggedValue {
                tag: yaml_serde::value::Tag::new("timestamp"),
                value: Value::String(text),
            }))
        }
        Resolved::Str(text) | Resolved::Time(Stamp(text)) => Value::String(text),
        Resolved::Merge => return Err("a merge indicator is not a value"),
    })
}

/// semaphore serves a float that has no fraction without one (`1000`); a whole float is kept as an integer so the
/// served text is the same. Negative zero stays a float: Go writes it as `-0`, an integer has no sign for it.
fn float_value(f: f64) -> Value {
    let negative_zero = f == 0.0 && f.is_sign_negative();
    let whole = (f.fract() == 0.0 && f.abs() < 9e15 && !negative_zero)
        .then(|| format!("{f}").parse::<i64>().ok())
        .flatten();
    whole.map_or_else(
        || Value::Number(Number::from(f)),
        |n| Value::Number(Number::from(n)),
    )
}

/// `parseTimestamp` of yaml.v3 and the JSON text of the `time.Time` it gives.
fn parse_timestamp(s: &str) -> Option<String> {
    let b = s.as_bytes();
    let lead = b.iter().take_while(|c| c.is_ascii_digit()).count();
    if lead != 4 || lead == b.len() || b.get(4) != Some(&b'-') {
        return None;
    }
    let mut cur = Cursor { rest: b };
    cur.timestamp()
}

struct Cursor<'a> {
    rest: &'a [u8],
}

fn digit_value(n: u32, digit: u8) -> u32 {
    n.saturating_mul(10)
        .saturating_add(u32::from(digit.saturating_sub(b'0')))
}

impl Cursor<'_> {
    const fn peek(&self) -> Option<u8> {
        self.rest.first().copied()
    }

    fn bump(&mut self) {
        self.rest = self.rest.get(1..).unwrap_or_default();
    }

    fn eat(&mut self, c: u8) -> bool {
        let hit = self.peek() == Some(c);
        if hit {
            self.bump();
        }
        hit
    }

    /// One or two digits (Go `getnum` without a fixed width), within `lo..=hi`.
    fn num(&mut self, lo: u32, hi: u32) -> Option<u32> {
        let mut n = 0u32;
        let mut width = 0u8;
        while width < 2 {
            let Some(d) = self.peek().filter(u8::is_ascii_digit) else {
                break;
            };
            n = digit_value(n, d);
            self.bump();
            width = width.saturating_add(1);
        }
        (width > 0 && (lo..=hi).contains(&n)).then_some(n)
    }

    fn fixed(&mut self, width: usize) -> Option<u32> {
        let (digits, rest) = self.rest.split_at_checked(width)?;
        if !digits.iter().all(u8::is_ascii_digit) {
            return None;
        }
        self.rest = rest;
        Some(digits.iter().fold(0, |n, d| digit_value(n, *d)))
    }

    fn timestamp(&mut self) -> Option<String> {
        let year = self.fixed(4)?;
        if !self.eat(b'-') {
            return None;
        }
        let month = self.num(1, 12)?;
        if !self.eat(b'-') {
            return None;
        }
        let leap =
            year.is_multiple_of(4) && (!year.is_multiple_of(100) || year.is_multiple_of(400));
        let days = match month {
            2 if leap => 29,
            2 => 28,
            4 | 6 | 9 | 11 => 30,
            _ => 31,
        };
        let day = self.num(1, days)?;
        let mut text = format!("{year:04}-{month:02}-{day:02}");
        match self.peek() {
            None => text.push_str("T00:00:00Z"),
            Some(b'T' | b't') => {
                self.bump();
                let clock = self.clock()?;
                let zone = self.zone()?;
                self.peek().is_none().then_some(())?;
                write!(text, "T{clock}{zone}").ok()?;
            }
            Some(b' ') => {
                // Go's `time.Parse` takes a run of spaces for the one space of the layout
                while self.eat(b' ') {}
                let clock = self.clock()?;
                self.peek().is_none().then_some(())?;
                write!(text, "T{clock}Z").ok()?;
            }
            Some(_) => return None,
        }
        Some(text)
    }

    /// `hh:mm:ss` and the fraction without its trailing zeros, as `RFC3339Nano` writes it.
    fn clock(&mut self) -> Option<String> {
        let hour = self.num(0, 23)?;
        if !self.eat(b':') {
            return None;
        }
        let minute = self.num(0, 59)?;
        if !self.eat(b':') {
            return None;
        }
        let second = self.num(0, 59)?;
        let mut text = format!("{hour:02}:{minute:02}:{second:02}");
        let fraction = matches!(self.peek(), Some(b'.' | b','))
            && self.rest.get(1).is_some_and(u8::is_ascii_digit);
        if fraction {
            self.bump();
            let mut digits = String::new();
            while let Some(d) = self.peek().filter(u8::is_ascii_digit) {
                digits.push(char::from(d));
                self.bump();
            }
            digits.truncate(9);
            let trimmed = digits.trim_end_matches('0');
            if !trimmed.is_empty() {
                text.push('.');
                text.push_str(trimmed);
            }
        }
        Some(text)
    }

    fn zone(&mut self) -> Option<String> {
        if self.eat(b'Z') {
            return Some("Z".to_owned());
        }
        let sign = if self.eat(b'+') {
            '+'
        } else if self.eat(b'-') {
            '-'
        } else {
            return None;
        };
        let hours = self.fixed(2)?;
        if !self.eat(b':') {
            return None;
        }
        let minutes = self.fixed(2)?;
        (hours <= 24 && minutes <= 60).then_some(())?;
        if hours == 0 && minutes == 0 {
            return Some("Z".to_owned());
        }
        Some(format!("{sign}{hours:02}:{minutes:02}"))
    }
}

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

    /// The public read holds a file to the 64 MiB: no bound of its own replaces the one of the parsed tree.
    #[rstest]
    fn the_read_of_a_set_file_bounds_aliased_text() {
        let entry = format!("&e {{key: \"{}\"}}", "k".repeat(1 << 20));
        let text = format!("flags: [{entry}{}]\n", ", *e".repeat(80));
        let [flags] = ConfigError::set_file_items::<Entry, 1>(&text, ["flags"]);
        let kept = flags
            .iter()
            .filter(|(_, entry, _)| entry.key.as_ref().is_some_and(|key| key.len() > 1))
            .count();
        // the written entry and the aliases of 1 MiB that fit into the bound, of the 80
        assert!((60..=65).contains(&kept), "{kept}");
    }
}
