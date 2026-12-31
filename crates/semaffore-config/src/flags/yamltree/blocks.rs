//! The blocks of streams, in-process evaluation and the collector are read key by key before the typed reading, so
//! that every fault of them is told at once, in the order of the file, as the walker of semaphore does it
//! (`decode.go`). The typed reading stops at the first.

use semaffore_rules::go_quoted;
use serde::Deserialize;
use serde::de::DeserializeOwned;

use super::{Id, Node, ReadError, Reader, Tree, Values, node_tag, path_text};
use crate::error::{ConfigError, YamlError};
use crate::streaming::{Collector, InProcess, Streams};
use crate::{Told, schema};

type Read = fn(&Tree, Id) -> Result<(), ReadError>;

/// A block of settings: how it is read, its blocks, and its list of texts.
struct Block {
    read: Read,
    nested: &'static [(&'static str, &'static Self)],
    texts: Option<&'static str>,
}

const fn leaf(read: Read) -> Block {
    Block {
        read,
        nested: &[],
        texts: None,
    }
}

static SSE: Block = leaf(|tree, id| Streams::read_sse(reader(tree, id)));
static WEBSOCKET: Block = leaf(|tree, id| Streams::read_websocket(reader(tree, id)));
static STREAMS: Block = Block {
    nested: &[("sse", &SSE), ("websocket", &WEBSOCKET)],
    texts: Some("allowedOrigins"),
    ..leaf(read::<Streams>)
};
static COLLECTOR: Block = leaf(read::<Collector>);
static SEGMENT: Block = leaf(|tree, id| InProcess::read_segment_size(reader(tree, id)));
static IN_PROCESS: Block = Block {
    nested: &[("maxInlinedSegmentSize", &SEGMENT)],
    ..leaf(read::<InProcess>)
};
const BLOCKS: [(&str, &Block); 3] = [
    ("streams", &STREAMS),
    ("inProcessEvaluation", &IN_PROCESS),
    ("collector", &COLLECTOR),
];

const fn reader(tree: &Tree, id: Id) -> Reader<'_> {
    Reader {
        tree,
        id,
        depth: 1,
        top: Values::Plain,
        aliased: false,
        passed: None,
    }
}

fn read<T: DeserializeOwned>(tree: &Tree, id: Id) -> Result<(), ReadError> {
    T::deserialize(reader(tree, id)).map(drop)
}

fn is_null(tree: &Tree, id: Id) -> bool {
    // the typed reading's own answer, a mapping tagged null among them
    tree.is_null(tree.target(id))
}

fn is_text(tree: &Tree, id: Id) -> bool {
    matches!(tree.nodes.get(tree.target(id)), Some(Node::Scalar(scalar)) if node_tag(scalar) == "!!str")
}

/// The pairs of the mapping at `id`; `None` for another node.
fn pairs(tree: &Tree, id: Id) -> Option<Vec<(Id, Id)>> {
    match tree.nodes.get(tree.target(id)) {
        Some(Node::Map(pairs, _)) => Some(pairs.clone()),
        Some(Node::Open | Node::Scalar(..) | Node::Seq(..) | Node::Alias(..)) | None => None,
    }
}

fn key_text(tree: &Tree, id: Id) -> Option<String> {
    match tree.nodes.get(tree.target(id)) {
        Some(Node::Scalar(key)) => Some(key.text.clone()),
        Some(Node::Open | Node::Seq(..) | Node::Map(..) | Node::Alias(..)) | None => None,
    }
}

struct Walk {
    tree: Tree,
    faults: Vec<ConfigError>,
}

impl Walk {
    fn fault(&mut self, path: &str, at: Id, reason: &str) {
        let place = self.tree.place(at);
        let message = format!("{path}: {reason}");
        self.faults
            .push(ConfigError::Yaml(YamlError::new(&message, Some(place))));
    }

    /// The fault of the typed reading of the node at `path`.
    fn read_fault(&mut self, path: &str, at: Id, error: ReadError) {
        let mut marked = error.in_node(at).at(self.tree.place(at)).marked();
        self.tree.find_unknown(&mut marked);
        let mut path = path.to_owned();
        let inner = path_text(&marked.path);
        if !inner.is_empty() {
            path = format!("{path}.{inner}");
        }
        let told = YamlError::told(&path, &marked.error.to_string(), marked.key_at);
        let message = format!("{path}: {told}");
        self.faults
            .push(ConfigError::Yaml(YamlError::new(&message, marked.at)));
    }

    /// One key of the mapping at `path`: `false` where it was written before.
    fn first(&mut self, seen: &mut Vec<String>, path: &str, key: &str, at: Id) -> bool {
        if seen.iter().any(|one| one == key) {
            // a setting of the block is told by its name, any other key by where it stands
            let block = path.split('.').try_fold(schema::BOOTSTRAP, |above, step| {
                above.below(schema::Step::Key(step))
            });
            let told = if block.is_some_and(|block| block.knows(key)) {
                Told::accepted(key)
            } else {
                Told::at(self.tree.key_place(at))
            };
            let path = format!("{path}.{told}");
            self.fault(&path, at, "duplicate name: key written twice");
            return false;
        }
        seen.push(key.to_owned());
        true
    }

    fn block(&mut self, path: &str, block: &Block, id: Id) {
        let Some(entries) = pairs(&self.tree, id) else {
            if let Err(error) = (block.read)(&self.tree, id) {
                self.read_fault(path, id, error);
            }
            return;
        };
        let mut seen = Vec::new();
        for (key_id, value) in entries {
            // the walker of semaphore reads a key that is a list or a mapping as the empty name
            let key = key_text(&self.tree, key_id).unwrap_or_default();
            if self.first(&mut seen, path, &key, key_id) {
                self.entry(path, block, &key, (key_id, value));
            }
        }
    }

    /// One key of the block at `path` and its value.
    fn entry(&mut self, path: &str, block: &Block, key: &str, (key_id, value): (Id, Id)) {
        // a key of the block is told by its name, any other one by where it stands
        let child = format!("{path}.{key}");
        let unnamed = format!("{path}.{}", Told::at(self.tree.key_place(key_id)));
        if let Some((_, nested)) = block.nested.iter().find(|(name, _)| *name == key) {
            if !is_null(&self.tree, value) {
                self.block(&child, nested, value);
            }
        } else if block.texts == Some(key) {
            self.texts(&child, value);
        } else if key == "<<" || !is_text(&self.tree, key_id) {
            self.unknown(&unnamed, key_id);
        } else {
            self.typed((path, &unnamed), block, (key_id, value));
        }
    }

    /// The block with this one key: the typed reading tells what is wrong with it.
    fn typed(&mut self, (path, unnamed): (&str, &str), block: &Block, (key_id, value): (Id, Id)) {
        let at = self.tree.place(key_id);
        let one = self.tree.add(Node::Map(vec![(key_id, value)], None), at);
        match (block.read)(&self.tree, one) {
            Ok(()) => {}
            Err(error) if error.is_unknown_field() => self.unknown(unnamed, key_id),
            Err(error) => self.read_fault(path, value, error),
        }
    }

    fn unknown(&mut self, path: &str, at: Id) {
        let reason = format!(
            "unknown key: {}",
            go_quoted(&Told::at(self.tree.key_place(at)).to_string())
        );
        self.fault(path, at, &reason);
    }

    fn texts(&mut self, path: &str, id: Id) {
        let Some(Node::Seq(items, _)) = self.tree.nodes.get(self.tree.target(id)) else {
            if !is_null(&self.tree, id)
                && let Err(error) = read::<Vec<String>>(&self.tree, id)
            {
                self.read_fault(path, id, error);
            }
            return;
        };
        for (index, item) in items.clone().into_iter().enumerate() {
            let child = format!("{path}[{index}]");
            if is_null(&self.tree, item) {
                self.fault(&child, item, "required value missing: empty list entry");
            } else if let Err(error) = read::<String>(&self.tree, item) {
                self.read_fault(&child, item, error);
            }
        }
    }

    fn server(&mut self, id: Id) {
        let mut seen = Vec::new();
        for (key_id, value) in pairs(&self.tree, id).unwrap_or_default() {
            let Some(key) = key_text(&self.tree, key_id) else {
                continue;
            };
            let Some((_, block)) = BLOCKS.iter().find(|(name, _)| *name == key) else {
                continue;
            };
            if !self.first(&mut seen, "server", &key, key_id) || is_null(&self.tree, value) {
                continue;
            }
            let path = format!("server.{key}");
            // the one block with a second shape, a boolean
            if key == "inProcessEvaluation" && pairs(&self.tree, value).is_none() {
                self.in_process_scalar(path, value);
                continue;
            }
            self.block(&path, block, value);
        }
    }

    /// `inProcessEvaluation` written as no mapping.
    fn in_process_scalar(&mut self, path: String, value: Id) {
        // Go hands a scalar to the type's own reader, and names the kind of the type for a list, whatever it holds
        if matches!(
            self.tree.nodes.get(self.tree.target(value)),
            Some(Node::Seq(..))
        ) {
            self.faults
                .push(ConfigError::invalid(path, "expected struct"));
            return;
        }
        match InProcess::deserialize(reader(&self.tree, value)) {
            Ok(read) if read.refused() => self.faults.push(ConfigError::invalid(
                path,
                "expected a boolean or an object",
            )),
            Ok(_) => {}
            Err(error) => self.read_fault(&path, value, error),
        }
    }
}

impl ConfigError {
    /// Every fault of the reading of the four blocks of `server`. A text that does not parse is left to the typed
    /// reading, as is the rest of the file.
    pub(crate) fn read_blocks(text: &str) -> Result<(), Self> {
        let Ok(mut tree) = Tree::parse_as(text, false) else {
            return Ok(());
        };
        tree.bootstrap = true;
        let server = tree.root.and_then(|root| {
            pairs(&tree, root)?
                .into_iter()
                .find(|(key, _)| key_text(&tree, *key).as_deref() == Some("server"))
        });
        let Some((_, server)) = server.filter(|(_, server)| !is_null(&tree, *server)) else {
            return Ok(());
        };
        let mut walk = Walk {
            tree,
            faults: Vec::new(),
        };
        walk.server(server);
        Self::collect(walk.faults)
    }
}
