//! The parser events of a YAML text, from a port of libyaml (`libyaml-rs`, behind `semaffore-yaml`), the parser `yaml.v3` is a
//! port of. The two
//! depth limits `yaml.v3` added on top of libyaml are checked here as the events arrive: the library scans only as far
//! ahead as a simple key can reach (1,024 characters), so a text that nests too deep is left early.

use std::collections::BTreeMap;

pub(super) use semaffore_yaml::ScalarStyle;
use semaffore_yaml::{CollectionStyle, Error, Mark, Marked, Parser, Token, TokenKind, Tokens};

/// `max_flow_level` and `max_indents` of `yaml.v3`.
const MAX_LEVEL: usize = 10_000;

/// What `yaml.v3` says about a `%YAML` directive other than `1.1`; libyaml also takes `1.2`.
const INCOMPATIBLE: &str = "found incompatible YAML document";

/// One event. An anchor is a number, `0` for none; an alias carries the number of the latest anchor of its name.
pub(super) enum Event {
    Scalar(String, ScalarStyle, usize, Option<String>),
    Alias(usize),
    SequenceStart(usize, Option<String>),
    SequenceEnd,
    MappingStart(usize, Option<String>),
    MappingEnd,
    DocumentStart,
    /// With the byte position of the token that ended the document.
    DocumentEnd(usize),
    StreamStart,
    StreamEnd,
}

pub(super) enum Fault {
    /// The problem as the parser words it (a fixed text, no value of the document) and where it found it.
    Syntax(&'static str, Option<(usize, usize)>),
    TooDeep,
}

#[derive(Default)]
struct Anchors {
    ids: BTreeMap<String, usize>,
    last: usize,
}

impl Anchors {
    fn define(&mut self, name: Option<String>) -> usize {
        name.map_or(0, |name| {
            self.last = self.last.saturating_add(1);
            self.ids.insert(name, self.last);
            self.last
        })
    }
}

/// What `yaml.v3` says about a `?` in a plain scalar of a flow sequence and of a flow mapping.
const SEQUENCE_PROBLEM: &str = "did not find expected ',' or ']'";
const MAPPING_PROBLEM: &str = "did not find expected ',' or '}'";

/// One open collection or implicit pair.
enum Level {
    /// A flow sequence or flow mapping (`[` or `{`), with the problem `yaml.v3` reports on a `?` in a plain scalar.
    Flow(&'static str),
    /// A block collection.
    Block,
    /// An implicit `key: value` mapping inside a flow sequence (`[k: v]`): `yaml.v3` pushes neither a flow level nor an indent.
    Pair,
}

/// The open collections, tracking flow and block depths separately as `yaml.v3` does.
#[derive(Default)]
struct Levels {
    open: Vec<Level>,
    flow: usize,
    block: usize,
}

impl Levels {
    fn open(&mut self, level: Level) -> Result<(), Fault> {
        let count = match level {
            Level::Flow(_) => &mut self.flow,
            Level::Block => &mut self.block,
            Level::Pair => {
                self.open.push(level);
                return Ok(());
            }
        };
        self.open.push(level);
        *count = count.saturating_add(1);
        if *count > MAX_LEVEL {
            return Err(Fault::TooDeep);
        }
        Ok(())
    }

    fn close(&mut self) {
        match self.open.pop() {
            Some(Level::Flow(_)) => self.flow = self.flow.saturating_sub(1),
            Some(Level::Block) => self.block = self.block.saturating_sub(1),
            Some(Level::Pair) | None => {}
        }
    }

    /// The fault of a `?` in a plain scalar here. `yaml.v3` ends a plain scalar of a flow collection at a `?` and then
    /// finds no comma; libyaml takes the `?` as part of the scalar.
    fn question_mark(&self) -> Option<&'static str> {
        if self.flow == 0 {
            return None;
        }
        self.open.iter().rev().find_map(|level| match level {
            Level::Flow(problem) => Some(*problem),
            Level::Block | Level::Pair => None,
        })
    }
}

impl From<Error> for Fault {
    fn from(error: Error) -> Self {
        match error {
            Error::Syntax { problem, mark } => Self::Syntax(problem, mark.map(place)),
            Error::Memory => Self::Syntax("out of memory", None),
            Error::NotUtf8 { mark } => Self::Syntax("invalid UTF-8", Some(place(mark))),
        }
    }
}

/// The line and column of a mark, both from 1.
const fn place(mark: Mark) -> (usize, usize) {
    (mark.line.saturating_add(1), mark.column.saturating_add(1))
}

/// The events of `text`, each with the line and column it starts on.
pub(super) struct Events<'a> {
    text: &'a str,
}

impl<'a> Events<'a> {
    pub(super) const fn new(text: &'a str) -> Self {
        Self { text }
    }

    /// Hand each event to `take`, until the stream ends, `take` returns `false`, or an error.
    pub(super) fn for_each<E: From<Fault>>(
        &self,
        mut take: impl FnMut(Event, (usize, usize)) -> Result<bool, E>,
    ) -> Result<(), E> {
        let mut parser = Parser::new(self.text.as_bytes()).map_err(Fault::from)?;
        let mut translation = Translation::default();
        while let Some(Marked {
            event: parsed,
            start,
            end,
        }) = parser.next_event().map_err(Fault::from)?
        {
            let at = place(start);
            // a `key: value` pair in a flow sequence is a mapping without a `{`: it takes neither a flow nor a block level
            let pair = start.index == end.index;
            let event = translation.event(parsed, (start.index, at), pair)?;
            let end = matches!(event, Event::StreamEnd);
            if !take(event, at)? || end {
                break;
            }
        }
        Ok(())
    }
}

/// What the events before say about the next one.
#[derive(Default)]
struct Translation {
    anchors: Anchors,
    levels: Levels,
}

impl Translation {
    /// The event of the tree for one of the parser, which starts at the byte and place `start`.
    fn event(
        &mut self,
        parsed: semaffore_yaml::Event,
        (index, at): (usize, (usize, usize)),
        pair: bool,
    ) -> Result<Event, Fault> {
        Ok(match parsed {
            semaffore_yaml::Event::StreamStart => Event::StreamStart,
            semaffore_yaml::Event::StreamEnd => Event::StreamEnd,
            semaffore_yaml::Event::DocumentStart { version } => {
                if version.is_some_and(|version| version != (1, 1)) {
                    return Err(Fault::Syntax(INCOMPATIBLE, Some(at)));
                }
                Event::DocumentStart
            }
            semaffore_yaml::Event::DocumentEnd => Event::DocumentEnd(index),
            semaffore_yaml::Event::Alias { anchor } => {
                Event::Alias(self.anchors.ids.get(&anchor).copied().unwrap_or(0))
            }
            semaffore_yaml::Event::Scalar {
                anchor,
                tag,
                value,
                style,
            } => {
                self.plain_scalar(&value, style, at)?;
                Event::Scalar(value, style, self.anchors.define(anchor), tag)
            }
            semaffore_yaml::Event::SequenceStart { anchor, tag, style } => {
                let level = if style == CollectionStyle::Flow {
                    Level::Flow(SEQUENCE_PROBLEM)
                } else {
                    Level::Block
                };
                self.levels.open(level)?;
                Event::SequenceStart(self.anchors.define(anchor), tag)
            }
            semaffore_yaml::Event::MappingStart { anchor, tag, style } => {
                let level = match style {
                    CollectionStyle::Flow if pair => Level::Pair,
                    CollectionStyle::Flow => Level::Flow(MAPPING_PROBLEM),
                    CollectionStyle::Block => Level::Block,
                };
                self.levels.open(level)?;
                Event::MappingStart(self.anchors.define(anchor), tag)
            }
            semaffore_yaml::Event::SequenceEnd => {
                self.levels.close();
                Event::SequenceEnd
            }
            semaffore_yaml::Event::MappingEnd => {
                self.levels.close();
                Event::MappingEnd
            }
        })
    }

    /// The `?` that `yaml.v3` refuses in a plain scalar of a flow collection.
    fn plain_scalar(
        &self,
        value: &str,
        style: ScalarStyle,
        at: (usize, usize),
    ) -> Result<(), Fault> {
        if style == ScalarStyle::Plain
            && value.contains('?')
            && let Some(problem) = self.levels.question_mark()
        {
            return Err(Fault::Syntax(problem, Some(at)));
        }
        Ok(())
    }
}

/// How many tokens `yaml.v3` has in hand past the one it looks at: its scanner reads on to place comments, libyaml does
/// not.
const AHEAD: usize = 2;

/// What the scanner says about a key that needs a `:` and has none.
const NO_COLON: &str = "could not find expected ':'";

/// Whether `yaml.v3` gets to the end of a document that ends at the token at byte `end`: by then its scanner has read
/// [`AHEAD`] tokens past that one, and a fault in them fails the document.
pub(super) fn read_ahead(text: &str, end: usize) -> Result<(), Fault> {
    // a mark counts the bytes behind a byte order mark
    let text = text.strip_prefix('\u{feff}').unwrap_or(text);
    let mut tokens = Tokens::new(text.as_bytes())?;
    let mut past = Past::default();
    loop {
        match tokens.next_token() {
            Ok(Some(token)) if token.kind != TokenKind::StreamEnd => {
                if past.count(token, end) >= Some(AHEAD) {
                    return Ok(());
                }
            }
            Ok(_) => return Ok(()),
            Err(fault) => return fault_ahead(text, end, fault),
        }
    }
}

/// libyaml resolves whether a token starts a key before it gives it, so its fault can lie past the tokens `yaml.v3`
/// reads: what stands before the faulty one says whether they were all there.
fn fault_ahead(text: &str, end: usize, fault: semaffore_yaml::TokenFault) -> Result<(), Fault> {
    let Some(mark) = fault.start else {
        return Err(Fault::Syntax(fault.problem, None));
    };
    // a key that found no `:` is itself one of the tokens read
    let wanted = if fault.problem == NO_COLON {
        AHEAD - 1
    } else {
        AHEAD
    };
    if written_past(text, mark.index, end, wanted)? {
        Ok(())
    } else {
        Err(Fault::Syntax(fault.problem, Some(place(mark))))
    }
}

/// The count of the tokens past the one at `end`.
#[derive(Default)]
struct Past(Option<usize>);

impl Past {
    /// `None` before the token at `end`, `0` for it.
    fn count(&mut self, token: Token, end: usize) -> Option<usize> {
        self.0 = self.0.map_or_else(
            || (token.start.index >= end && token.kind != TokenKind::BlockEnd).then_some(0),
            |count| Some(count.saturating_add(1)),
        );
        self.0
    }
}

/// Whether `text` holds `wanted` written tokens past the one at `end` before the byte `cut`. The block ends there are
/// not written: the scanner makes them up.
fn written_past(text: &str, cut: usize, end: usize, wanted: usize) -> Result<bool, Fault> {
    let Some(before) = text.get(..cut) else {
        return Ok(false);
    };
    // the end of a text reads as a blank, which would turn a `:` or a `-` in front of the cut into another token
    let before = format!("{before}x");
    let mut tokens = Tokens::new(before.as_bytes())?;
    let mut past = Past::default();
    loop {
        match tokens.next_token() {
            Ok(Some(token)) if token.kind != TokenKind::StreamEnd && token.start.index < cut => {
                if past.count(token, end) >= Some(wanted) && token.kind == TokenKind::Other {
                    return Ok(true);
                }
            }
            // a key that needs its `:` is held back for ever, and was read all the same
            Err(fault) => {
                let held =
                    fault.problem == NO_COLON && fault.start.is_some_and(|mark| mark.index < cut);
                return Ok(held && past.0 >= wanted.checked_sub(1));
            }
            Ok(_) => return Ok(false),
        }
    }
}
