//! The parser events of a YAML text, from a port of libyaml (`libyaml-safer`), the parser `yaml.v3` is a port of. The two
//! depth limits `yaml.v3` added on top of libyaml are checked here as the events arrive: the library scans only as far
//! ahead as a simple key can reach (1,024 characters), so a text that nests too deep is left early.

use std::collections::BTreeMap;

pub(super) use libyaml_safer::ScalarStyle;
use libyaml_safer::{EventData, MappingStyle, Mark, Parser, SequenceStyle};

/// `max_flow_level` and `max_indents` of `yaml.v3`.
const MAX_LEVEL: usize = 10_000;

/// libyaml reads the escape `\/` in a double quoted string, `yaml.v3` refuses it.
const UNKNOWN_ESCAPE: &str = "found unknown escape character";

/// Whether the source of a double quoted scalar, which the parser accepted, holds the escape `\/`. Splitting at each
/// pair of backslashes leaves a backslash only where it starts an escape.
fn has_slash_escape(source: &str) -> bool {
    source.split(r"\\").any(|part| part.contains(r"\/"))
}

/// One event. An anchor is a number, `0` for none; an alias carries the number of the latest anchor of its name.
pub(super) enum Event {
    Scalar(String, ScalarStyle, usize, Option<String>),
    Alias(usize),
    SequenceStart(usize, Option<String>),
    SequenceEnd,
    MappingStart(usize, Option<String>),
    MappingEnd,
    DocumentStart,
    DocumentEnd,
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

/// The open collections, `true` for a flow one.
#[derive(Default)]
struct Levels {
    open: Vec<bool>,
    flow: usize,
    block: usize,
}

impl Levels {
    fn open(&mut self, flow: bool) -> Result<(), Fault> {
        self.open.push(flow);
        let level = if flow {
            &mut self.flow
        } else {
            &mut self.block
        };
        *level = level.saturating_add(1);
        if *level > MAX_LEVEL {
            return Err(Fault::TooDeep);
        }
        Ok(())
    }

    fn close(&mut self) {
        match self.open.pop() {
            Some(true) => self.flow = self.flow.saturating_sub(1),
            Some(false) => self.block = self.block.saturating_sub(1),
            None => {}
        }
    }
}

/// The line and column of a mark, both from 1.
fn place(mark: Mark) -> (usize, usize) {
    let count = |n: u64| usize::try_from(n).unwrap_or(usize::MAX).saturating_add(1);
    (count(mark.line), count(mark.column))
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
        let mut input = self.text.as_bytes();
        // the marks of the parser count bytes from behind a byte order mark
        let marked = self.text.strip_prefix('\u{feff}').unwrap_or(self.text);
        let mut parser = Parser::new();
        parser.set_input_string(&mut input);
        let mut anchors = Anchors::default();
        let mut levels = Levels::default();
        loop {
            let parsed = parser
                .parse()
                .map_err(|error| Fault::Syntax(error.problem(), error.problem_mark().map(place)))?;
            let at = place(parsed.start_mark);
            // a `key: value` pair in a flow sequence is a mapping without a `{`: it takes no flow level
            let pair = parsed.start_mark.index == parsed.end_mark.index;
            let event = match parsed.data {
                EventData::StreamStart { .. } => Event::StreamStart,
                EventData::StreamEnd => Event::StreamEnd,
                EventData::DocumentStart { .. } => Event::DocumentStart,
                EventData::DocumentEnd { .. } => Event::DocumentEnd,
                EventData::Alias { anchor } => {
                    Event::Alias(anchors.ids.get(&anchor).copied().unwrap_or(0))
                }
                EventData::Scalar {
                    anchor,
                    tag,
                    value,
                    style,
                    ..
                } => {
                    let byte = |mark: Mark| usize::try_from(mark.index).unwrap_or(usize::MAX);
                    let span = byte(parsed.start_mark)..byte(parsed.end_mark);
                    if style == ScalarStyle::DoubleQuoted
                        && marked.get(span).is_some_and(has_slash_escape)
                    {
                        return Err(Fault::Syntax(UNKNOWN_ESCAPE, Some(at)).into());
                    }
                    Event::Scalar(value, style, anchors.define(anchor), tag)
                }
                EventData::SequenceStart {
                    anchor, tag, style, ..
                } => {
                    levels.open(style == SequenceStyle::Flow)?;
                    Event::SequenceStart(anchors.define(anchor), tag)
                }
                EventData::MappingStart {
                    anchor, tag, style, ..
                } => {
                    levels.open(style == MappingStyle::Flow && !pair)?;
                    Event::MappingStart(anchors.define(anchor), tag)
                }
                EventData::SequenceEnd => {
                    levels.close();
                    Event::SequenceEnd
                }
                EventData::MappingEnd => {
                    levels.close();
                    Event::MappingEnd
                }
            };
            let end = matches!(event, Event::StreamEnd);
            if !take(event, at)? || end {
                return Ok(());
            }
        }
    }
}
