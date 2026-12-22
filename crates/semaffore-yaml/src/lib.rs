//! A safe pull parser over `libyaml-rs`, the libyaml port of the YAML organisation. The library has the C API of libyaml,
//! so it can only be called with `unsafe`; this crate holds every such call of the workspace and gives out owned values
//! only. No pointer of the library leaves it.

mod parser;

pub use parser::{Parser, Tokens};

/// What a scanner token is, as far as a reader that counts tokens needs it.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum TokenKind {
    /// The end of a block collection: the scanner makes it up from the indentation.
    BlockEnd,
    /// The end of the stream.
    StreamEnd,
    /// Every other token.
    Other,
}

/// One scanner token.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct Token {
    /// What it is.
    pub kind: TokenKind,
    /// Where it starts.
    pub start: Mark,
}

/// The scanner could not read a token.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct TokenFault {
    /// The problem as the library words it (a fixed text, no value of the document).
    pub problem: &'static str,
    /// Where the token that could not be read starts; `None` when the fault is not one of the scanner.
    pub start: Option<Mark>,
}

/// A position in the input. All three count from 0; `index` counts the bytes behind a byte order mark, `column` the
/// characters of the line.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub struct Mark {
    /// The byte position.
    pub index: usize,
    /// The line.
    pub line: usize,
    /// The column.
    pub column: usize,
}

/// How a scalar is written.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum ScalarStyle {
    /// Without quotes.
    Plain,
    /// `'...'`
    SingleQuoted,
    /// `"..."`
    DoubleQuoted,
    /// `|`
    Literal,
    /// `>`
    Folded,
}

/// How a sequence or a mapping is written.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum CollectionStyle {
    /// By indentation.
    Block,
    /// With brackets or braces.
    Flow,
}

/// One event of a YAML stream.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum Event {
    /// The first event.
    StreamStart,
    /// The last event.
    StreamEnd,
    /// The start of a document.
    DocumentStart {
        /// The major and minor number of its `%YAML` directive, if it has one.
        version: Option<(i32, i32)>,
    },
    /// The end of a document.
    DocumentEnd,
    /// `*anchor`
    Alias {
        /// The name of the anchor.
        anchor: String,
    },
    /// A scalar.
    Scalar {
        /// `&anchor`
        anchor: Option<String>,
        /// The tag, with its handle resolved.
        tag: Option<String>,
        /// The text, unescaped and folded.
        value: String,
        /// How it is written.
        style: ScalarStyle,
    },
    /// The start of a sequence.
    SequenceStart {
        /// `&anchor`
        anchor: Option<String>,
        /// The tag, with its handle resolved.
        tag: Option<String>,
        /// How it is written.
        style: CollectionStyle,
    },
    /// The end of a sequence.
    SequenceEnd,
    /// The start of a mapping.
    MappingStart {
        /// `&anchor`
        anchor: Option<String>,
        /// The tag, with its handle resolved.
        tag: Option<String>,
        /// How it is written.
        style: CollectionStyle,
    },
    /// The end of a mapping.
    MappingEnd,
}

/// An event and where it is.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Marked {
    /// The event.
    pub event: Event,
    /// Its first position.
    pub start: Mark,
    /// The position behind it.
    pub end: Mark,
}

/// Why the parser stops.
#[derive(Debug, Clone, Copy, PartialEq, Eq, thiserror::Error)]
pub enum Error {
    /// The input is not YAML.
    #[error("{problem}")]
    Syntax {
        /// The problem as the library words it: a fixed text, without any part of the input.
        problem: &'static str,
        /// Where it was found; the library has no position for a fault of the encoding.
        mark: Option<Mark>,
    },
    /// The library could not allocate.
    #[error("out of memory")]
    Memory,
    /// A tag or an anchor whose bytes are not UTF-8.
    #[error("invalid UTF-8 in a YAML event")]
    NotUtf8 {
        /// The start of the event.
        mark: Mark,
    },
}
