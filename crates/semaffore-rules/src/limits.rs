//! Limits of a query (port of `rules/parser/limits.go`).

use thiserror::Error;

/// Longest query in bytes.
pub const MAX_QUERY_BYTES: usize = 8 << 20;
/// Deepest nesting of parentheses and list brackets.
pub const MAX_NESTING_DEPTH: usize = 200;
/// Most names in an attribute path.
pub const MAX_PATH_DEPTH: usize = 32;
/// Most elements of all the lists of a query.
pub const MAX_LIST_ELEMENTS: usize = 500_000;
/// Most tokens outside lists.
pub const MAX_TOKENS: usize = 100_000;
/// Longest segment name.
pub const MAX_SEGMENT_NAME_LEN: usize = 64;
/// Most `segment()` terms in a query.
pub const MAX_SEGMENT_TERMS: usize = 32;

/// The limit a query exceeded.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Limit {
    /// Length in bytes.
    Bytes,
    /// Nesting depth.
    Nesting,
    /// Attribute path depth.
    Path,
    /// Number of list elements.
    Elements,
    /// Number of tokens.
    Tokens,
    /// What a compiled JSON Logic document keeps.
    Weight,
}

impl Limit {
    /// The name used in the error text.
    #[must_use]
    pub const fn name(self) -> &'static str {
        match self {
            Self::Bytes => "length in bytes",
            Self::Nesting => "nesting depth",
            Self::Path => "attribute path depth",
            Self::Elements => "number of list elements",
            Self::Tokens => "number of tokens",
            Self::Weight => "compiled size",
        }
    }
}

/// A query exceeds a limit.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Error)]
#[error("query exceeds a limit: the {name} is {value}, the limit is {max}", name = .limit.name())]
pub struct LimitError {
    /// Which limit.
    pub limit: Limit,
    /// The value found (at the point the limit was crossed).
    pub value: usize,
    /// The limit.
    pub max: usize,
}
