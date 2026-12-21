//! A bound on flow nesting that is checked before any YAML parser runs: the parsers here take quadratic time on deep
//! unclosed `[` and `{`, while the parser of yaml.v3 stops at its depth limit.

use crate::error::ConfigError;

/// The deepest flow nesting the parser of yaml.v3 reads (`max_flow_level`).
const MAX_FLOW_DEPTH: usize = 10_000;

impl ConfigError {
    /// Refuse a text whose flow collections nest deeper than yaml.v3 reads them. Linear in the text. It may count too
    /// little (the parser then judges the text), never a bracket of a quoted or block scalar, a comment or a plain scalar
    /// outside a flow collection.
    ///
    /// # Errors
    /// [`ConfigError::Yaml`], as the parsers refuse a text that nests too deep.
    pub(crate) fn check_flow_depth(text: &str) -> Result<(), Self> {
        let openers = text.bytes().filter(|b| matches!(b, b'[' | b'{')).count();
        if openers <= MAX_FLOW_DEPTH || !Scan::default().too_deep(text) {
            return Ok(());
        }
        let error: serde_norway::Error = serde::de::Error::custom("recursion limit exceeded");
        Err(error.into())
    }
}

/// What the scan carries from one line to the next.
#[derive(Default)]
struct Scan {
    depth: usize,
    /// The quote of an open quoted scalar.
    quote: Option<u8>,
    /// Inside a flow collection: a quote here starts a quoted scalar (in a plain scalar it is text).
    token_start: bool,
    /// Lines indented more than this continue a block or plain scalar (`-1`: every line).
    scalar_above: Option<isize>,
    /// The indent of a key or `-` whose value is on a later line.
    pending: Option<isize>,
}

/// The state of one line outside flow collections.
struct Line {
    /// A node may start here.
    node_start: bool,
    /// The indent the value of this line belongs to.
    owner: isize,
}

impl Scan {
    fn too_deep(mut self, text: &str) -> bool {
        text.trim_start_matches('\u{feff}')
            .split(['\n', '\r'])
            .any(|line| self.line(line.as_bytes()))
    }

    /// Read one line; `true` once the depth is over the bound.
    fn line(&mut self, bytes: &[u8]) -> bool {
        let indent = bytes.iter().take_while(|b| **b == b' ').count();
        let outside = self.depth == 0 && self.quote.is_none();
        if outside {
            let blank = bytes.iter().all(|b| matches!(b, b' ' | b'\t'));
            let column = isize::try_from(indent).unwrap_or(isize::MAX);
            if let Some(above) = self.scalar_above {
                if blank || column > above {
                    return false;
                }
                self.scalar_above = None;
            }
            if blank || bytes.first() == Some(&b'%') {
                return false;
            }
        }
        let mut line = Line {
            node_start: outside,
            owner: self.pending.unwrap_or(-1),
        };
        let mut at = indent;
        while let Some(&byte) = bytes.get(at) {
            let spaced = at
                .checked_sub(1)
                .and_then(|before| bytes.get(before))
                .is_none_or(|b| matches!(b, b' ' | b'\t'));
            let next_blank = bytes
                .get(at.saturating_add(1))
                .is_none_or(|b| matches!(b, b' ' | b'\t'));
            if let Some(quote) = self.quote {
                if byte == b'\\' && quote == b'"' {
                    at = at.saturating_add(1);
                } else if byte == quote {
                    if quote == b'\'' && bytes.get(at.saturating_add(1)) == Some(&b'\'') {
                        at = at.saturating_add(1);
                    } else {
                        self.quote = None;
                        self.token_start = false;
                    }
                }
            } else if byte == b'#' && spaced {
                break;
            } else if matches!(byte, b' ' | b'\t') {
            } else if self.depth > 0 {
                self.flow(byte, next_blank, &mut at, bytes);
                if self.depth > MAX_FLOW_DEPTH {
                    return true;
                }
            } else if !self.block(&mut line, bytes, &mut at, next_blank) {
                break;
            }
            at = at.saturating_add(1);
        }
        if self.depth == 0 && self.quote.is_none() && line.node_start {
            self.pending = Some(line.owner);
        }
        false
    }

    /// One character inside a flow collection.
    fn flow(&mut self, byte: u8, next_blank: bool, at: &mut usize, bytes: &[u8]) {
        match byte {
            b'[' | b'{' => {
                self.depth = self.depth.saturating_add(1);
                self.token_start = true;
            }
            b']' | b'}' => {
                self.depth = self.depth.saturating_sub(1);
                self.token_start = false;
            }
            b',' => self.token_start = true,
            b'?' if next_blank => self.token_start = true,
            // `"a":[` as JSON writes it, or `a: `
            b':' if next_blank
                || at
                    .checked_sub(1)
                    .and_then(|before| bytes.get(before))
                    .is_some_and(|b| matches!(b, b'"' | b'\'' | b']' | b'}')) =>
            {
                self.token_start = true;
            }
            b'"' | b'\'' if self.token_start => self.quote = Some(byte),
            b'&' | b'!' if self.token_start => *at = word_end(bytes, *at),
            _ => self.token_start = false,
        }
    }

    /// One token outside flow collections; `false` when the rest of the line holds nothing to count.
    fn block(&mut self, line: &mut Line, bytes: &[u8], at: &mut usize, next_blank: bool) -> bool {
        let Some(&byte) = bytes.get(*at) else {
            return false;
        };
        let column = isize::try_from(*at).unwrap_or(isize::MAX);
        if !line.node_start {
            // after a quoted scalar or a flow collection: only `: ` leads to another node
            line.node_start = byte == b':';
            return true;
        }
        match byte {
            b'-' if next_blank => line.owner = column,
            b'?' | b':' if next_blank => {}
            b'-' if bytes.get(*at..at.saturating_add(3)) == Some(b"---".as_slice()) => {
                *at = at.saturating_add(2);
                line.owner = -1;
                self.pending = None;
            }
            b'[' | b'{' => {
                self.depth = 1;
                self.token_start = true;
                line.node_start = false;
            }
            b'"' | b'\'' => {
                self.quote = Some(byte);
                line.node_start = false;
                if key_follows(bytes, *at) {
                    line.owner = column;
                }
            }
            b'&' | b'!' | b'*' => *at = word_end(bytes, *at),
            b'|' | b'>' => {
                self.scalar_above = Some(line.owner);
                self.pending = None;
                line.node_start = false;
                return false;
            }
            _ => {
                if let Some(colon) = plain_end(bytes, *at) {
                    line.owner = column;
                    *at = colon;
                } else {
                    self.scalar_above = Some(line.owner);
                    self.pending = None;
                    line.node_start = false;
                    return false;
                }
            }
        }
        true
    }
}

/// The last byte of the anchor, alias or tag that starts at `at`.
fn word_end(bytes: &[u8], at: usize) -> usize {
    let length = bytes
        .iter()
        .skip(at)
        .take_while(|b| !matches!(b, b' ' | b'\t' | b'[' | b'{' | b']' | b'}' | b','))
        .count();
    at.saturating_add(length.saturating_sub(1))
}

/// The `: ` that makes the plain scalar at `at` a key, unless a comment or the end of the line comes first.
fn plain_end(bytes: &[u8], at: usize) -> Option<usize> {
    let mut before = b'x';
    for (index, &byte) in bytes.iter().enumerate().skip(at) {
        if byte == b'#' && matches!(before, b' ' | b'\t') {
            return None;
        }
        if byte == b':'
            && bytes
                .get(index.saturating_add(1))
                .is_none_or(|b| matches!(b, b' ' | b'\t'))
        {
            return Some(index);
        }
        before = byte;
    }
    None
}

/// Whether the quoted scalar that opens at `at` is closed on this line and followed by `:`.
fn key_follows(bytes: &[u8], at: usize) -> bool {
    let quote = bytes.get(at);
    let mut rest = bytes.iter().skip(at.saturating_add(1));
    while let Some(byte) = rest.next() {
        if *byte == b'\\' && quote == Some(&b'"') {
            rest.next();
        } else if Some(byte) == quote {
            return rest.find(|b| !matches!(b, b' ' | b'\t')) == Some(&b':');
        }
    }
    false
}
