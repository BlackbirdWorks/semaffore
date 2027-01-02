//! The parser: a hand written recursive descent over the grammar of `rules/parser/JsonQuery.g4`.
//!
//! Whitespace between tokens is required where the grammar has `SP` (around operators and `and`/`or`); an `SP` is a
//! space and the line breaks after it, and a line break anywhere else is a syntax error.
//! Keywords are lower case or upper case, never mixed.

use std::ops::Range;
use std::sync::OnceLock;

use thiserror::Error;

use crate::ast::{CompareOp, Link, Literal, Needle, Node, Path, Query, SegmentTerm};
use crate::limits::{
    Limit, LimitError, MAX_LIST_ELEMENTS, MAX_NESTING_DEPTH, MAX_PATH_DEPTH, MAX_QUERY_BYTES,
    MAX_SEGMENT_NAME_LEN, MAX_SEGMENT_TERMS, MAX_TOKENS,
};
use semver::Version;

/// The elements of a list literal as they are read, by kind.
#[derive(Default)]
struct Elements {
    ints: Vec<i64>,
    floats: Vec<f64>,
    strs: Vec<String>,
}

impl Elements {
    /// The literal of a list of one kind; `None` for a mixed one.
    fn into_literal(self) -> Option<Literal> {
        let Self { ints, floats, strs } = self;
        match (ints.is_empty(), floats.is_empty(), strs.is_empty()) {
            (false, true, true) => Some(Literal::Ints(ints.into())),
            (true, false, true) => Some(Literal::Floats(floats.into())),
            (true, true, false) => Some(Literal::Strs(strs.into())),
            _ => None,
        }
    }
}

/// A query that cannot be parsed.
#[derive(Debug, Clone, PartialEq, Eq, Error)]
#[non_exhaustive]
pub enum ParseError {
    /// The query is empty.
    #[error("invalid rule: the query is empty")]
    Empty,
    /// The text does not follow the grammar.
    #[error("invalid rule at offset {offset}: {message}")]
    Syntax {
        /// Byte offset in the normalised text.
        offset: usize,
        /// What is wrong.
        message: &'static str,
    },
    /// A number literal that does not fit.
    #[error("invalid rule at offset {offset}: number literal out of range")]
    Number {
        /// Byte offset.
        offset: usize,
    },
    /// A `segment()` term that is not valid.
    #[error("invalid segment() term at offset {offset}: {message}")]
    Segment {
        /// Byte offset.
        offset: usize,
        /// What is wrong.
        message: &'static str,
    },
    /// A limit.
    #[error(transparent)]
    Limit(#[from] LimitError),
    /// A JSON Logic document that is not valid.
    #[error(transparent)]
    JsonLogic(#[from] crate::jsonlogic::JsonLogicError),
}

impl Query {
    /// Parse the query of a flag rule as semaphore's flag loader does: a rules-format text is first joined on one
    /// line ([`str_trim`](crate::str_trim)), a JSON Logic document is read as written. Use [`Query::parse`] for text
    /// that reaches the parser as it is.
    ///
    /// # Errors
    /// [`ParseError`] as for [`Query::parse`].
    ///
    /// # Examples
    ///
    /// ```
    /// use semaffore_rules::{EvalContext, Query};
    /// use serde_json::Map;
    ///
    /// let query = Query::parse_rule("key eq\n  \"user-1\"")?;
    /// let attrs = Map::new();
    /// assert!(query.matches(&EvalContext::new(&attrs, "user-1", false))?);
    /// # Ok::<(), Box<dyn std::error::Error>>(())
    /// ```
    pub fn parse_rule(text: &str) -> Result<Self, ParseError> {
        if crate::jsonlogic::is_json_logic(text) {
            return Self::parse_json_logic(text);
        }
        read_rule(&crate::trim::str_trim(text)).map(|read| read.query)
    }

    fn parse_json_logic(text: &str) -> Result<Self, ParseError> {
        let (compiled, terms) = crate::jsonlogic::JsonLogic::compile(text)?;
        Ok(Self {
            root: Node::JsonLogic(Box::new(compiled)),
            terms,
        })
    }

    /// Parse a query.
    ///
    /// # Errors
    /// [`ParseError`] for text that does not follow the grammar or exceeds a limit.
    ///
    /// # Examples
    ///
    /// ```
    /// use semaffore_rules::{EvalContext, Query};
    /// use serde_json::{Map, json};
    ///
    /// let query = Query::parse(r#"tier in ["pro", "enterprise"]"#)?;
    /// let mut attrs = Map::new();
    /// attrs.insert("tier".to_owned(), json!("pro"));
    /// assert!(query.matches(&EvalContext::new(&attrs, "user-1", false))?);
    /// # Ok::<(), Box<dyn std::error::Error>>(())
    /// ```
    pub fn parse(text: &str) -> Result<Self, ParseError> {
        if crate::jsonlogic::is_json_logic(text) {
            return Self::parse_json_logic(text);
        }
        read_rule(text).map(|read| read.query)
    }
}

/// The strings of a rule, which are stepped over, and its words, each with the parenthesis that may call it.
const CALLS: &str = r#""(?:\\(?s:.)|[^"\\])*"?|([A-Za-z0-9_:.\-]+)(?:[ \t\r\n]*(\())?"#;

static CALLS_RE: OnceLock<Option<regex_lite::Regex>> = OnceLock::new();

/// Whether a rules-format text calls `segment(`, outside its strings, whether or not the rule or the call is valid
/// (semaphore `parser.HasSegmentCall`).
///
/// # Examples
///
/// ```
/// use semaffore_rules::has_segment_call;
///
/// assert!(has_segment_call(r#"a eqq 1 and key in segment("s")"#));
/// assert!(!has_segment_call(r#"segment eq "in segment(x)""#));
/// ```
#[must_use]
pub fn has_segment_call(rule: &str) -> bool {
    if !rule.contains("segment") {
        return false;
    }
    // the pattern is a constant that compiles; a rule that it could not read would be judged as one with a call
    CALLS_RE
        .get_or_init(|| regex_lite::Regex::new(CALLS).ok())
        .as_ref()
        .is_none_or(|calls| {
            calls.captures_iter(rule).any(|found| {
                found.get(2).is_some()
                    && found.get(1).is_some_and(|word| word.as_str() == "segment")
            })
        })
}

/// A rule as the parser read it.
pub(crate) struct ReadRule {
    /// The text the parser read: the line ends and the blanks are normalised.
    pub(crate) text: String,
    pub(crate) query: Query,
    /// Where each of the terms of the query is in `text`, from the attribute to the closing parenthesis.
    pub(crate) spans: Vec<Range<usize>>,
}

/// Read a rules-format text as it is.
pub(crate) fn read_rule(text: &str) -> Result<ReadRule, ParseError> {
    if text.len() > MAX_QUERY_BYTES {
        return Err(LimitError {
            limit: Limit::Bytes,
            value: text.len(),
            max: MAX_QUERY_BYTES,
        }
        .into());
    }
    let normal = normalize(text);
    if normal.is_empty() {
        return Err(ParseError::Empty);
    }
    let mut parser = Parser {
        src: &normal,
        pos: 0,
        depth: 0,
        tokens: 0,
        elements: 0,
        terms: Vec::new(),
        spans: Vec::new(),
    };
    let root = parser.query()?;
    if parser.pos != normal.len() {
        return Err(parser.syntax("unexpected input"));
    }
    let (mut terms, spans) = (parser.terms, parser.spans);
    // a parsed query is kept as long as its flags: no vector in it keeps the room of its growth
    terms.shrink_to_fit();
    Ok(ReadRule {
        query: Query { root, terms },
        spans,
        text: normal,
    })
}

/// Line breaks become `\n` and stay, runs of spaces and tabs outside strings become one space, the ends are trimmed.
fn normalize(text: &str) -> String {
    let text = text.replace("\r\n", "\n").replace('\r', "\n");
    let mut out = String::with_capacity(text.len());
    let (mut in_string, mut escape, mut last_space) = (false, false, false);
    for c in text.chars() {
        if in_string {
            out.push(c);
            if escape {
                escape = false;
            } else if c == '\\' {
                escape = true;
            } else if c == '"' {
                in_string = false;
            }
            last_space = false;
        } else if c == '"' {
            in_string = true;
            out.push(c);
            last_space = false;
        } else if c == ' ' || c == '\t' {
            if !last_space {
                out.push(' ');
                last_space = true;
            }
        } else {
            // a line break stays: the grammar lets one follow a blank and nothing else (`SP : ' ' NEWLINE*`)
            last_space = false;
            out.push(c);
        }
    }
    out.trim().to_owned()
}

struct Parser<'a> {
    src: &'a str,
    pos: usize,
    depth: usize,
    tokens: usize,
    elements: usize,
    terms: Vec<SegmentTerm>,
    spans: Vec<Range<usize>>,
}

impl Parser<'_> {
    const fn syntax(&self, message: &'static str) -> ParseError {
        ParseError::Syntax {
            offset: self.pos,
            message,
        }
    }

    fn rest(&self) -> &str {
        self.src.get(self.pos..).unwrap_or("")
    }

    fn peek(&self) -> Option<char> {
        self.rest().chars().next()
    }

    fn advance(&mut self, bytes: usize) {
        self.pos = self.pos.saturating_add(bytes).min(self.src.len());
    }

    fn token(&mut self) -> Result<(), ParseError> {
        self.tokens = self.tokens.saturating_add(1);
        if self.tokens > MAX_TOKENS {
            return Err(LimitError {
                limit: Limit::Tokens,
                value: self.tokens,
                max: MAX_TOKENS,
            }
            .into());
        }
        Ok(())
    }

    /// Skip one `SP` of the grammar, a space and the line breaks after it; true when there was one. A line break
    /// that does not follow a space is not skipped, and the parser refuses it.
    fn blanks(&mut self) -> bool {
        if !self.eat(' ') {
            return false;
        }
        while self.eat('\n') {}
        true
    }

    /// Skip blanks and count them as the one token they are in semaphore's lexer.
    fn sp(&mut self) -> Result<bool, ParseError> {
        let had = self.blanks();
        if had {
            self.token()?;
        }
        Ok(had)
    }

    fn eat(&mut self, c: char) -> bool {
        if self.peek() == Some(c) {
            self.advance(c.len_utf8());
            true
        } else {
            false
        }
    }

    fn word(&self) -> &str {
        let rest = self.rest();
        let end = rest
            .find(|c: char| !(c.is_ascii_alphanumeric() || c == '_' || c == '-' || c == ':'))
            .unwrap_or(rest.len());
        rest.get(..end).unwrap_or("")
    }

    fn query(&mut self) -> Result<Node, ParseError> {
        let first = self.primary()?;
        let mut rest = Vec::new();
        loop {
            let save = self.pos;
            if !self.blanks() {
                break;
            }
            let or = match self.word() {
                "and" => false,
                "or" => true,
                _ => {
                    self.pos = save;
                    break;
                }
            };
            self.token()?;
            self.token()?;
            self.advance(if or { 2 } else { 3 });
            if !self.blanks() {
                return Err(self.syntax("a space is required after and/or"));
            }
            self.token()?;
            let operand = self.primary()?;
            rest.push(Link { or, operand });
        }
        if rest.is_empty() {
            return Ok(first);
        }
        rest.shrink_to_fit();
        Ok(Node::Logical {
            first: Box::new(first),
            rest,
        })
    }

    fn primary(&mut self) -> Result<Node, ParseError> {
        let mut not = false;
        if matches!(self.word(), "not" | "NOT") {
            let save = self.pos;
            self.token()?;
            self.advance(3);
            self.sp()?;
            if self.peek() == Some('(') {
                not = true;
            } else {
                self.pos = save;
                return Err(self.syntax("not must be followed by a parenthesis"));
            }
        }
        if self.peek() == Some('(') {
            self.advance(1);
            self.token()?;
            self.depth = self.depth.saturating_add(1);
            if self.depth > MAX_NESTING_DEPTH {
                return Err(LimitError {
                    limit: Limit::Nesting,
                    value: self.depth,
                    max: MAX_NESTING_DEPTH,
                }
                .into());
            }
            self.sp()?;
            let inner = self.query()?;
            self.sp()?;
            if !self.eat(')') {
                return Err(self.syntax("missing closing parenthesis"));
            }
            self.token()?;
            self.depth = self.depth.saturating_sub(1);
            return Ok(Node::Paren {
                not,
                inner: Box::new(inner),
            });
        }
        self.comparison()
    }

    fn path(&mut self) -> Result<Path, ParseError> {
        let mut path = Vec::new();
        loop {
            let name = self.word().to_owned();
            if !name.chars().next().is_some_and(|c| c.is_ascii_alphabetic()) || is_keyword(&name) {
                return Err(self.syntax("an attribute name is expected"));
            }
            self.advance(name.len());
            self.token()?;
            path.push(name);
            if path.len() > MAX_PATH_DEPTH {
                return Err(LimitError {
                    limit: Limit::Path,
                    value: path.len(),
                    max: MAX_PATH_DEPTH,
                }
                .into());
            }
            if self.eat('.') {
                self.token()?;
            } else {
                path.shrink_to_fit();
                return Ok(path);
            }
        }
    }

    fn comparison(&mut self) -> Result<Node, ParseError> {
        let from = self.pos;
        let path = self.path()?;
        if !self.sp()? {
            return Err(self.syntax("a space is required after the attribute"));
        }
        let op_text: String = self
            .rest()
            .chars()
            .take_while(|c| c.is_ascii_alphabetic() || matches!(c, '=' | '!' | '<' | '>'))
            .collect();
        self.token()?;
        if op_text == "pr" {
            self.advance(2);
            return Ok(Node::Present(path));
        }
        let op = match op_text.as_str() {
            "eq" | "EQ" | "==" => CompareOp::Eq,
            "ne" | "NE" | "!=" => CompareOp::Ne,
            "gt" | "GT" | ">" => CompareOp::Gt,
            "lt" | "LT" | "<" => CompareOp::Lt,
            "ge" | "GE" | ">=" => CompareOp::Ge,
            "le" | "LE" | "<=" => CompareOp::Le,
            "co" | "CO" => CompareOp::Co,
            "sw" | "SW" => CompareOp::Sw,
            "ew" | "EW" => CompareOp::Ew,
            "in" | "IN" => CompareOp::In,
            _ => return Err(self.syntax("an operator is expected")),
        };
        self.advance(op_text.len());
        if !self.sp()? {
            return Err(self.syntax("a space is required after the operator"));
        }
        if op == CompareOp::In && self.word() == "segment" {
            let term = self.segment(path)?;
            self.spans.push(from..self.pos);
            return Ok(term);
        }
        let mut value = self.value()?;
        if op == CompareOp::Co
            && let Literal::Str(text) = &value
        {
            value = Literal::Contains(Needle::from(text.as_ref()));
        }
        Ok(Node::Compare { path, op, value })
    }

    fn segment(&mut self, path: Path) -> Result<Node, ParseError> {
        let start = self.pos;
        let seg_err = |message| ParseError::Segment {
            offset: start,
            message,
        };
        self.advance("segment".len());
        self.blanks();
        if !self.eat('(') {
            return Err(seg_err("segment() needs a parenthesis"));
        }
        self.blanks();
        let name = self.string()?;
        self.blanks();
        if !self.eat(')') {
            return Err(seg_err("segment() needs a closing parenthesis"));
        }
        let valid = !name.is_empty()
            && name.len() <= MAX_SEGMENT_NAME_LEN
            && name
                .bytes()
                .all(|c| c.is_ascii_lowercase() || c.is_ascii_digit() || c == b'_' || c == b'-');
        if !valid {
            return Err(seg_err(
                "the segment name must be 1 to 64 characters of a-z, 0-9, _ and -",
            ));
        }
        if self.terms.len() >= MAX_SEGMENT_TERMS {
            return Err(seg_err("too many segment() terms in the rule"));
        }
        self.terms.push(SegmentTerm { path, name });
        self.token()?;
        Ok(Node::Segment(self.terms.len().saturating_sub(1)))
    }

    /// A string literal; returns the text between the quotes, escapes as written.
    fn string(&mut self) -> Result<String, ParseError> {
        if !self.eat('"') {
            return Err(self.syntax("a string is expected"));
        }
        let begin = self.pos;
        loop {
            match self.peek() {
                None => return Err(self.syntax("unterminated string")),
                Some('"') => break,
                Some('\\') => {
                    self.advance(1);
                    match self.peek() {
                        Some('"' | '\\' | '/' | 'b' | 'f' | 'n' | 'r' | 't') => self.advance(1),
                        Some('u') => {
                            self.advance(1);
                            let hex = self
                                .rest()
                                .as_bytes()
                                .get(..4)
                                .is_some_and(|b| b.iter().all(u8::is_ascii_hexdigit));
                            if !hex {
                                return Err(self.syntax("invalid unicode escape"));
                            }
                            self.advance(4);
                        }
                        _ => return Err(self.syntax("invalid escape")),
                    }
                }
                Some(c) => self.advance(c.len_utf8()),
            }
        }
        let text = self.src.get(begin..self.pos).unwrap_or("").to_owned();
        self.advance(1);
        Ok(text)
    }

    fn value(&mut self) -> Result<Literal, ParseError> {
        self.token()?;
        match self.peek() {
            Some('"') => {
                let text = self.string()?;
                Ok(Literal::Str(crate::fold::lower(&text).into_boxed_str()))
            }
            Some('[') => self.list(),
            _ => {
                let raw: String = self
                    .rest()
                    .chars()
                    .take_while(|c| !matches!(c, ' ' | '\n' | ')' | ','))
                    .collect();
                let offset = self.pos;
                let literal = classify(&raw, offset)?;
                if raw.starts_with('-') && matches!(literal, Literal::Int(_)) {
                    self.token()?;
                }
                self.advance(raw.len());
                Ok(literal)
            }
        }
    }

    fn list(&mut self) -> Result<Literal, ParseError> {
        self.advance(1);
        self.token()?;
        self.depth = self.depth.saturating_add(1);
        if self.depth > MAX_NESTING_DEPTH {
            return Err(LimitError {
                limit: Limit::Nesting,
                value: self.depth,
                max: MAX_NESTING_DEPTH,
            }
            .into());
        }
        let mut found = Elements::default();
        loop {
            self.elements = self.elements.saturating_add(1);
            if self.elements > MAX_LIST_ELEMENTS {
                return Err(LimitError {
                    limit: Limit::Elements,
                    value: self.elements,
                    max: MAX_LIST_ELEMENTS,
                }
                .into());
            }
            self.element(&mut found)?;
            if self.eat(',') {
                while self.eat(' ') {}
                continue;
            }
            if self.eat(']') {
                break;
            }
            return Err(self.syntax("a comma or a closing bracket is expected"));
        }
        self.depth = self.depth.saturating_sub(1);
        found
            .into_literal()
            .ok_or_else(|| self.syntax("a list holds one kind of element"))
    }

    /// One element of a list: a text, an integer written as one, or a decimal.
    fn element(&mut self, found: &mut Elements) -> Result<(), ParseError> {
        if self.peek() == Some('"') {
            found.strs.push(self.string()?);
            return Ok(());
        }
        let raw: String = self
            .rest()
            .chars()
            .take_while(|c| !matches!(c, ' ' | '\n' | ']' | ','))
            .collect();
        let offset = self.pos;
        match classify(&raw, offset)? {
            Literal::Int(n) if !raw.starts_with('-') && !raw.contains(['e', 'E']) => {
                found.ints.push(n);
            }
            Literal::Float(f) => found.floats.push(f),
            Literal::Int(_)
            | Literal::Bool(_)
            | Literal::Null
            | Literal::Str(_)
            | Literal::Contains(_)
            | Literal::Version(_)
            | Literal::Ints(_)
            | Literal::Floats(_)
            | Literal::Strs(_) => {
                return Err(self.syntax("a list holds integers, decimals or strings"));
            }
        }
        self.advance(raw.len());
        Ok(())
    }
}

/// The words the lexer of semaphore turns into tokens of their own, so that no attribute can have their name: the
/// grammar lists them before `ATTRNAME`, each in lower case or in upper case, never mixed (`In` is an attribute).
fn is_keyword(word: &str) -> bool {
    matches!(
        word,
        "not"
            | "NOT"
            | "and"
            | "or"
            | "true"
            | "false"
            | "null"
            | "pr"
            | "in"
            | "IN"
            | "eq"
            | "EQ"
            | "ne"
            | "NE"
            | "gt"
            | "GT"
            | "lt"
            | "LT"
            | "ge"
            | "GE"
            | "le"
            | "LE"
            | "co"
            | "CO"
            | "sw"
            | "SW"
            | "ew"
            | "EW"
    )
}

/// Length of `0 | [1-9][0-9]*` at the start of `text`.
pub(crate) fn int_len(text: &str) -> usize {
    let digits = text.bytes().take_while(u8::is_ascii_digit).count();
    if text.starts_with('0') { 1 } else { digits }
}

/// Length of an exponent `[Ee][+-]?INT` at the start of `text`, 0 when there is none.
pub(crate) fn exp_len(text: &str) -> usize {
    let Some(rest) = text.strip_prefix(['e', 'E']) else {
        return 0;
    };
    let sign = usize::from(rest.starts_with(['+', '-']));
    let digits = int_len(rest.get(sign..).unwrap_or(""));
    if digits == 0 {
        0
    } else {
        digits.saturating_add(sign).saturating_add(1)
    }
}

fn classify(raw: &str, offset: usize) -> Result<Literal, ParseError> {
    let syntax = |message| ParseError::Syntax { offset, message };
    match raw {
        "true" => return Ok(Literal::Bool(true)),
        "false" => return Ok(Literal::Bool(false)),
        "null" => return Ok(Literal::Null),
        _ => {}
    }
    if let Ok(version) = Version::parse(raw) {
        return Ok(Literal::Version(version));
    }
    let body = raw.strip_prefix('-').unwrap_or(raw);
    let int = int_len(body);
    if int == 0 {
        return Err(syntax("a value is expected"));
    }
    let after_int = body.get(int..).unwrap_or("");
    if let Some(frac) = after_int.strip_prefix('.') {
        let digits = frac.bytes().take_while(u8::is_ascii_digit).count();
        let exp = exp_len(frac.get(digits..).unwrap_or(""));
        if digits > 0 && digits.saturating_add(exp) == frac.len() {
            // semaphore refuses a float that overflows (ParseFloat reports a range error)
            return raw
                .parse::<f64>()
                .ok()
                .filter(|f| f.is_finite())
                .map(Literal::Float)
                .ok_or(ParseError::Number { offset });
        }
        return Err(syntax("a value is expected"));
    }
    let exp = exp_len(after_int);
    if int.saturating_add(exp) != body.len() {
        return Err(syntax("a value is expected"));
    }
    if exp > 0 {
        // semaphore reads an integer literal with strconv.Atoi, which refuses an exponent
        return Err(ParseError::Number { offset });
    }
    raw.parse::<i64>()
        .map(Literal::Int)
        .map_err(|_| ParseError::Number { offset })
}
