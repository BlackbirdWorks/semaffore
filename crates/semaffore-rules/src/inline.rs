//! Segments written into a rule as plain membership tests, for a client that has no segment function (port of semaphore
//! `parser.InlineSegments` and `flagdef/inline_segments.go`).

use thiserror::Error;

use crate::parse::{ParseError, int_len, read_rule};

/// What the replacement of a term is wrapped in, so that it keeps its place in `and`, `or` and `not`.
const WRAP_BYTES: usize = 2;

/// A rule that cannot be written without its `segment()` terms.
#[derive(Debug, Clone, PartialEq, Eq, Error)]
pub enum InlineError<E> {
    /// The rule cannot be parsed.
    #[error(transparent)]
    Parse(ParseError),
    /// A term has no replacement.
    #[error("{0}")]
    Refused(E),
}

/// The rule with each `segment("name")` term replaced by what `replace` gives for the name and the attribute.
///
/// `replace` gives the text of a query that holds in the same cases. The terms are found by the parser and replaced by
/// position, so a text that only looks like a term stays. A rule without a term is returned as it is; the text around a
/// term is the one the parser reads (line ends and blanks are normalised).
///
/// # Errors
/// [`InlineError::Parse`] when the rule does not parse, [`InlineError::Refused`] with the error of `replace`.
///
/// # Examples
///
/// ```
/// use semaffore_rules::{InlineError, inline_segments};
///
/// let rule = r#"not (email in  segment("staff"))"#;
/// let out = inline_segments(rule, |name, attribute| Ok::<_, ()>(format!("{attribute} eq \"{name}\"")));
/// assert_eq!(out, Ok(r#"not ((email eq "staff"))"#.to_owned()));
/// assert_eq!(inline_segments(rule, |_, _| Err(())), Err(InlineError::Refused(())));
/// ```
pub fn inline_segments<E>(
    rule: &str,
    mut replace: impl FnMut(&str, &str) -> Result<String, E>,
) -> Result<String, InlineError<E>> {
    let read = read_rule(rule).map_err(InlineError::Parse)?;
    if !read.query.has_segments() {
        return Ok(rule.to_owned());
    }
    let mut out = String::with_capacity(read.text.len());
    let mut last = 0;
    for (term, span) in read.query.terms.iter().zip(read.spans) {
        let text = replace(&term.name, &term.path.join(".")).map_err(InlineError::Refused)?;
        out.push_str(read.text.get(last..span.start).unwrap_or_default());
        out.extend(["(", &text, ")"]);
        last = span.end;
    }
    out.push_str(read.text.get(last..).unwrap_or_default());
    Ok(out)
}

/// A member that a rule cannot hold as it is. It does not say which.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Error)]
#[error(
    "a member holds text that cannot be written into a rule as it is (a control character, a quote, a backslash, invalid text) or is spelled as a number"
)]
pub struct NotWritable;

/// The members of one segment as the list of a membership test: sorted, quoted and joined once for every rule that uses
/// the segment.
#[derive(Clone, PartialEq, Eq)]
pub struct MemberList {
    /// `"a","b"`; empty for a segment with no usable member.
    text: String,
}

impl std::fmt::Debug for MemberList {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        // the members are user data
        f.debug_struct("MemberList").finish_non_exhaustive()
    }
}

impl MemberList {
    /// The list of `ids`. The empty id is left out: an empty attribute names no member.
    ///
    /// # Errors
    /// [`NotWritable`] when a rule cannot hold an id as it is ([`is_writable`]).
    ///
    /// # Examples
    ///
    /// ```
    /// use semaffore_rules::{MemberList, NotWritable};
    ///
    /// let list = MemberList::new(["bob", "", "alice"])?;
    /// assert_eq!(list.query("email"), r#"email in ["alice","bob"]"#);
    /// assert_eq!(MemberList::new(["42"]), Err(NotWritable));
    /// # Ok::<(), NotWritable>(())
    /// ```
    pub fn new<'a>(ids: impl IntoIterator<Item = &'a str>) -> Result<Self, NotWritable> {
        let mut sorted: Vec<&str> = ids.into_iter().filter(|id| !id.is_empty()).collect();
        if !sorted.iter().all(|id| is_writable(id)) {
            return Err(NotWritable);
        }
        sorted.sort_unstable();
        let mut text = String::new();
        for id in sorted {
            if !text.is_empty() {
                text.push(',');
            }
            text.extend(["\"", id, "\""]);
        }
        Ok(Self { text })
    }

    /// The query that holds when `attribute` is one of the members; with no member it holds for no value.
    #[must_use]
    pub fn query(&self, attribute: &str) -> String {
        if self.text.is_empty() {
            format!("{attribute} pr and not ({attribute} pr)")
        } else {
            format!("{attribute} in [{}]", self.text)
        }
    }

    /// The bytes that [`Self::query`] takes in a rule, the parentheses around it included, without making it.
    ///
    /// # Examples
    ///
    /// ```
    /// use semaffore_rules::MemberList;
    ///
    /// let list = MemberList::new(["a"])?;
    /// assert_eq!(list.size("uid"), r#"(uid in ["a"])"#.len());
    /// # Ok::<(), semaffore_rules::NotWritable>(())
    /// ```
    #[must_use]
    pub const fn size(&self, attribute: &str) -> usize {
        let (names, rest) = if self.text.is_empty() {
            (attribute.len().saturating_mul(2), " pr and not ( pr)".len())
        } else {
            (
                attribute.len(),
                self.text.len().saturating_add(" in []".len()),
            )
        };
        names.saturating_add(rest).saturating_add(WRAP_BYTES)
    }
}

/// Whether a rule can hold a member so that a client answers as the relay does.
///
/// Every character is a graphic one that a quoted text holds as it is, and the member is not spelled as a JSON number:
/// the relay reads a number of the context as its digits, a client as the text it was written with.
///
/// # Examples
///
/// ```
/// use semaffore_rules::is_writable;
///
/// assert!(is_writable("O'Neil 007 \u{2603}"));
/// for refused in ["", "say \"hi\"", "back\\slash", "a\nb", "-4.2e1"] {
///     assert!(!is_writable(refused), "{refused:?}");
/// }
/// ```
#[must_use]
pub fn is_writable(id: &str) -> bool {
    !id.is_empty() && id.chars().all(is_writable_char) && !is_number(id)
}

fn is_writable_char(c: char) -> bool {
    match c {
        '"' | '\\' | char::REPLACEMENT_CHARACTER => false,
        ' '..='~' => true,
        _ if c < '\u{a0}' => false,
        // the separators of lines and paragraphs are the only white space up here that is no graphic character
        _ if c.is_whitespace() => !matches!(c, '\u{2028}' | '\u{2029}'),
        // a mark is graphic after another character: alone, `escape_debug` would escape it
        _ => !format!("a{c}").escape_debug().to_string().contains('\\'),
    }
}

/// Is `id` spelled as a JSON number, `-?(0|[1-9][0-9]*)(\.[0-9]+)?([eE][+-]?[0-9]+)?`?
fn is_number(id: &str) -> bool {
    let digits = |text: &str| text.bytes().take_while(u8::is_ascii_digit).count();
    let rest = id.strip_prefix('-').unwrap_or(id);
    let whole = int_len_or_none(rest);
    let Some(mut rest) = whole.and_then(|len| rest.get(len..)) else {
        return false;
    };
    if let Some(after) = rest.strip_prefix('.') {
        let count = digits(after);
        if count == 0 {
            return false;
        }
        rest = after.get(count..).unwrap_or_default();
    }
    if let Some(power) = rest.strip_prefix(['e', 'E']) {
        let power = power.strip_prefix(['+', '-']).unwrap_or(power);
        return !power.is_empty() && digits(power) == power.len();
    }
    rest.is_empty()
}

fn int_len_or_none(text: &str) -> Option<usize> {
    Some(int_len(text)).filter(|len| *len > 0)
}
