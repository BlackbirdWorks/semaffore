//! The number literals of a query (port of semaphore `parser.NumberLiterals` and `wideJSONLogicLiteral`).

use crate::jsonlogic::is_json_logic;
use crate::parse::{exp_len, int_len};

/// The number literals of a query as they are written, in order, each with its sign and exponent.
///
/// A digit in a text, in an attribute name (`sku-30`, `a:3`) or in a version (`1.2.30`) is no number. The query need
/// not be valid: a rule that is switched off may hold any text.
///
/// # Examples
///
/// ```
/// use semaffore_rules::number_literals;
///
/// assert_eq!(number_literals(r#"sku-7 in [1, -2] or v gt 1.2.3 or n eq "4""#), ["1", "-2"]);
/// assert_eq!(number_literals(r#"{">": [{"var": "5"}, 6e2]}"#), ["6e2"]);
/// ```
#[must_use]
pub fn number_literals(query: &str) -> Vec<&str> {
    let next = if is_json_logic(query) {
        json_token
    } else {
        rule_token
    };
    let mut out = Vec::new();
    let mut rest = query;
    while let Some(first) = rest.chars().next() {
        let (number, len) = next(rest, first);
        let (token, after) = rest
            .split_at_checked(len.max(first.len_utf8()))
            .unwrap_or((rest, ""));
        if number {
            out.push(token);
        }
        rest = after;
    }
    out
}

/// The bytes of a quoted text at the start of `text`, its quotes counted; all of `text` when it does not end.
fn quoted_len(text: &str) -> usize {
    let mut escaped = false;
    text.bytes()
        .skip(1)
        .position(|byte| {
            let ends = byte == b'"' && !escaped;
            escaped = byte == b'\\' && !escaped;
            ends
        })
        .map_or(text.len(), |at| at.saturating_add(2))
}

fn digits(text: &str) -> usize {
    text.bytes().take_while(u8::is_ascii_digit).count()
}

/// `.` and at least one digit.
fn fraction_len(text: &str) -> usize {
    match text.strip_prefix('.').map(digits) {
        None | Some(0) => 0,
        Some(count) => count.saturating_add(1),
    }
}

/// Whether the token at the start of a JSON text is a number, and its bytes.
fn json_token(text: &str, first: char) -> (bool, usize) {
    if first == '"' {
        return (false, quoted_len(text));
    }
    let sign = usize::from(first == '-');
    let after = |at: usize| text.get(at..).unwrap_or("");
    let whole = digits(after(sign));
    if whole == 0 {
        return (false, first.len_utf8());
    }
    let mut len = sign.saturating_add(whole);
    len = len.saturating_add(fraction_len(after(len)));
    let exponent = after(len);
    let signed = usize::from(exponent.get(1..).is_some_and(|e| e.starts_with(['+', '-'])));
    let power = signed.saturating_add(1);
    let count = digits(exponent.get(power..).unwrap_or(""));
    if exponent.starts_with(['e', 'E']) && count > 0 {
        len = len.saturating_add(power).saturating_add(count);
    }
    (true, len)
}

/// Whether the token at the start of a rule is a number, and its bytes: the longest match of the grammar, as its lexer
/// takes it.
fn rule_token(text: &str, first: char) -> (bool, usize) {
    if first == '"' {
        return (false, quoted_len(text));
    }
    if first.is_ascii_alphabetic() {
        let end = text.find(|c: char| !(c.is_ascii_alphanumeric() || matches!(c, '-' | '_' | ':')));
        return (false, end.unwrap_or(text.len()));
    }
    let sign = usize::from(first == '-');
    let after = |at: usize| text.get(at..).unwrap_or("");
    let whole = int_len(after(sign));
    if whole == 0 {
        return (false, first.len_utf8());
    }
    if let Some(len) = version_len(text) {
        return (false, len);
    }
    let len = sign.saturating_add(whole);
    let fraction = fraction_len(after(len));
    let exponent = exp_len(after(len.saturating_add(fraction)));
    // `e5` and `e-5` after an integer are an attribute name to the lexer, `e+5` can only be an exponent
    let taken = fraction > 0 || after(len.saturating_add(1)).starts_with('+');
    let power = if taken { exponent } else { 0 };
    (true, len.saturating_add(fraction).saturating_add(power))
}

/// The bytes of a version (`1.2.3`, with its pre-release and build) at the start of `text`.
fn version_len(text: &str) -> Option<usize> {
    let mut len = 0_usize;
    for separator in ["", ".", "."] {
        let part = text.get(len..)?.strip_prefix(separator)?;
        let whole = Some(int_len(part)).filter(|count| *count > 0)?;
        len = len.saturating_add(separator.len()).saturating_add(whole);
    }
    for start in ['-', '+'] {
        let Some(part) = text.get(len..).and_then(|rest| rest.strip_prefix(start)) else {
            continue;
        };
        let end = part
            .find(|c: char| !(c.is_ascii_alphanumeric() || matches!(c, '-' | '.')))
            .unwrap_or(part.len());
        if end > 0 {
            len = len.saturating_add(end).saturating_add(1);
        }
    }
    Some(len)
}
