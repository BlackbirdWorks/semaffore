//! Reader of Go fuzz corpus files.
//!
//! A file is `go test fuzz v1` and one typed value per line: the seeds of `semaphore` under `testdata/fuzz/`.

use crate::NoAnswer;
use std::str::Chars;

/// One value of a corpus entry.
#[derive(Debug, Clone, PartialEq)]
pub enum Arg {
    /// `string("...")` or `[]byte("...")`, unquoted.
    Bytes(Vec<u8>),
    /// `float64(...)`.
    Float(f64),
    /// Any other type (`byte`, `int`, `bool`, ...): the text between the parentheses.
    Other(String),
}

/// The values of one corpus file; `None` when the header is not `go test fuzz v1`.
#[must_use]
pub fn parse(text: &str) -> Option<Vec<Arg>> {
    let mut lines = text.lines();
    if lines.next()?.trim() != "go test fuzz v1" {
        return None;
    }
    let mut out = Vec::new();
    for line in lines.filter(|l| !l.trim().is_empty()) {
        let open = line.find('(')?;
        let inner = line.get(open.saturating_add(1)..)?.strip_suffix(')')?;
        let kind = line.get(..open)?;
        out.push(match kind {
            "string" | "[]byte" => Arg::Bytes(unquote(inner)?),
            "float64" | "float32" => Arg::Float(inner.parse().ok()?),
            _ => Arg::Other(inner.to_owned()),
        });
    }
    Some(out)
}

/// The text and byte values of one corpus file, in order.
#[must_use]
pub fn bytes(text: &str) -> Vec<Vec<u8>> {
    parse(text)
        .unwrap_or_default()
        .into_iter()
        .filter_map(|a| match a {
            Arg::Bytes(b) => Some(b),
            Arg::Float(_) | Arg::Other(_) => None,
        })
        .collect()
}

/// The byte of an escape of one character.
const fn simple_escape(esc: char) -> Option<u8> {
    match esc {
        'a' => Some(7),
        'b' => Some(8),
        'f' => Some(12),
        'n' => Some(10),
        'r' => Some(13),
        't' => Some(9),
        'v' => Some(11),
        '\\' => Some(b'\\'),
        '"' => Some(b'"'),
        '\'' => Some(b'\''),
        _ => None,
    }
}

/// An escape by number: `\x`, `\u`, `\U` or three octal digits, whose digits are taken from `chars`.
fn numeric_escape(esc: char, chars: &mut Chars<'_>, out: &mut Vec<u8>) -> Option<()> {
    let (digits, radix) = match esc {
        'x' => (2, 16),
        'u' => (4, 16),
        'U' => (8, 16),
        '0'..='7' => (2, 8),
        _ => return None,
    };
    let mut text = String::new();
    if radix == 8 {
        text.push(esc);
    }
    for _ in 0..digits {
        text.push(chars.next()?);
    }
    let value = u32::from_str_radix(&text, radix).ok()?;
    if esc == 'x' || radix == 8 {
        out.push(u8::try_from(value).ok()?);
    } else {
        let mut buf = [0u8; 4];
        out.extend_from_slice(char::from_u32(value)?.encode_utf8(&mut buf).as_bytes());
    }
    Some(())
}

/// A Go interpreted string literal (with its quotes) as bytes.
#[must_use]
pub fn unquote(literal: &str) -> Option<Vec<u8>> {
    let body = literal.strip_prefix('"')?.strip_suffix('"')?;
    let mut out = Vec::new();
    let mut chars = body.chars();
    while let Some(c) = chars.next() {
        if c != '\\' {
            let mut buf = [0u8; 4];
            out.extend_from_slice(c.encode_utf8(&mut buf).as_bytes());
            continue;
        }
        let esc = chars.next()?;
        match simple_escape(esc) {
            Some(byte) => out.push(byte),
            None => numeric_escape(esc, &mut chars, &mut out)?,
        }
    }
    Some(out)
}

/// Run `work` on a thread with the given stack and wait at most `limit` for it.
///
/// A hang is an error instead of a stalled run. Under Miri the bound is 8 times `limit`: the interpreter runs
/// thousands of times slower, so a bound of a plain run fails work that ends. With the default `TEST_TIMEOUT` that is
/// 40 minutes, under the 90 of the nightly Miri job, so a hang fails by name before the job is cancelled.
///
/// # Errors
/// [`NoAnswer::TimedOut`] when `work` gives no answer within `limit`, [`NoAnswer::NoThread`] when no thread can be
/// started.
///
/// # Panics
/// A panic of `work` is passed on to the caller.
pub fn bounded<T: Send + 'static>(
    limit: std::time::Duration,
    stack: usize,
    work: impl FnOnce() -> T + Send + 'static,
) -> Result<T, NoAnswer> {
    let limit = if cfg!(miri) {
        limit.saturating_mul(8)
    } else {
        limit
    };
    let (done, finished) = std::sync::mpsc::channel();
    let handle = std::thread::Builder::new()
        .stack_size(stack)
        .spawn(move || {
            let value = work();
            let _ = done.send(());
            value
        })
        .map_err(NoAnswer::NoThread)?;
    // a worker that panics drops `done`, which ends the wait; the join then passes its panic on
    if finished.recv_timeout(limit) == Err(std::sync::mpsc::RecvTimeoutError::Timeout) {
        return Err(NoAnswer::TimedOut(format!("no answer within {limit:?}")));
    }
    Ok(handle
        .join()
        .unwrap_or_else(|panicked| std::panic::resume_unwind(panicked)))
}

/// `text` with the `len` characters from character `at` (counted modulo its length) replaced by `piece`: the edit that
/// the property tests apply to a valid document to make it nearly valid.
#[must_use]
pub fn damage(text: &str, at: usize, len: usize, piece: &str) -> String {
    let chars: Vec<char> = text.chars().collect();
    let start = at.checked_rem(chars.len().saturating_add(1)).unwrap_or(0);
    let end = start.saturating_add(len).min(chars.len());
    let mut out: String = chars.iter().take(start).collect();
    out.push_str(piece);
    out.extend(chars.iter().skip(end));
    out
}
