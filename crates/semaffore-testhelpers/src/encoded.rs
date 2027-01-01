//! The golden corpora that the repository holds as base64 (`*.jsonl.b64`, `literals.json.b64`): their documents hold
//! fake credentials, and a push scanner reads text and does not decode. `base64 -d <file>` shows one,
//! `base64 -w 76` writes it again.

use std::fmt::Write as _;
use std::slice::Chunks;

use aws_lc_rs::digest;
use base64::Engine as _;
use base64::engine::general_purpose::STANDARD;

/// The bytes of one line of an encoded corpus with its newline, and the bytes it decodes to (`base64 -w 76`).
const ENCODED: usize = 77;
const DECODED: usize = 57;

/// The text of an encoded corpus, `None` when it is not base64 of UTF-8.
///
/// ```
/// use base64::Engine as _;
///
/// let corpus = base64::engine::general_purpose::STANDARD.encode("a\nb\n");
/// assert_eq!(semaffore_testhelpers::decoded_corpus(&corpus).as_deref(), Some("a\nb\n"));
/// ```
#[must_use]
pub fn decoded_corpus(encoded: &str) -> Option<String> {
    let joined: String = encoded.lines().collect();
    String::from_utf8(STANDARD.decode(joined).ok()?).ok()
}

/// The rows that [`crate::spread_lines`] takes from the text of an encoded corpus.
///
/// Only the lines that hold them are decoded: under Miri, decoding a corpus of megabytes alone takes minutes. An empty
/// corpus has no rows. `None` when a line read is not base64 of UTF-8. The corpus is wrapped at 76 columns.
///
/// ```
/// let rows = semaffore_testhelpers::spread_encoded_lines("YQpiCmMKZAo=\n", 2);
/// assert_eq!(rows, Some(vec!["a".to_owned(), "d".to_owned()]));
/// ```
#[must_use]
pub fn spread_encoded_lines(encoded: &str, rows: usize) -> Option<Vec<String>> {
    let lines = encoded.as_bytes().chunks(ENCODED);
    let Some(before) = lines.len().checked_sub(1) else {
        return Some(Vec::new());
    };
    let last = decoded_line(lines.clone().nth(before)?)?;
    let length = before.saturating_mul(DECODED).saturating_add(last.len());
    let gap = length.div_ceil(rows.max(1)).max(1);
    (0..length)
        .step_by(gap)
        .map(|at| row_from(lines.clone(), at))
        .filter(|row| row.as_ref().is_none_or(|row| !row.is_empty()))
        .collect()
}

/// The bytes of one encoded line, `None` when it is not base64.
fn decoded_line(line: &[u8]) -> Option<Vec<u8>> {
    let bytes = STANDARD.decode(line.trim_ascii_end()).ok()?;
    (!bytes.is_empty()).then_some(bytes)
}

/// The first row that starts at byte `at` of the text or after it, empty when none does.
fn row_from(mut lines: Chunks<'_, u8>, at: usize) -> Option<String> {
    let mut bytes = decoded_line(lines.nth(at / DECODED)?)?;
    bytes.drain(..at.checked_rem(DECODED)?);
    // a row ends at the first newline, or at the second one when the first only ends the row before
    let wanted = if at == 0 { 1 } else { 2 };
    while bytes.split(|byte| *byte == b'\n').nth(wanted).is_none() {
        let Some(line) = lines.next() else { break };
        bytes.extend(decoded_line(line)?);
    }
    let mut parts = bytes.split(|byte| *byte == b'\n');
    if at > 0 {
        parts.next();
    }
    String::from_utf8(parts.next().unwrap_or_default().to_vec()).ok()
}

/// The SHA-256 of `text` in hex: a test pins the content of an encoded corpus with it.
///
/// ```
/// assert!(semaffore_testhelpers::sha256_hex("").starts_with("e3b0c442"));
/// ```
#[must_use]
pub fn sha256_hex(text: &str) -> String {
    digest::digest(&digest::SHA256, text.as_bytes())
        .as_ref()
        .iter()
        .fold(String::new(), |mut hex, byte| {
            let _ = write!(hex, "{byte:02x}");
            hex
        })
}
