//! The golden corpora that the repository holds as base64 (`*.jsonl.b64`, `literals.json.b64`): their documents hold
//! fake credentials, and a push scanner reads text and does not decode. `base64 -d <file>` shows one,
//! `base64 -w 76` writes it again.

use std::fmt::Write as _;

use base64::Engine as _;
use base64::engine::general_purpose::STANDARD;
use sha2::{Digest as _, Sha256};

/// Under Miri a whole corpus takes minutes to decode, and a test reads only a sample of it: these first lines.
const MIRI_LINES: usize = 2_000;

/// The text of an encoded corpus, `None` when it is not base64 of UTF-8. Under Miri it is the whole rows of the start.
///
/// ```
/// assert_eq!(semaffore_testhelpers::decoded_corpus("YQpi\nCg==\n").as_deref(), Some("a\nb\n"));
/// ```
#[must_use]
pub fn decoded_corpus(encoded: &str) -> Option<String> {
    let lines = if cfg!(miri) { MIRI_LINES } else { usize::MAX };
    let joined: String = encoded.lines().take(lines).collect();
    let mut bytes = STANDARD.decode(joined).ok()?;
    if cfg!(miri) && encoded.lines().nth(MIRI_LINES).is_some() {
        let end = bytes.iter().rposition(|byte| *byte == b'\n')?;
        bytes.truncate(end);
    }
    String::from_utf8(bytes).ok()
}

/// The SHA-256 of `text` in hex: a test pins the content of an encoded corpus with it.
///
/// ```
/// assert!(semaffore_testhelpers::sha256_hex("").starts_with("e3b0c442"));
/// ```
#[must_use]
pub fn sha256_hex(text: &str) -> String {
    Sha256::digest(text.as_bytes())
        .iter()
        .fold(String::new(), |mut hex, byte| {
            let _ = write!(hex, "{byte:02x}");
            hex
        })
}
