//! The bytes of Go's `encoding/json` encoder.
//!
//! It is here, below every crate that needs it: the flag model is written with it, and so are the bodies of the HTTP
//! crate.
//!
//! A float with an integral value has no `.0`, a large or small float
//! has Go's exponent form, and `<`, `>`, `&`, U+2028 and U+2029 are escaped. The `ETag` of a bulk answer hashes these
//! bytes, so a client that moves between the two relays sees the same tag.

use std::io::{self, Write};

use serde::Serialize;
use serde_json::Serializer;
use serde_json::ser::{CompactFormatter, Formatter};

/// Serialise `value` as Go's `json.Marshal` writes it (without the final newline of an `Encoder`).
///
/// # Errors
/// [`serde_json::Error`] when the value cannot be serialised (a map with a key that is not a string).
pub fn to_vec(value: &impl Serialize) -> Result<Vec<u8>, serde_json::Error> {
    to_vec_sized(value, 256)
}

/// [`to_vec`] into a buffer of `capacity` bytes to start with, so a large body is not copied while it grows.
///
/// # Errors
/// As [`to_vec`].
///
/// # Examples
///
/// ```
/// let body = semaffore_config::gojson::to_vec_sized(&[1.0], 16)?;
/// assert_eq!(body, b"[1]");
/// # Ok::<(), serde_json::Error>(())
/// ```
pub fn to_vec_sized(value: &impl Serialize, capacity: usize) -> Result<Vec<u8>, serde_json::Error> {
    let mut out = Vec::with_capacity(capacity);
    let mut serializer = Serializer::with_formatter(&mut out, GoFormatter);
    value.serialize(&mut serializer)?;
    Ok(out)
}

struct GoFormatter;

/// Whether Go writes `value` without scientific notation (`0`, `-0`, or `1e-6 <= |value| < 1e21`).
fn uses_plain_form(value: f64) -> bool {
    let abs = value.abs();
    abs == 0.0 || (1e-6..1e21).contains(&abs)
}

/// Write a finite float as Go's `floatEncoder` does; the usual range is what `Display` writes, so nothing is built
/// for it.
fn write_go_float<W: ?Sized + Write>(writer: &mut W, value: f64) -> io::Result<()> {
    if uses_plain_form(value) {
        return write!(writer, "{value}");
    }
    writer.write_all(go_exponent(value).as_bytes())
}

/// Byte index right after `'e'` when Go inserts an explicit `'+'` for a non-negative exponent.
fn exponent_plus_at(text: &str) -> Option<usize> {
    let bytes = text.as_bytes();
    let at = bytes.iter().position(|&b| b == b'e')?;
    let next = at.checked_add(1)?;
    (bytes.get(next) != Some(&b'-')).then_some(next)
}

/// The exponent form Go gives a very large or very small float.
fn go_exponent(value: f64) -> String {
    let mut text = format!("{value:e}");
    if let Some(at) = exponent_plus_at(&text) {
        text.insert(at, '+');
    }
    text
}

impl Formatter for GoFormatter {
    fn write_f64<W>(&mut self, writer: &mut W, value: f64) -> io::Result<()>
    where
        W: ?Sized + Write,
    {
        write_go_float(writer, value)
    }

    fn write_f32<W>(&mut self, writer: &mut W, value: f32) -> io::Result<()>
    where
        W: ?Sized + Write,
    {
        self.write_f64(writer, f64::from(value))
    }

    fn write_string_fragment<W>(&mut self, writer: &mut W, fragment: &str) -> io::Result<()>
    where
        W: ?Sized + Write,
    {
        // most keys and strings hold nothing to escape: a test of the bytes (0xE2 starts U+2028 and U+2029) is cheaper
        // than decoding each character
        if !fragment
            .bytes()
            .any(|byte| matches!(byte, b'<' | b'>' | b'&' | 0xE2))
        {
            return CompactFormatter.write_string_fragment(writer, fragment);
        }
        let mut start = 0;
        for (at, c) in fragment.char_indices() {
            let escape = match c {
                '<' => "\\u003c",
                '>' => "\\u003e",
                '&' => "\\u0026",
                '\u{2028}' => "\\u2028",
                '\u{2029}' => "\\u2029",
                _ => continue,
            };
            writer.write_all(fragment.get(start..at).unwrap_or_default().as_bytes())?;
            writer.write_all(escape.as_bytes())?;
            start = at.saturating_add(c.len_utf8());
        }
        CompactFormatter.write_string_fragment(writer, fragment.get(start..).unwrap_or_default())
    }
}

#[cfg(kani)]
mod proofs {
    use super::*;

    /// For every `f64`, `uses_plain_form` never panics, accepts `0.0`/`-0.0` and `[1e-6, 1e21)`, and rejects non-finite values and exponents outside that range.
    #[kani::proof]
    fn go_float_range_classifier_exact() {
        let value: f64 = kani::any();
        let plain = uses_plain_form(value);
        let abs = value.abs();
        if !value.is_finite() {
            assert!(!plain);
        } else if abs == 0.0 || (abs >= 1e-6 && abs < 1e21) {
            assert!(plain);
        } else {
            assert!(!plain);
        }
    }

    /// For every bounded ASCII text up to 6 bytes (the output of `{value:e}` is ASCII), `exponent_plus_at` never panics and returns an index `1..=text.len()` right after `'e'` when and only when the exponent does not start with `'-'`.
    #[kani::proof]
    #[kani::unwind(8)]
    fn go_exponent_sign_insert_no_panic() {
        let mut raw: [u8; 6] = kani::any();
        for byte in &mut raw {
            *byte &= 0x7f;
        }
        let len: usize = kani::any();
        kani::assume(len <= raw.len());
        let slice = raw.get(..len).unwrap_or_default();
        let Ok(text) = std::str::from_utf8(slice) else {
            return;
        };
        if let Some(at) = exponent_plus_at(text) {
            assert!(at >= 1 && at <= text.len());
            assert!(text.as_bytes().get(at - 1) == Some(&b'e'));
            assert!(text.as_bytes().get(at) != Some(&b'-'));
        } else {
            let first = text.bytes().position(|b| b == b'e');
            assert!(first.is_none_or(|e| text.as_bytes().get(e + 1) == Some(&b'-')));
        }
    }
}
