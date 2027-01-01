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

/// Write a finite float as Go's `floatEncoder` does; the usual range is what `Display` writes, so nothing is built
/// for it.
fn write_go_float<W: ?Sized + Write>(writer: &mut W, value: f64) -> io::Result<()> {
    let abs = value.abs();
    if abs == 0.0 || (1e-6..1e21).contains(&abs) {
        return write!(writer, "{value}");
    }
    writer.write_all(go_exponent(value).as_bytes())
}

/// The exponent form Go gives a very large or very small float.
fn go_exponent(value: f64) -> String {
    let text = format!("{value:e}");
    match text.split_once('e') {
        Some((mantissa, exponent)) if !exponent.starts_with('-') => {
            format!("{mantissa}e+{exponent}")
        }
        _ => text,
    }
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
