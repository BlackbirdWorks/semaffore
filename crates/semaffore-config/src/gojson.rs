//! The bytes of Go's `encoding/json` encoder.
//!
//! It is here, below every crate that needs it: the flag model is written with it, and so are the bodies of the HTTP
//! crate.
//!
//! A float with an integral value has no `.0`, a large or small float
//! has Go's exponent form, and `<`, `>`, `&`, U+2028 and U+2029 are escaped. The `ETag` of a bulk answer hashes these
//! bytes, so a client that moves between the two relays sees the same tag.

use std::fmt::Write as _;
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

/// Fixed-capacity stack buffer implementing `std::fmt::Write` for formatting floats without allocating.
struct StackBuf {
    bytes: [u8; 48],
    len: usize,
}

impl StackBuf {
    const fn new() -> Self {
        Self {
            bytes: [0; 48],
            len: 0,
        }
    }

    fn as_bytes(&self) -> &[u8] {
        self.bytes.get(..self.len).unwrap_or_default()
    }
}

impl std::fmt::Write for StackBuf {
    fn write_str(&mut self, text: &str) -> std::fmt::Result {
        let src = text.as_bytes();
        let end = self.len.checked_add(src.len()).ok_or(std::fmt::Error)?;
        let dst = self.bytes.get_mut(self.len..end).ok_or(std::fmt::Error)?;
        dst.copy_from_slice(src);
        self.len = end;
        Ok(())
    }
}

/// Write Go's `floatEncoder` form for a finite float directly into `writer`.
fn write_go_float<W: ?Sized + Write>(writer: &mut W, value: f64) -> io::Result<()> {
    let abs = value.abs();
    if abs == 0.0 || (1e-6..1e21).contains(&abs) {
        return write!(writer, "{value}");
    }
    let mut buf = StackBuf::new();
    if write!(buf, "{value:e}").is_err() {
        return write!(writer, "{value:e}");
    }
    let bytes = buf.as_bytes();
    let Some(pos) = bytes.iter().position(|&b| b == b'e') else {
        return writer.write_all(bytes);
    };
    let (mantissa, rest) = bytes.split_at_checked(pos).unwrap_or((bytes, &[]));
    let exponent = rest.get(1..).unwrap_or_default();
    writer.write_all(mantissa)?;
    if exponent.starts_with(b"-") {
        writer.write_all(b"e")?;
    } else {
        writer.write_all(b"e+")?;
    }
    writer.write_all(exponent)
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
