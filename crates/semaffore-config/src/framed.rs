//! Domain-separated framing over SHA-256: every part is told by a type tag, and every part of variable size by its
//! length, so two different inputs never give one stream of bytes.

use std::io::{BufWriter, Write};

use aws_lc_rs::digest::{Context, SHA256};

/// The SHA-256 of a sequence of typed, length-prefixed parts.
///
/// # Examples
///
/// ```
/// use semaffore_config::Framed;
///
/// let digest = |parts: [&str; 2]| {
///     let mut framed = Framed::new("example");
///     parts.iter().for_each(|part| framed.text(part));
///     framed.finish()
/// };
/// assert_ne!(digest(["ab", "c"]), digest(["a", "bc"]));
/// ```
pub struct Framed {
    /// Buffered because most parts are a few bytes and each call into the hash has its own cost.
    out: BufWriter<Hash>,
}

const PENDING: usize = 512;

/// The hash as a writer, which is what [`BufWriter`] buffers for.
struct Hash(Context);

impl Write for Hash {
    fn write(&mut self, bytes: &[u8]) -> std::io::Result<usize> {
        self.0.update(bytes);
        Ok(bytes.len())
    }

    fn flush(&mut self) -> std::io::Result<()> {
        Ok(())
    }
}

impl std::fmt::Debug for Framed {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str("Framed")
    }
}

impl Framed {
    /// A stream for one purpose: `domain` is its first part.
    #[must_use]
    pub fn new(domain: &str) -> Self {
        let mut framed = Self {
            out: BufWriter::with_capacity(PENDING, Hash(Context::new(&SHA256))),
        };
        framed.text(domain);
        framed
    }

    fn push(&mut self, bytes: &[u8]) {
        // `Hash` refuses no write, so there is no error to pass on
        let _ = self.out.write_all(bytes);
    }

    /// The kind of what follows.
    pub fn tag(&mut self, tag: u8) {
        self.push(&[tag]);
    }

    /// A number of fixed size, big endian.
    pub fn number(&mut self, value: u64) {
        self.tag(b'u');
        self.push(&value.to_be_bytes());
    }

    /// A count of the parts that follow.
    pub fn count(&mut self, count: usize) {
        self.number(u64::try_from(count).unwrap_or(u64::MAX));
    }

    /// A signed number of fixed size.
    pub fn signed(&mut self, value: i128) {
        self.tag(b'i');
        self.push(&value.to_be_bytes());
    }

    /// A float by its bits. Every NaN is one value; the infinities and both zeros have their own.
    pub fn float(&mut self, value: f64) {
        self.tag(b'f');
        let bits = if value.is_nan() {
            f64::NAN.to_bits()
        } else {
            value.to_bits()
        };
        self.push(&bits.to_be_bytes());
    }

    /// A truth value.
    pub fn truth(&mut self, value: bool) {
        self.tag(if value { b'T' } else { b'F' });
    }

    /// Bytes, after their length.
    pub fn bytes(&mut self, bytes: &[u8]) {
        self.tag(b'b');
        self.count(bytes.len());
        self.push(bytes);
    }

    /// Text, after its length.
    pub fn text(&mut self, text: &str) {
        self.bytes(text.as_bytes());
    }

    /// A value that may be absent: its presence, then the value.
    pub fn option<T>(&mut self, value: Option<T>, write: impl FnOnce(&mut Self, T)) {
        match value {
            None => self.tag(b'0'),
            Some(value) => {
                self.tag(b'1');
                write(self, value);
            }
        }
    }

    /// A JSON value, framed with its type tag, integers and floats distinguished, and object entries in iteration order.
    ///
    /// # Examples
    ///
    /// ```
    /// use semaffore_config::Framed;
    /// use serde_json::json;
    ///
    /// let digest = |v: serde_json::Value| {
    ///     let mut framed = Framed::new("val");
    ///     framed.value(&v);
    ///     framed.finish()
    /// };
    /// assert_ne!(digest(json!(1)), digest(json!(1.0)));
    /// assert_ne!(digest(json!(null)), digest(json!(false)));
    /// ```
    pub fn value(&mut self, value: &serde_json::Value) {
        use serde_json::Value;
        match value {
            Value::Null => self.tag(b'n'),
            Value::Bool(flag) => self.truth(*flag),
            Value::Number(number) => {
                if let Some(whole) = number.as_i64() {
                    self.signed(whole.into());
                } else if let Some(whole) = number.as_u64() {
                    self.number(whole);
                } else {
                    self.option(number.as_f64(), Self::float);
                }
            }
            Value::String(text) => self.text(text),
            Value::Array(items) => {
                self.tag(b'[');
                self.count(items.len());
                for item in items {
                    self.value(item);
                }
            }
            Value::Object(held) => {
                self.tag(b'{');
                self.count(held.len());
                for (name, member) in held {
                    self.text(name);
                    self.value(member);
                }
            }
        }
    }

    /// The digest of the parts.
    #[must_use]
    pub fn finish(self) -> [u8; 32] {
        let (mut hash, held) = self.out.into_parts();
        // the buffer is lost only after a panic inside a write
        if let Ok(held) = held {
            hash.0.update(&held);
        }
        let mut out = [0; 32];
        out.copy_from_slice(hash.0.finish().as_ref());
        out
    }
}
