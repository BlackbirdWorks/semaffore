//! Domain-separated framing over SHA-256: every part is told by a type tag, and every part of variable size by its
//! length, so two different inputs never give one stream of bytes.

use arrayvec::ArrayVec;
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
    hash: Context,
    /// Most parts are a few bytes and each call into the hash has its own cost. On the stack: a request makes one.
    held: ArrayVec<u8, HELD>,
}

const HELD: usize = 512;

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
            hash: Context::new(&SHA256),
            held: ArrayVec::new(),
        };
        framed.text(domain);
        framed
    }

    fn push(&mut self, bytes: &[u8]) {
        if self.held.try_extend_from_slice(bytes).is_err() {
            self.flush();
            // what is longer than the whole buffer goes straight in
            if self.held.try_extend_from_slice(bytes).is_err() {
                self.hash.update(bytes);
            }
        }
    }

    /// Hands what is held to the hash: no buffer of `std` or of a crate does that step without a heap allocation.
    fn flush(&mut self) {
        if !self.held.is_empty() {
            self.hash.update(&self.held);
            self.held.clear();
        }
    }

    /// The kind of what follows.
    pub fn tag(&mut self, tag: u8) {
        self.push(&[tag]);
    }

    /// A number of fixed size, big endian.
    pub fn number(&mut self, value: u64) {
        let mut frame = [b'u', 0, 0, 0, 0, 0, 0, 0, 0];
        let bytes = value.to_be_bytes();
        if let Some(tail) = frame.get_mut(1..) {
            tail.copy_from_slice(&bytes);
        }
        self.push(&frame);
    }

    /// A count of the parts that follow.
    pub fn count(&mut self, count: usize) {
        self.number(u64::try_from(count).unwrap_or(u64::MAX));
    }

    /// A signed number of fixed size.
    pub fn signed(&mut self, value: i128) {
        let mut frame = [b'i', 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0];
        let bytes = value.to_be_bytes();
        if let Some(tail) = frame.get_mut(1..) {
            tail.copy_from_slice(&bytes);
        }
        self.push(&frame);
    }

    /// A float by its bits. Every NaN is one value; the infinities and both zeros have their own.
    pub fn float(&mut self, value: f64) {
        let bits = if value.is_nan() {
            f64::NAN.to_bits()
        } else {
            value.to_bits()
        };
        let mut frame = [b'f', 0, 0, 0, 0, 0, 0, 0, 0];
        let bytes = bits.to_be_bytes();
        if let Some(tail) = frame.get_mut(1..) {
            tail.copy_from_slice(&bytes);
        }
        self.push(&frame);
    }

    /// A truth value.
    pub fn truth(&mut self, value: bool) {
        self.tag(if value { b'T' } else { b'F' });
    }

    /// Bytes, after their length.
    pub fn bytes(&mut self, bytes: &[u8]) {
        let count = u64::try_from(bytes.len()).unwrap_or(u64::MAX);
        let mut header = [b'b', b'u', 0, 0, 0, 0, 0, 0, 0, 0];
        let len_bytes = count.to_be_bytes();
        if let Some(tail) = header.get_mut(2..) {
            tail.copy_from_slice(&len_bytes);
        }
        self.push(&header);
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
    pub fn finish(mut self) -> [u8; 32] {
        self.flush();
        let mut out = [0; 32];
        out.copy_from_slice(self.hash.finish().as_ref());
        out
    }
}
