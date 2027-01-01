//! Domain-separated framing over SHA-256: every part is told by a type tag, and every part of variable size by its
//! length, so two different inputs never give one stream of bytes.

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
    context: Context,
    /// The parts not yet hashed: most parts are a few bytes, and each call into the hash has its own cost.
    pending: [u8; PENDING],
    filled: usize,
}

const PENDING: usize = 512;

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
            context: Context::new(&SHA256),
            pending: [0; PENDING],
            filled: 0,
        };
        framed.text(domain);
        framed
    }

    fn push(&mut self, bytes: &[u8]) {
        let end = self.filled.saturating_add(bytes.len());
        if let Some(room) = self.pending.get_mut(self.filled..end) {
            room.copy_from_slice(bytes);
            self.filled = end;
            return;
        }
        self.flush();
        if let Some(room) = self.pending.get_mut(..bytes.len()) {
            room.copy_from_slice(bytes);
            self.filled = bytes.len();
        } else {
            self.context.update(bytes);
        }
    }

    fn flush(&mut self) {
        if let Some(held) = self.pending.get(..self.filled) {
            self.context.update(held);
        }
        self.filled = 0;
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
    pub fn finish(mut self) -> [u8; 32] {
        self.flush();
        let mut out = [0; 32];
        out.copy_from_slice(self.context.finish().as_ref());
        out
    }
}
