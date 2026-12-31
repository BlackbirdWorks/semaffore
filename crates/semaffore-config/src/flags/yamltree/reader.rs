//! The serde deserializer over a [`Tree`].

use super::scalars::Resolved;
use super::scalars::node_tag;
use super::scalars::scalar_to_value;
use super::scalars::scalar_value;
use super::{
    CONTAINS_ITSELF, Entry, Id, Keys, MAX_DEPTH, METADATA, MISFIT, NOT_YAML, Node, PathStep,
    ReadError, Scalar, Step, TAG_AT, TOO_BIG, Tree, VARIATIONS, Values,
};
use crate::ANY_KEYS;
use crate::ENRICHMENT;
use crate::MEMBER;
use crate::error::ConfigError;
use crate::error::ReadFault;
use base64::Engine as _;
use serde::Deserialize;
use serde::de;
use serde::de::IntoDeserializer;
use serde::de::Visitor;
use serde::de::value::StrDeserializer;
use yaml_serde::Value;

/// A value that is read through, as a typed read would, and dropped.
pub(super) struct Walked;

impl<'de> Deserialize<'de> for Walked {
    fn deserialize<D: de::Deserializer<'de>>(deserializer: D) -> Result<Self, D::Error> {
        deserializer.deserialize_any(Self)
    }
}

impl<'de> Visitor<'de> for Walked {
    type Value = Self;

    fn expecting(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str("a value")
    }

    fn visit_unit<E: de::Error>(self) -> Result<Self, E> {
        Ok(Self)
    }

    fn visit_bool<E: de::Error>(self, _: bool) -> Result<Self, E> {
        Ok(Self)
    }

    fn visit_i64<E: de::Error>(self, _: i64) -> Result<Self, E> {
        Ok(Self)
    }

    fn visit_u64<E: de::Error>(self, _: u64) -> Result<Self, E> {
        Ok(Self)
    }

    fn visit_f64<E: de::Error>(self, _: f64) -> Result<Self, E> {
        Ok(Self)
    }

    fn visit_str<E: de::Error>(self, _: &str) -> Result<Self, E> {
        Ok(Self)
    }

    fn visit_seq<A: de::SeqAccess<'de>>(self, mut items: A) -> Result<Self, A::Error> {
        while items.next_element::<Self>()?.is_some() {}
        Ok(Self)
    }

    fn visit_map<A: de::MapAccess<'de>>(self, mut pairs: A) -> Result<Self, A::Error> {
        while pairs.next_entry::<Self, Self>()?.is_some() {}
        Ok(Self)
    }
}

/// The deserializer of one node of the tree.
#[derive(Debug, Clone, Copy)]
pub(in crate::flags) struct Reader<'a> {
    pub(super) tree: &'a Tree,
    pub(super) id: Id,
    pub(super) depth: usize,
    /// The node is the value of a variation: a timestamp or an unsigned integer is refused as a whole value.
    pub(super) top: Values,
    /// The node lies below an alias, so each decode of it counts against the alias ratio.
    pub(super) aliased: bool,
    /// The last alias inside its own anchor that was read through to get here.
    pub(super) passed: Option<Id>,
}

impl<'a> Reader<'a> {
    pub(super) fn child(&self, id: Id, top: Values) -> Self {
        Reader {
            tree: self.tree,
            id,
            depth: self.depth.saturating_add(1),
            top,
            aliased: self.aliased || matches!(self.tree.nodes.get(self.id), Some(Node::Alias(_))),
            passed: if self.tree.cyclic.contains(&self.id) {
                Some(self.id)
            } else {
                self.passed
            },
        }
    }

    /// The node after aliases, counted against the bounds.
    pub(super) fn node(&self) -> Result<(Id, &'a Node), ReadError> {
        // as `yaml.v3`, which fails when it comes to an alias that it is already inside
        if self.passed == Some(self.id) {
            return Err(ReadError::Reason(CONTAINS_ITSELF));
        }
        // `yaml.v3` decodes the alias itself and then the node it names; only the second is alias-driven
        let alias = matches!(self.tree.nodes.get(self.id), Some(Node::Alias(_)));
        if alias {
            self.tree.step(self.aliased)?;
        }
        self.tree.step(self.aliased || alias)?;
        if self.depth > MAX_DEPTH {
            return Err(ReadError::Reason(TOO_BIG));
        }
        let id = self.tree.target(self.id);
        let node = self.tree.nodes.get(id).ok_or(ReadError::Reason(NOT_YAML))?;
        if let Node::Scalar(scalar) = node
            && (self.aliased || alias)
        {
            self.tree.copy(scalar.text.len())?;
        }
        Ok((id, node))
    }
}

pub(super) fn visit_value<'de, V: Visitor<'de>>(
    value: Value,
    visitor: V,
) -> Result<V::Value, ReadError> {
    match value {
        Value::Null => visitor.visit_unit(),
        Value::Bool(b) => visitor.visit_bool(b),
        Value::String(text) => visitor.visit_str(&text),
        Value::Number(n) => {
            if let Some(i) = n.as_i64() {
                visitor.visit_i64(i)
            } else if let Some(u) = n.as_u64() {
                visitor.visit_u64(u)
            } else {
                visitor.visit_f64(n.as_f64().unwrap_or(f64::NAN))
            }
        }
        Value::Tagged(_) => de::Deserializer::deserialize_any(value, visitor)
            .map_err(|_| ReadError::Reason(NOT_YAML)),
        Value::Sequence(_) | Value::Mapping(_) => Err(ReadError::Reason(NOT_YAML)),
    }
}

impl<'de> de::Deserializer<'de> for Reader<'de> {
    type Error = ReadError;

    fn deserialize_any<V: Visitor<'de>>(self, visitor: V) -> Result<V::Value, ReadError> {
        let (id, node) = self.node()?;
        if self.tree.is_null(id) {
            return visitor.visit_unit();
        }
        match node {
            // a fraction stays a float for the bootstrap file, which takes no `3.0` for an integer
            Node::Scalar(scalar) if self.tree.bootstrap && fraction_of(scalar).is_some() => {
                visitor.visit_f64(fraction_of(scalar).unwrap_or_default())
            }
            // semaphore takes a date of the bootstrap file for nothing, not for its text: a newtype is taken by no field
            Node::Scalar(scalar)
                if self.tree.bootstrap && matches!(scalar_value(scalar), Ok(Resolved::Time(_))) =>
            {
                visitor.visit_newtype_struct(IntoDeserializer::<ReadError>::into_deserializer(()))
            }
            Node::Scalar(scalar) => visit_value(
                scalar_to_value(scalar, self.top).map_err(|reason| {
                    let error = ReadError::Reason(reason);
                    if reason == MISFIT {
                        error.at(TAG_AT)
                    } else {
                        error
                    }
                })?,
                visitor,
            ),
            Node::Seq(items, _) => visitor.visit_seq(Items {
                parent: self,
                ids: items.iter(),
                next: 0,
            }),
            Node::Map(..) => {
                let keys = if self.tree.any_keys.get() {
                    Keys::Scalars
                } else {
                    Keys::Strings
                };
                self.map(id, keys, Values::Plain, visitor)
            }
            Node::Open | Node::Alias(_) => Err(ReadError::Reason(NOT_YAML)),
        }
    }

    fn deserialize_option<V: Visitor<'de>>(self, visitor: V) -> Result<V::Value, ReadError> {
        // `yaml.v3` decodes into a pointer in one step: a value that is there is counted by what reads it
        if self.tree.is_null(self.tree.target(self.id)) {
            self.node()?;
            return visitor.visit_none();
        }
        visitor.visit_some(self)
    }

    fn deserialize_str<V: Visitor<'de>>(self, visitor: V) -> Result<V::Value, ReadError> {
        let (_, node) = self.node()?;
        match node {
            // a string of the bootstrap file is a node semaphore resolves to a string (`tagMatches`)
            Node::Scalar(scalar) if self.tree.bootstrap && node_tag(scalar) != "!!str" => {
                Err(ReadError::Decode("expected a string".to_owned()))
            }
            Node::Scalar(scalar) => visitor.visit_str(&text_of(scalar)?),
            Node::Open | Node::Seq(..) | Node::Map(..) | Node::Alias(_) => Err(
                de::Error::invalid_type(de::Unexpected::Other("a collection"), &visitor),
            ),
        }
    }

    fn deserialize_string<V: Visitor<'de>>(self, visitor: V) -> Result<V::Value, ReadError> {
        self.deserialize_str(visitor)
    }

    fn deserialize_identifier<V: Visitor<'de>>(self, visitor: V) -> Result<V::Value, ReadError> {
        self.deserialize_str(visitor)
    }

    fn deserialize_ignored_any<V: Visitor<'de>>(self, visitor: V) -> Result<V::Value, ReadError> {
        self.tree.note_unknown();
        visitor.visit_unit()
    }

    fn deserialize_map<V: Visitor<'de>>(self, visitor: V) -> Result<V::Value, ReadError> {
        self.map_or_null(Keys::Scalars, Values::Plain, visitor)
    }

    fn deserialize_struct<V: Visitor<'de>>(
        self,
        name: &'static str,
        _fields: &'static [&'static str],
        visitor: V,
    ) -> Result<V::Value, ReadError> {
        // `yaml.v3` decodes a list or a definition tagged `!!null`, but not the block of a pointer field
        if matches!(name, "SegmentVersion" | "SegmentLru") {
            let (_, node) = self.node()?;
            if matches!(node, Node::Map(_, Some(tag)) if tag == "!!null") {
                return Err(ReadError::Decode("a block tagged !!null".to_owned()));
            }
        }
        let values = match name {
            VARIATIONS => Values::Variation,
            METADATA => Values::Metadata,
            ENRICHMENT => Values::Enrichment,
            _ => Values::Plain,
        };
        let keys = match values {
            Values::Plain => Keys::Strings,
            Values::Variation | Values::Metadata => Keys::Scalars,
            Values::Enrichment => Keys::ScalarsOrNull,
        };
        self.map_or_null(keys, values, visitor)
    }

    fn deserialize_seq<V: Visitor<'de>>(self, visitor: V) -> Result<V::Value, ReadError> {
        let (id, node) = self.node()?;
        match node {
            Node::Seq(items, _) => visitor.visit_seq(Items {
                parent: self,
                ids: items.iter(),
                next: 0,
            }),
            Node::Open | Node::Scalar(_) | Node::Map(..) | Node::Alias(_)
                if self.tree.is_null(id) =>
            {
                visitor.visit_seq(Items {
                    parent: self,
                    ids: [].iter(),
                    next: 0,
                })
            }
            Node::Open | Node::Scalar(_) | Node::Map(..) | Node::Alias(_) => Err(
                de::Error::invalid_type(de::Unexpected::Other("not a list"), &visitor),
            ),
        }
    }

    fn deserialize_enum<V: Visitor<'de>>(
        self,
        _name: &'static str,
        _variants: &'static [&'static str],
        visitor: V,
    ) -> Result<V::Value, ReadError> {
        let (_, node) = self.node()?;
        match node {
            Node::Scalar(scalar) => visitor.visit_enum(
                IntoDeserializer::<ReadError>::into_deserializer(text_of(scalar)?.as_str()),
            ),
            Node::Open | Node::Seq(..) | Node::Map(..) | Node::Alias(_) => Err(
                de::Error::invalid_type(de::Unexpected::Other("a collection"), &visitor),
            ),
        }
    }

    fn deserialize_newtype_struct<V: Visitor<'de>>(
        self,
        name: &'static str,
        visitor: V,
    ) -> Result<V::Value, ReadError> {
        if name == MEMBER {
            let node = self.tree.nodes.get(self.tree.target(self.id));
            if !matches!(node, Some(Node::Scalar(scalar)) if node_tag(scalar) == "!!str") {
                return Err(ReadError::Decode("expected a string".to_owned()));
            }
        }
        if name == ANY_KEYS {
            let before = self.tree.any_keys.replace(true);
            let read = visitor.visit_newtype_struct(self);
            self.tree.any_keys.set(before);
            return read;
        }
        visitor.visit_newtype_struct(self)
    }

    /// An integer field takes a scalar that `yaml.v3` resolves to an integer: not `1.0` or `1e3`.
    fn deserialize_i64<V: Visitor<'de>>(self, visitor: V) -> Result<V::Value, ReadError> {
        let (_, node) = self.node()?;
        match node {
            Node::Scalar(scalar) => match scalar_value(scalar) {
                Ok(Resolved::Int(n)) => visitor.visit_i64(n),
                Ok(
                    Resolved::Null
                    | Resolved::Bool(_)
                    | Resolved::Str(_)
                    | Resolved::Unsigned(_)
                    | Resolved::Float(_)
                    | Resolved::Time(_)
                    | Resolved::Merge,
                )
                | Err(()) => Err(ReadError::Decode("expected an integer".to_owned())),
            },
            Node::Open | Node::Seq(..) | Node::Map(..) | Node::Alias(_) => {
                Err(ReadError::Decode("expected an integer".to_owned()))
            }
        }
    }

    fn deserialize_bool<V: Visitor<'de>>(self, visitor: V) -> Result<V::Value, ReadError> {
        self.number_or_zero(false, visitor)
    }

    fn deserialize_f64<V: Visitor<'de>>(self, visitor: V) -> Result<V::Value, ReadError> {
        self.number_or_zero(true, visitor)
    }

    fn deserialize_f32<V: Visitor<'de>>(self, visitor: V) -> Result<V::Value, ReadError> {
        self.number_or_zero(true, visitor)
    }

    serde::forward_to_deserialize_any! {
        i8 i16 i32 i128 u8 u16 u32 u64 u128 char bytes byte_buf unit unit_struct
        tuple tuple_struct
    }
}

/// The value of a scalar that `yaml.v3` resolves to a float.
pub(super) fn fraction_of(scalar: &Scalar) -> Option<f64> {
    match scalar_value(scalar) {
        Ok(Resolved::Float(f)) => Some(f),
        Ok(
            Resolved::Null
            | Resolved::Bool(_)
            | Resolved::Str(_)
            | Resolved::Int(_)
            | Resolved::Unsigned(_)
            | Resolved::Time(_)
            | Resolved::Merge,
        )
        | Err(()) => None,
    }
}

/// The text a scalar gives a string or enum field, as `yaml.v3` decodes it: a tag the text does not fit is refused, a
/// `!!binary` is decoded from base64, any other scalar keeps its written text.
pub(super) fn text_of(scalar: &Scalar) -> Result<String, ReadError> {
    if scalar.tag.as_deref() == Some("!!binary") {
        let compact: String = scalar.text.chars().filter(|c| !c.is_whitespace()).collect();
        let bytes = base64::engine::general_purpose::STANDARD
            .decode(compact)
            .map_err(|_| {
                ReadError::Decode("a !!binary value is not base64".to_owned()).at(TAG_AT)
            })?;
        return String::from_utf8(bytes)
            .map_err(|_| ReadError::Decode("a !!binary value is not text".to_owned()).at(TAG_AT));
    }
    scalar_value(scalar)
        .map_err(|()| ReadError::Decode("a value does not fit its tag".to_owned()).at(TAG_AT))?;
    Ok(scalar.text.clone())
}

impl<'de> Reader<'de> {
    /// A bool or a float field: a null is the zero value, as `yaml.v3` sets it; any other node goes the way of any value.
    pub(super) fn number_or_zero<V: Visitor<'de>>(
        self,
        float: bool,
        visitor: V,
    ) -> Result<V::Value, ReadError> {
        // as in `deserialize_option`: the node is counted once, by whichever of the two reads it
        if self.tree.is_null(self.tree.target(self.id)) && !self.tree.bootstrap {
            self.node()?;
            return if float {
                visitor.visit_f64(0.0)
            } else {
                visitor.visit_bool(false)
            };
        }
        de::Deserializer::deserialize_any(self, visitor)
    }

    pub(super) fn map<V: Visitor<'de>>(
        &self,
        id: Id,
        keys: Keys,
        top_values: Values,
        visitor: V,
    ) -> Result<V::Value, ReadError> {
        // the keys of a map named by an alias are alias-driven, as its values are
        let through = self.aliased || matches!(self.tree.nodes.get(self.id), Some(Node::Alias(_)));
        let entries = self.tree.entries(id, keys, 0, through)?;
        visitor.visit_map(Entries {
            parent: *self,
            pairs: entries.into_iter(),
            value: None,
            top_values,
        })
    }

    /// A map or a struct; a null is an empty one, as yaml.v3 decodes it.
    pub(super) fn map_or_null<V: Visitor<'de>>(
        self,
        keys: Keys,
        top_values: Values,
        visitor: V,
    ) -> Result<V::Value, ReadError> {
        let (id, node) = self.node()?;
        match node {
            Node::Map(..) if !self.tree.is_null(id) => self.map(id, keys, top_values, visitor),
            Node::Open | Node::Scalar(_) | Node::Seq(..) | Node::Map(..) | Node::Alias(_)
                if self.tree.is_null(id) =>
            {
                visitor.visit_map(Entries {
                    parent: self,
                    pairs: Vec::new().into_iter(),
                    value: None,
                    top_values,
                })
            }
            Node::Open | Node::Scalar(_) | Node::Seq(..) | Node::Map(..) | Node::Alias(_) => Err(
                de::Error::invalid_type(de::Unexpected::Other("not a mapping"), &visitor),
            ),
        }
    }
}

pub(super) struct Items<'a> {
    pub(super) parent: Reader<'a>,
    pub(super) ids: std::slice::Iter<'a, Id>,
    pub(super) next: usize,
}

impl<'de> de::SeqAccess<'de> for Items<'de> {
    type Error = ReadError;

    fn next_element_seed<T: de::DeserializeSeed<'de>>(
        &mut self,
        seed: T,
    ) -> Result<Option<T::Value>, ReadError> {
        let (id, index) = loop {
            let Some(id) = self.ids.next() else {
                return Ok(None);
            };
            let index = self.next;
            self.next = index.saturating_add(1);
            if !self.parent.tree.skipped.contains(id) {
                break (id, index);
            }
        };
        if self.parent.tree.bootstrap && self.parent.tree.is_null(self.parent.tree.target(*id)) {
            return Err(ReadError::Decode("empty list entry".to_owned())
                .at(self.parent.tree.place(*id))
                .through(PathStep::Index(index)));
        }
        self.parent.tree.enter(Step::Index(index));
        let read = seed.deserialize(self.parent.child(*id, Values::Plain));
        self.parent.tree.leave();
        read.map(Some).map_err(|error| {
            error
                .in_node(*id)
                // an error at an alias is one of the node it names, as `yaml.v3` tells it
                .at(self.parent.tree.place(self.parent.tree.target(*id)))
                .through(PathStep::Index(index))
        })
    }

    fn size_hint(&self) -> Option<usize> {
        Some(self.ids.len())
    }
}

pub(super) struct Entries<'a> {
    pub(super) parent: Reader<'a>,
    pub(super) pairs: std::vec::IntoIter<Entry<'a>>,
    pub(super) value: Option<(Id, &'a str, bool, Id)>,
    pub(super) top_values: Values,
}

impl<'de> de::MapAccess<'de> for Entries<'de> {
    type Error = ReadError;

    fn next_key_seed<K: de::DeserializeSeed<'de>>(
        &mut self,
        seed: K,
    ) -> Result<Option<K::Value>, ReadError> {
        let (key, value, aliased, key_id) = loop {
            let Some(entry) = self.pairs.next() else {
                return Ok(None);
            };
            let left_out = self.top_values == Values::Enrichment
                && self.parent.tree.is_null(self.parent.tree.target(entry.3));
            if !left_out {
                break entry;
            }
            // semaphore checks the value all the same
            self.value = Some((entry.1, entry.0, entry.2, entry.3));
            de::MapAccess::next_value_seed(self, std::marker::PhantomData::<Value>)?;
        };
        self.value = Some((value, key, aliased, key_id));
        let key: StrDeserializer<'_, ReadError> = key.into_deserializer();
        seed.deserialize(key).map(Some).map_err(|error: ReadError| {
            error
                .keyed(|| self.parent.tree.key_place(key_id))
                .in_node(value)
                .at(self.parent.tree.place(key_id))
        })
    }

    fn next_value_seed<T: de::DeserializeSeed<'de>>(
        &mut self,
        seed: T,
    ) -> Result<T::Value, ReadError> {
        let (id, key, aliased, key_id) = self.value.take().ok_or(ReadError::Reason(NOT_YAML))?;
        let mut child = self.parent.child(id, self.top_values);
        child.aliased |= aliased;
        self.parent.tree.enter(Step::Key(key_id));
        let read = seed.deserialize(child);
        self.parent.tree.leave();
        read.map_err(|error| {
            let error = error
                .in_node(id)
                // an error at an alias is one of the node it names, as `yaml.v3` tells it
                .at(self.parent.tree.place(self.parent.tree.target(id)))
                .through(PathStep::Key(key.to_owned()));
            if self.parent.depth == 0 {
                error.in_flag(key)
            } else {
                error
            }
        })
    }

    fn size_hint(&self) -> Option<usize> {
        Some(self.pairs.len())
    }
}

/// Read `T` from the first document, as the walker and the decoder of the Go reader do.
///
/// # Errors
/// [`ConfigError::Invalid`] for a reason of the Go reader, [`ConfigError::Yaml`] for a text that does not fit.
pub(in crate::flags) fn read<'a, T: Deserialize<'a>>(
    tree: &'a Tree,
) -> Result<Option<T>, ConfigError> {
    tree.deserializer()
        .map(|reader| {
            let at = tree.place(reader.id);
            T::deserialize(reader).map_err(|error| {
                let marked = error.at(at).marked();
                let nested = marked.in_nested_step();
                match ConfigError::from(ReadError::Marked(Box::new(marked))) {
                    ConfigError::Read(ReadFault::Decode { .. } | ReadFault::Date { .. })
                        if nested =>
                    {
                        ConfigError::Read(ReadFault::Unchecked)
                    }
                    error => error,
                }
            })
        })
        .transpose()
}
