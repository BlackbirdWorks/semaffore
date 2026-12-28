//! The one way a name that a user wrote reaches a text. An API key, a password or a URL with credentials can be written
//! where a name stands, so every text that names one is built with [`Told`].

use std::fmt;

use crate::{looks_like_secret, shown_name, valid_name};

/// Where a written name stands in its block, for the form that does not tell it.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub enum Place {
    /// The place is not known where the text is built.
    #[default]
    Unknown,
    /// The position in the block, from 1.
    At(usize),
}

impl From<Option<usize>> for Place {
    fn from(position: Option<usize>) -> Self {
        position.map_or(Self::Unknown, Self::At)
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum Rule {
    Accepted,
    Key(Place),
    Header(Place),
}

/// A name a user wrote, as a text may tell it. `Display` and `Debug` are the same.
///
/// ```
/// use semaffore_config::{Place, Told};
///
/// assert_eq!(Told::written("timeoutt", Place::At(3)).to_string(), "timeoutt");
/// assert_eq!(Told::written("a name", Place::At(3)).to_string(), "key 3 of the block (6 characters)");
/// assert_eq!(format!("{:?}", Told::written("a name", Place::Unknown)), "a key (6 characters)");
/// ```
#[derive(Clone, Copy, PartialEq, Eq)]
pub struct Told<'a> {
    name: &'a str,
    rule: Rule,
}

impl<'a> Told<'a> {
    /// A name the schema accepts: the operator chose it as an identifier, so it is told whole. Only for code that has
    /// the schema's verdict; every other code uses [`Told::chosen`] or [`Told::written`].
    #[must_use]
    pub const fn accepted(name: &'a str) -> Self {
        Self {
            name,
            rule: Rule::Accepted,
        }
    }

    /// An unknown key, a repeated setting key, a `client` key or a refused name: told only if it does not look like a
    /// secret ([`looks_like_secret`]).
    #[must_use]
    pub const fn written(name: &'a str, place: Place) -> Self {
        Self {
            name,
            rule: Rule::Key(place),
        }
    }

    /// A header name, the place being that of its entry in the list.
    #[must_use]
    pub const fn header(name: &'a str, place: Place) -> Self {
        Self {
            name,
            rule: Rule::Header(place),
        }
    }

    /// The name of a connection or an exporter: whole if the schema accepts it ([`valid_name`]), else as
    /// [`Told::written`].
    #[must_use]
    pub fn chosen(name: &'a str, place: Place) -> Self {
        if valid_name(name) {
            Self::accepted(name)
        } else {
            Self::written(name, place)
        }
    }
}

impl fmt::Display for Told<'_> {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        let (what, place) = match self.rule {
            Rule::Accepted => return f.write_str(self.name),
            Rule::Key(place) => ("key", place),
            Rule::Header(place) => ("header", place),
        };
        if !looks_like_secret(self.name) {
            return f.write_str(&shown_name(self.name));
        }
        let length = self.name.chars().count();
        match place {
            Place::Unknown => write!(f, "a {what} ({length} characters)"),
            Place::At(at) if what == "key" => {
                write!(f, "key {at} of the block ({length} characters)")
            }
            Place::At(at) => write!(f, "{what} {at} ({length} characters)"),
        }
    }
}

impl fmt::Debug for Told<'_> {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        fmt::Display::fmt(self, f)
    }
}

/// A [`Told`] that owns its name, for what is kept and shown later.
#[derive(Clone, PartialEq, Eq)]
pub struct Name {
    text: String,
    rule: Rule,
}

impl Name {
    /// Keep a name with the rule it is told by.
    #[must_use]
    pub fn of(told: Told<'_>) -> Self {
        Self {
            text: told.name.to_owned(),
            rule: told.rule,
        }
    }

    /// How it is told.
    #[must_use]
    pub fn told(&self) -> Told<'_> {
        Told {
            name: &self.text,
            rule: self.rule,
        }
    }
}

impl fmt::Display for Name {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        fmt::Display::fmt(&self.told(), f)
    }
}

impl fmt::Debug for Name {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        fmt::Display::fmt(&self.told(), f)
    }
}
