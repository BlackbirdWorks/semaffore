//! The one way a name that a user wrote reaches a text. An API key, a password or a URL with credentials can be written
//! where a name stands, so a key or a name that the reader refuses or does not know is never told: only where it
//! stands is. Every text that names one is built with [`Told`].

use std::fmt;

use crate::{UNWRITTEN, valid_name};

/// Where a written name stands in its document, both from 1. The text around it names the file.
///
/// ```
/// assert_eq!(semaffore_config::Place::from(Some((0, 0))), semaffore_config::Place::Unknown);
/// ```
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub enum Place {
    /// The reader has no mark for it.
    #[default]
    Unknown,
    /// Line and column.
    At(usize, usize),
}

/// The one way a mark of a reader becomes a place: line 0 is none (a JSON text has no lines).
impl From<Option<(usize, usize)>> for Place {
    fn from(mark: Option<(usize, usize)>) -> Self {
        mark.filter(|(line, _)| *line > 0)
            .map_or(Self::Unknown, |(line, column)| Self::At(line, column))
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum Rule {
    Accepted,
    Unnamed(Place),
}

/// A name a user wrote, as a text may tell it. `Display` and `Debug` are the same.
///
/// ```
/// use semaffore_config::{Place, Told};
///
/// assert_eq!(Told::accepted("cache").to_string(), "cache");
/// assert_eq!(Told::at(Place::At(14, 5)).to_string(), "<name on line 14 column 5>");
/// assert_eq!(format!("{:?}", Told::chosen("a b", Place::Unknown)), "<name not shown>");
/// ```
#[derive(Clone, Copy, PartialEq, Eq)]
pub struct Told<'a> {
    name: &'a str,
    rule: Rule,
}

impl<'a> Told<'a> {
    /// A name the schema accepts: the operator chose it as an identifier, so it is told whole. Only for code that has
    /// the schema's verdict; every other code uses [`Told::chosen`] or [`Told::at`].
    #[must_use]
    pub const fn accepted(name: &'a str) -> Self {
        Self {
            name,
            rule: Rule::Accepted,
        }
    }

    /// A key or a name that is unknown or refused: told by where it stands, never by what it is.
    #[must_use]
    pub const fn at(place: Place) -> Self {
        Self {
            name: "",
            rule: Rule::Unnamed(place),
        }
    }

    /// The name of a connection or an exporter: whole if the schema accepts it ([`valid_name`]), else as [`Told::at`].
    #[must_use]
    pub fn chosen(name: &'a str, place: Place) -> Self {
        // the empty name and the one that stands in for a value that is not written are no user's text
        if valid_name(name) || name.is_empty() || name == UNWRITTEN {
            Self::accepted(name)
        } else {
            Self::at(place)
        }
    }
}

/// The one wording for a name that is not told.
impl fmt::Display for Told<'_> {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self.rule {
            Rule::Accepted => f.write_str(self.name),
            Rule::Unnamed(Place::At(line, column)) => {
                write!(f, "<name on line {line} column {column}>")
            }
            Rule::Unnamed(Place::Unknown) => f.write_str("<name not shown>"),
        }
    }
}

impl fmt::Debug for Told<'_> {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        fmt::Display::fmt(self, f)
    }
}

/// A [`Told`] that owns its name, for what is kept and shown later.
///
/// ```
/// use semaffore_config::{Name, Told};
///
/// assert_eq!(Name::of(Told::accepted("cache")).to_string(), "cache");
/// ```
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
