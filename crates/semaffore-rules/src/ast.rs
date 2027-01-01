//! The typed tree of a parsed query.

use crate::jsonlogic::JsonLogic;
use semver::Version;

/// An attribute path: `a.b.c` is `["a", "b", "c"]`.
pub type Path = Vec<String>;

/// A comparison operator.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum CompareOp {
    /// `eq`, `==`
    Eq,
    /// `ne`, `!=`
    Ne,
    /// `gt`, `>`
    Gt,
    /// `lt`, `<`
    Lt,
    /// `ge`, `>=`
    Ge,
    /// `le`, `<=`
    Le,
    /// `co`, contains
    Co,
    /// `sw`, starts with
    Sw,
    /// `ew`, ends with
    Ew,
    /// `in`
    In,
}

/// The right side of a comparison.
#[derive(Debug, Clone, PartialEq)]
pub enum Literal {
    /// `true` or `false`
    Bool(bool),
    /// `null`
    Null,
    /// A string; the text keeps its escapes as written, as in semaphore.
    Str {
        /// The text between the quotes.
        text: String,
        /// The lower case form, which every comparison but `in` uses.
        folded: String,
    },
    /// An integer.
    Int(i64),
    /// A decimal number.
    Float(f64),
    /// A semantic version such as `1.2.3-rc.1`.
    Version(Version),
    /// A list of integers.
    Ints(IntList),
    /// A list of decimals.
    Floats(Vec<f64>),
    /// A list of strings.
    Strs(StrList),
}

/// The strings of a list literal. They are sorted when the list is made, since a membership is searched by halves; repeats
/// stay, as each element is a step of the budget of an evaluation.
///
/// # Examples
///
/// ```
/// use semaffore_rules::StrList;
///
/// let list = StrList::from(vec!["b".to_owned(), "a".to_owned(), "b".to_owned()]);
/// assert!(list.contains("a") && !list.contains("c"));
/// assert_eq!(list.len(), 3);
/// ```
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct StrList(Box<[Box<str>]>);

impl StrList {
    /// Whether `item` is in the list, in this case of letters.
    #[must_use]
    pub fn contains(&self, item: &str) -> bool {
        self.0
            .binary_search_by(|held| held.as_ref().cmp(item))
            .is_ok()
    }

    /// The number of elements, repeats included.
    ///
    /// # Examples
    ///
    /// ```
    /// use semaffore_rules::StrList;
    ///
    /// assert_eq!(StrList::from(vec!["a".to_owned()]).len(), 1);
    /// ```
    #[must_use]
    pub const fn len(&self) -> usize {
        self.0.len()
    }

    /// Whether the list has no element.
    ///
    /// # Examples
    ///
    /// ```
    /// use semaffore_rules::StrList;
    ///
    /// assert!(StrList::from(Vec::new()).is_empty());
    /// ```
    #[must_use]
    pub const fn is_empty(&self) -> bool {
        self.0.is_empty()
    }
}

impl From<Vec<String>> for StrList {
    fn from(mut list: Vec<String>) -> Self {
        list.sort_unstable();
        Self(list.into_iter().map(String::into_boxed_str).collect())
    }
}

/// The integers of a list literal, sorted and searched by halves as [`StrList`] is; repeats stay.
///
/// # Examples
///
/// ```
/// use semaffore_rules::IntList;
///
/// let list = IntList::from(vec![3, 1, 3]);
/// assert!(list.contains(1) && !list.contains(2));
/// assert_eq!(list.len(), 3);
/// ```
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct IntList(Box<[i64]>);

impl IntList {
    /// Whether `item` is in the list.
    #[must_use]
    pub fn contains(&self, item: i64) -> bool {
        self.0.binary_search(&item).is_ok()
    }

    /// The number of elements, repeats included.
    ///
    /// # Examples
    ///
    /// ```
    /// use semaffore_rules::IntList;
    ///
    /// assert_eq!(IntList::from(vec![1]).len(), 1);
    /// ```
    #[must_use]
    pub const fn len(&self) -> usize {
        self.0.len()
    }

    /// Whether the list has no element.
    ///
    /// # Examples
    ///
    /// ```
    /// use semaffore_rules::IntList;
    ///
    /// assert!(IntList::from(Vec::new()).is_empty());
    /// ```
    #[must_use]
    pub const fn is_empty(&self) -> bool {
        self.0.is_empty()
    }
}

impl From<Vec<i64>> for IntList {
    fn from(mut list: Vec<i64>) -> Self {
        list.sort_unstable();
        Self(list.into_boxed_slice())
    }
}

/// A `segment("name")` term: the attribute that is looked up, and the segment.
#[derive(Debug, Clone, PartialEq, Eq, Hash)]
pub struct SegmentTerm {
    /// The attribute.
    pub path: Path,
    /// The segment name.
    pub name: String,
}

/// One `and`/`or` and the operand after it in a [`Node::Logical`] chain.
#[derive(Debug, Clone, PartialEq)]
pub struct Link {
    /// True for `or`.
    pub or: bool,
    /// The operand: never a chain itself, a chain nested in it sits inside a [`Node::Paren`].
    pub operand: Node,
}

/// A node of the tree.
#[derive(Debug, Clone, PartialEq)]
pub enum Node {
    /// `( query )`, with an optional `not` in front.
    Paren {
        /// True with `not`.
        not: bool,
        /// The inner query.
        inner: Box<Self>,
    },
    /// `first op operand op operand ...`, `and` and `or` with the same precedence, folded to the left: the chain is
    /// one flat node, so its length costs no depth in the tree.
    Logical {
        /// The first operand.
        first: Box<Self>,
        /// The operators and operands that follow, in order.
        rest: Vec<Link>,
    },
    /// `path pr`
    Present(Path),
    /// `path op literal`
    Compare {
        /// The attribute.
        path: Path,
        /// The operator.
        op: CompareOp,
        /// The literal.
        value: Literal,
    },
    /// `path in segment("name")`; the index is into [`Query::terms`].
    Segment(usize),
    /// A JSON Logic document (compiled once); its `inSegment` terms are in [`Query::terms`].
    JsonLogic(Box<JsonLogic>),
}

/// A parsed query.
#[derive(Debug, Clone, PartialEq)]
pub struct Query {
    /// The root.
    pub root: Node,
    /// The `segment()` terms in the order they appear.
    pub terms: Vec<SegmentTerm>,
}

impl Query {
    /// True when the query has `segment()` terms.
    #[must_use]
    pub const fn has_segments(&self) -> bool {
        !self.terms.is_empty()
    }
}
