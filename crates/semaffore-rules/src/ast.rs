//! The typed tree of a parsed query.

use crate::jsonlogic::JsonLogic;
use memchr::memmem::Finder;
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
    /// A string in lower case, which is what every comparison of a single string uses: the text between the quotes,
    /// its escapes as written (as in semaphore).
    Str(Box<str>),
    /// The string of a `co` comparison, in lower case as [`Literal::Str`] is, kept as its searcher.
    Contains(Needle),
    /// An integer.
    Int(i64),
    /// A decimal number.
    Float(f64),
    /// A semantic version such as `1.2.3-rc.1`.
    Version(Version),
    /// A list of integers.
    Ints(IntList),
    /// A list of decimals.
    Floats(FloatList),
    /// A list of strings.
    Strs(StrList),
}

/// The text that `co` looks for, with its search tables made once, when the rule is parsed.
///
/// # Examples
///
/// ```
/// use semaffore_rules::Needle;
///
/// let needle = Needle::from("corp");
/// assert!(needle.is_in("a@corp.example") && !needle.is_in("a@example.com"));
/// ```
#[derive(Debug, Clone)]
pub struct Needle(Box<Finder<'static>>);

impl Needle {
    /// Whether `text` holds the needle, in this case of letters. Every text holds the empty needle.
    ///
    /// # Examples
    ///
    /// ```
    /// use semaffore_rules::Needle;
    ///
    /// assert!(Needle::from("").is_in(""));
    /// ```
    #[must_use]
    pub fn is_in(&self, text: &str) -> bool {
        self.0.find(text.as_bytes()).is_some()
    }
}

impl From<&str> for Needle {
    fn from(text: &str) -> Self {
        Self(Box::new(Finder::new(text).into_owned()))
    }
}

impl PartialEq for Needle {
    fn eq(&self, other: &Self) -> bool {
        self.0.needle() == other.0.needle()
    }
}

impl Eq for Needle {}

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

/// The finite decimals of a list literal, sorted and searched by halves as [`StrList`] is; repeats stay.
///
/// Negative zero is normalized to positive zero so binary search matches IEEE equality (`-0.0 == 0.0`).
///
/// # Examples
///
/// ```
/// use semaffore_rules::FloatList;
///
/// let list = FloatList::from(vec![3.5, -0.0, 3.5]);
/// assert!(list.contains(0.0) && list.contains(3.5) && !list.contains(f64::NAN));
/// assert_eq!(list.len(), 3);
/// ```
#[derive(Debug, Clone, PartialEq)]
pub struct FloatList(Box<[f64]>);

impl FloatList {
    /// Whether `item` is in the list (NaN never matches).
    #[must_use]
    pub fn contains(&self, item: f64) -> bool {
        if item.is_nan() {
            return false;
        }
        let target = if item == 0.0 { 0.0 } else { item };
        self.0
            .binary_search_by(|held| held.total_cmp(&target))
            .is_ok()
    }

    /// The number of elements, repeats included.
    #[must_use]
    pub const fn len(&self) -> usize {
        self.0.len()
    }

    /// Whether the list has no element.
    #[must_use]
    pub const fn is_empty(&self) -> bool {
        self.0.is_empty()
    }
}

impl From<Vec<f64>> for FloatList {
    fn from(mut list: Vec<f64>) -> Self {
        for value in &mut list {
            if *value == 0.0 {
                *value = 0.0;
            }
        }
        list.sort_unstable_by(f64::total_cmp);
        Self(list.into_boxed_slice())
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

    /// Top-level attribute names this query reads from [`crate::EvalContext::attribute`], or `None` when the query
    /// can read dynamic or whole-context attributes. `"key"`, `"targetingKey"`, and `"anonymous"` are read from
    /// dedicated fields of [`crate::EvalContext`] and are omitted.
    #[must_use]
    pub fn needed_attributes(&self) -> Option<Vec<&str>> {
        let mut out = Vec::new();
        collect_node_attributes(&self.root, &self.terms, &mut out).then_some(out)
    }
}

pub(crate) fn note_root<'a>(path: &'a [String], out: &mut Vec<&'a str>) {
    let Some(first) = path.first().map(String::as_str) else {
        return;
    };
    if matches!(first, "key" | "targetingKey" | "anonymous") {
        return;
    }
    if !out.contains(&first) {
        out.push(first);
    }
}

fn collect_node_attributes<'a>(
    node: &'a Node,
    terms: &'a [SegmentTerm],
    out: &mut Vec<&'a str>,
) -> bool {
    match node {
        Node::Paren { inner, .. } => collect_node_attributes(inner, terms, out),
        Node::Logical { first, rest } => {
            collect_node_attributes(first, terms, out)
                && rest
                    .iter()
                    .all(|link| collect_node_attributes(&link.operand, terms, out))
        }
        Node::Present(path) | Node::Compare { path, .. } => {
            note_root(path, out);
            true
        }
        Node::Segment(index) => {
            if let Some(term) = terms.get(*index) {
                note_root(&term.path, out);
            }
            true
        }
        Node::JsonLogic(logic) => logic.collect_needed(terms, out),
    }
}
