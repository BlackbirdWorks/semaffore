//! The client spans of the store calls of segment lookups and reads.

use super::Command;
use crate::trace::Attr;
use crate::trace::Child;
use crate::trace::SpanKind;
use crate::trace::Trace;

/// The Valkey client library caps a span name at this many commands.
pub(super) const OPERATION_NAME_LIMIT: usize = 5;

pub(super) fn count(n: impl TryInto<i64>) -> i64 {
    n.try_into().unwrap_or(i64::MAX)
}

pub(super) fn count_u64(n: usize) -> u64 {
    u64::try_from(n).unwrap_or(u64::MAX)
}

/// What a store calls the things it sends, for the client spans of its calls ([`Store::span_names`](super::Store::span_names)).
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct SpanNames {
    /// The `db.system` of the span.
    pub system: &'static str,
    /// The name of a [`Command::Members`].
    pub members: &'static str,
    /// The name of a [`Command::Exists`].
    pub exists: &'static str,
    /// What is sent before and after the commands of a call that is one transaction.
    pub wrapper: Option<[&'static str; 2]>,
}

/// The client span of one call to a store.
///
/// A client span named after the commands, with `db.system`, `db.operation` and `db.stmt_size`, the size of the tokens
/// and never the statement. No span when `names` is `None` or the trace is off.
///
/// # Examples
///
/// ```
/// use semaffore_core::segments::{SpanNames, client_span};
/// use semaffore_core::trace::Trace;
///
/// let names = SpanNames { system: "mine", members: "Query", exists: "GetItem", wrapper: None };
/// // a trace that is off records nothing
/// let span = client_span(&Trace::off(), Some(names), &[]);
/// assert!(!span.is_on());
/// ```
pub fn client_span(trace: &Trace, names: Option<SpanNames>, commands: &[&Command]) -> Child {
    let Some(store) = names.filter(|_| trace.is_on()) else {
        return Child::default();
    };
    let names: Vec<&str> = commands
        .iter()
        .map(|command| match **command {
            Command::Members { .. } => store.members,
            Command::Exists { .. } => store.exists,
        })
        .collect();
    // what was sent: the wrapper around the commands of an atomic call, the name capped at 5 commands
    let mut sent: Vec<&str> = Vec::with_capacity(names.len().saturating_add(2));
    sent.extend(store.wrapper.map(|[open, _]| open));
    sent.extend(names.iter().copied());
    sent.extend(store.wrapper.map(|[_, close]| close));
    let operation = sent
        .iter()
        .take(OPERATION_NAME_LIMIT)
        .copied()
        .collect::<Vec<_>>()
        .join(" ");
    let wrapper: usize = store
        .wrapper
        .map_or(0, |[open, close]| open.len().saturating_add(close.len()));
    let size: usize = commands
        .iter()
        .zip(&names)
        .map(|(command, name)| {
            name.len().saturating_add(match *command {
                Command::Members { key, ids } => ids
                    .iter()
                    .fold(key.len(), |sum, id| sum.saturating_add(id.len())),
                Command::Exists { key } => key.len(),
            })
        })
        .fold(wrapper, usize::saturating_add);
    let mut span = trace.child(&operation, SpanKind::Client);
    span.set("db.system", Attr::Str(store.system.to_owned()));
    span.set("db.operation", Attr::Str(operation));
    span.set("db.stmt_size", Attr::Int(count(size)));
    span
}

/// The client span of one send of background work: `commands` are the words of each command sent, and the name and
/// the size are those of the request path ([`client_span`]).
///
/// ```
/// use semaffore_core::segments::{SpanNames, sent_span};
/// use semaffore_core::trace::Trace;
///
/// let names = SpanNames { system: "mine", members: "Query", exists: "GetItem", wrapper: None };
/// let span = sent_span(&Trace::off(), Some(names), &[vec!["GetItem", "key"]]);
/// assert!(!span.is_on());
/// ```
pub fn sent_span(trace: &Trace, names: Option<SpanNames>, commands: &[Vec<&str>]) -> Child {
    let Some(store) = names.filter(|_| trace.is_on()) else {
        return Child::default();
    };
    let around: &[&str] = store.wrapper.as_ref().map_or(&[], |wrapper| wrapper);
    let names = commands.iter().filter_map(|words| words.first().copied());
    let operation = around
        .iter()
        .take(1)
        .copied()
        .chain(names)
        .chain(around.iter().skip(1).copied())
        .take(OPERATION_NAME_LIMIT)
        .collect::<Vec<_>>()
        .join(" ");
    let size = commands
        .iter()
        .flatten()
        .chain(around)
        .map(|word| word.len())
        .fold(0, usize::saturating_add);
    let mut span = trace.child(&operation, SpanKind::Client);
    span.set("db.system", Attr::Str(store.system.to_owned()));
    span.set("db.operation", Attr::Str(operation));
    span.set("db.stmt_size", Attr::Int(count(size)));
    span
}
