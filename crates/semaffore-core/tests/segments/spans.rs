//! `client_span` and `sent_span`: the client span of a call to a store.

use std::sync::{Arc, Mutex, PoisonError};

use rstest::rstest;
use semaffore_core::{Attr, Command, Parent, Span, SpanEnd, SpanKind, SpanLink, SpanNames, Trace};

/// What was told to the spans, in order.
#[derive(Clone, Default)]
struct Log(Arc<Mutex<Vec<String>>>);

impl Log {
    fn push(&self, line: String) {
        self.0
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
            .push(line);
    }

    fn lines(&self) -> Vec<String> {
        self.0
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
            .clone()
    }
}

impl Parent for Log {
    fn child(&self, name: &str, kind: SpanKind) -> Box<dyn Span> {
        self.push(format!("child {name} {kind:?}"));
        Box::new(self.clone())
    }

    fn link(&self) -> Option<SpanLink> {
        None
    }
}

impl Span for Log {
    fn finish(&mut self, _: SpanEnd) {}

    fn trace(&self) -> Trace {
        Trace::off()
    }

    fn is_recording(&self) -> bool {
        true
    }

    fn set(&mut self, key: &'static str, value: Attr) {
        self.push(format!("{key} {value:?}"));
    }

    fn set_named(&mut self, _: &str, _: Attr) {}

    fn fail(&mut self, _: &str) {}

    fn ok(&mut self) {}

    fn record_exception(&mut self, _: &str, _: &str) {}
}

const NAMES: SpanNames = SpanNames {
    system: "db",
    members: "Q",
    exists: "E",
    wrapper: Some(["M", "X"]),
};

/// What a span named `operation` of `size` bytes is told.
fn span(operation: &str, size: i64) -> Vec<String> {
    vec![
        format!("child {operation} Client"),
        "db.system Str(\"db\")".to_owned(),
        format!("db.operation Str({operation:?})"),
        format!("db.stmt_size Int({size})"),
    ]
}

/// A lookup of the id `ab` in the key `k`, and the check of the key `kk`, `times` over.
fn commands(times: usize) -> Vec<Command> {
    let pair = [
        Command::Members {
            key: "k".to_owned(),
            ids: vec!["ab".to_owned()],
        },
        Command::Exists {
            key: "kk".to_owned(),
        },
    ];
    pair.into_iter().cycle().take(times).collect()
}

// `want`: whether the span given back is on, and what it is told. The size: the wrapper, then each name with its key and
// ids
#[rstest]
#[case::no_store_names(None, true, 1, (false, vec![]))]
#[case::a_trace_that_is_off(Some(NAMES), false, 1, (false, vec![]))]
#[case::one_command(Some(NAMES), true, 1, (true, span("M Q X", 6)))]
#[case::two_commands(Some(NAMES), true, 2, (true, span("M Q E X", 9)))]
#[case::the_name_stops_at_five_commands(Some(NAMES), true, 6, (true, span("M Q E Q E", 23)))]
fn client_span(
    #[case] names: Option<SpanNames>,
    #[case] on: bool,
    #[case] times: usize,
    #[case] want: (bool, Vec<String>),
) {
    let log = Log::default();
    let trace = if on {
        Trace::on(Arc::new(log.clone()))
    } else {
        Trace::off()
    };
    let commands = commands(times);
    let sent: Vec<&Command> = commands.iter().collect();
    let child = semaffore_core::client_span(&trace, names, &sent);
    assert_eq!((child.is_on(), log.lines()), want);
}

// the size: every word sent, the wrapper included
#[rstest]
#[case::no_store_names(None, vec![])]
#[case::one_command(Some(NAMES), span("M GET X", 8))]
#[case::no_wrapper(
    Some(SpanNames { wrapper: None, ..NAMES }),
    span("GET", 6)
)]
fn sent_span(#[case] names: Option<SpanNames>, #[case] want: Vec<String>) {
    let log = Log::default();
    let trace = Trace::on(Arc::new(log.clone()));
    semaffore_core::sent_span(&trace, names, &[vec!["GET", "key"]]);
    assert_eq!(log.lines(), want);
}
