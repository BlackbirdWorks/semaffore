//! The spans of the core, against a tracer that writes down what it is told. `Span`, `Parent` and `Tracer` are ports
//! the caller implements and have no table.

use std::sync::{Arc, Mutex, PoisonError};
use std::time::Duration;

use rstest::rstest;
use semaffore_core::{
    Attr, BackgroundSpan, CallTimer, Calls, Child, Component, HeaderLookup, Parent, PassTrace,
    ServerStart, SharedTracer, Span, SpanEnd, SpanKind, SpanLink, TimedCall, Trace, Tracer,
};

/// What was told to the spans of one rig, in order.
#[derive(Clone, Default)]
struct Log(Arc<Mutex<Vec<String>>>);

impl Log {
    fn push(&self, line: impl Into<String>) {
        self.0
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
            .push(line.into());
    }

    fn lines(&self) -> Vec<String> {
        self.0
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
            .clone()
    }
}

struct Told {
    log: Log,
    recording: bool,
}

impl Told {
    fn boxed(log: &Log, recording: bool) -> Box<dyn Span> {
        Box::new(Self {
            log: log.clone(),
            recording,
        })
    }
}

impl Span for Told {
    fn finish(&mut self, _: SpanEnd) {
        self.log.push("finish");
    }

    fn trace(&self) -> Trace {
        Trace::on(Arc::new(Root(self.log.clone())))
    }

    fn is_recording(&self) -> bool {
        self.recording
    }

    fn set(&mut self, key: &'static str, value: Attr) {
        self.log.push(format!("set {key} {value:?}"));
    }

    fn set_named(&mut self, key: &str, value: Attr) {
        self.log.push(format!("named {key} {value:?}"));
    }

    fn fail(&mut self, description: &str) {
        self.log.push(format!("fail {description}"));
    }

    fn ok(&mut self) {
        self.log.push("ok");
    }

    fn record_exception(&mut self, exception_type: &str, message: &str) {
        self.log
            .push(format!("exception {exception_type} {message}"));
    }
}

const fn a_link() -> Option<SpanLink> {
    SpanLink::new([1; 16], [2; 8], 1)
}

struct Root(Log);

impl Parent for Root {
    fn child(&self, name: &str, kind: SpanKind) -> Box<dyn Span> {
        self.0.push(format!("child {name} {kind:?}"));
        Told::boxed(&self.0, true)
    }

    fn link(&self) -> Option<SpanLink> {
        a_link()
    }
}

struct Recorder(Log);

impl Tracer for Recorder {
    fn trusted_caller(&self) -> bool {
        false
    }

    fn skips(&self, _: &str) -> bool {
        false
    }

    fn server(&self, _: &ServerStart<'_>) -> Box<dyn Span> {
        Told::boxed(&self.0, true)
    }

    fn background(&self, component: Component, operation: &str) -> Box<dyn Span> {
        self.0
            .push(format!("start {} {operation}", component.name()));
        Told::boxed(&self.0, true)
    }
}

fn tracer(log: &Log) -> SharedTracer {
    Arc::new(Recorder(log.clone()))
}

fn on(log: &Log) -> Trace {
    Trace::on(Arc::new(Root(log.clone())))
}

/// A child of a span that records, or of none.
fn child_of(log: &Log, traced: bool) -> Child {
    let trace = if traced { on(log) } else { Trace::off() };
    trace.child("c", SpanKind::Internal)
}

/// What the child was told, after the line of its start.
fn told_to_child(log: &Log, traced: bool, tell: fn(&mut Child)) -> Vec<String> {
    let mut child = child_of(log, traced);
    tell(&mut child);
    log.lines().into_iter().skip(1).collect()
}

#[rstest]
#[case::flag_source(Component::FlagSource, "flagsource")]
#[case::exporter(Component::Exporter, "exporter")]
#[case::segments(Component::Segments, "segments")]
#[case::config_sync(Component::ConfigSync, "configsync")]
#[case::schedule(Component::Schedule, "schedule")]
fn name(#[case] component: Component, #[case] want: &str) {
    assert_eq!(component.name(), want);
}

#[rstest]
#[case::whole([1; 16], [2; 8], true)]
#[case::no_trace_id([0; 16], [2; 8], false)]
#[case::no_span_id([1; 16], [0; 8], false)]
fn new(#[case] trace_id: [u8; 16], #[case] span_id: [u8; 8], #[case] made: bool) {
    assert_eq!(SpanLink::new(trace_id, span_id, 1).is_some(), made);
}

#[rstest]
#[case::as_given([7; 16])]
#[case::only_the_last_byte_set(128_u128.to_be_bytes())]
fn trace_id(#[case] id: [u8; 16]) {
    let got = SpanLink::new(id, [2; 8], 1).map(SpanLink::trace_id);
    assert_eq!(got, Some(id));
}

#[rstest]
#[case::as_given([7; 8])]
#[case::only_the_last_byte_set(128_u64.to_be_bytes())]
fn span_id(#[case] id: [u8; 8]) {
    let got = SpanLink::new([1; 16], id, 1).map(SpanLink::span_id);
    assert_eq!(got, Some(id));
}

#[rstest]
#[case::sampled(1)]
#[case::not_sampled(0)]
fn trace_flags(#[case] flags: u8) {
    let got = SpanLink::new([1; 16], [2; 8], flags).map(SpanLink::trace_flags);
    assert_eq!(got, Some(flags));
}

#[rstest]
#[case::no_header_at_all("accept")]
#[case::nor_an_empty_name("")]
fn header(#[case] name: &str) {
    assert_eq!(().header(name), None);
}

#[rstest]
#[case::is_not_on(Trace::off())]
#[case::as_the_default(Trace::default())]
fn off(#[case] trace: Trace) {
    assert_eq!((trace.is_on(), trace.link()), (false, None));
}

#[rstest]
#[case::is_on("c")]
#[case::whatever_the_name("")]
fn trace_on(#[case] name: &str) {
    let log = Log::default();
    let trace = on(&log);
    let child = trace.child(name, SpanKind::Client);
    assert_eq!((trace.is_on(), child.is_on()), (true, true));
    assert_eq!(log.lines(), [format!("child {name} Client")]);
}

#[rstest]
#[case::traced(true)]
#[case::not_traced(false)]
fn is_on(#[case] traced: bool) {
    let log = Log::default();
    let trace = if traced { on(&log) } else { Trace::off() };
    assert_eq!(trace.is_on(), traced);
    assert_eq!(child_of(&log, traced).is_on(), traced);
}

#[rstest]
#[case::the_parents(true, a_link())]
#[case::none_when_off(false, None)]
fn link(#[case] traced: bool, #[case] want: Option<SpanLink>) {
    let trace = if traced {
        on(&Log::default())
    } else {
        Trace::off()
    };
    assert_eq!(trace.link(), want);
}

#[rstest]
#[case::traced(true, &["child c Internal"])]
#[case::not_traced(false, &[])]
fn child(#[case] traced: bool, #[case] want: &[&str]) {
    let log = Log::default();
    let _child = child_of(&log, traced);
    assert_eq!(log.lines(), want);
}

#[rstest]
#[case::traced(true)]
#[case::not_traced(false)]
fn trace(#[case] traced: bool) {
    let log = Log::default();
    assert_eq!(child_of(&log, traced).trace().is_on(), traced);
}

#[rstest]
#[case::traced(true, &["set k Int(1)"])]
#[case::not_traced(false, &[])]
fn set(#[case] traced: bool, #[case] want: &[&str]) {
    let told = told_to_child(&Log::default(), traced, |child| {
        child.set("k", Attr::Int(1));
    });
    assert_eq!(told, want);
}

#[rstest]
#[case::traced(true, &["named k Bool(true)"])]
#[case::not_traced(false, &[])]
fn set_named(#[case] traced: bool, #[case] want: &[&str]) {
    let told = told_to_child(&Log::default(), traced, |child| {
        child.set_named("k", Attr::Bool(true));
    });
    assert_eq!(told, want);
}

#[rstest]
#[case::traced(true, &["set k Int(2)"])]
#[case::not_traced(false, &[])]
fn set_with(#[case] traced: bool, #[case] want: &[&str]) {
    let told = told_to_child(&Log::default(), traced, |child| {
        child.set_with("k", || Attr::Int(2));
    });
    assert_eq!(told, want);
}

#[rstest]
#[case::traced(true, &["fail broken"])]
#[case::not_traced(false, &[])]
fn fail(#[case] traced: bool, #[case] want: &[&str]) {
    let told = told_to_child(&Log::default(), traced, |child| child.fail("broken"));
    assert_eq!(told, want);
}

#[rstest]
#[case::traced(true, &["ok"])]
#[case::not_traced(false, &[])]
fn ok(#[case] traced: bool, #[case] want: &[&str]) {
    let told = told_to_child(&Log::default(), traced, Child::ok);
    assert_eq!(told, want);
}

#[rstest]
#[case::traced(true, &["exception kind words"])]
#[case::not_traced(false, &[])]
fn record_exception(#[case] traced: bool, #[case] want: &[&str]) {
    let told = told_to_child(&Log::default(), traced, |child| {
        child.record_exception("kind", "words");
    });
    assert_eq!(told, want);
}

#[derive(Debug)]
struct Still;

impl CallTimer for Still {
    fn now(&self) -> Duration {
        Duration::ZERO
    }

    fn ran(&self, _: &TimedCall<'_>, _: Duration) {}
}

fn timer_of(set: bool) -> Calls {
    let calls = Calls::default();
    if set {
        calls.set(Arc::new(Still));
    }
    calls
}

#[rstest]
#[case::the_timer_is_not_set_yet(false)]
#[case::with_one_set(true)]
fn timed_by(#[case] set: bool) {
    let pass = PassTrace::timed_by(timer_of(set));
    assert_eq!(pass.calls().timer().is_some(), set);
}

#[rstest]
#[case::none_by_default(PassTrace::default(), false)]
#[case::the_one_it_was_made_with(PassTrace::timed_by(timer_of(true)), true)]
fn calls(#[case] pass: PassTrace, #[case] timed: bool) {
    assert_eq!(pass.calls().timer().is_some(), timed);
}

#[rstest]
#[case::the_flag_source_pass(Component::FlagSource, (true, false))]
#[case::the_segments_pass(Component::Segments, (false, true))]
#[case::another_component(Component::Exporter, (false, false))]
fn current(#[case] component: Component, #[case] want: (bool, bool)) {
    let pass = PassTrace::default();
    let followed = pass.follow(tracer(&Log::default()));
    let mut span = followed.background(component, "poll");
    let got = (pass.current().is_on(), pass.current_segments().is_on());
    assert_eq!(got, want);
    span.finish(SpanEnd::default());
    assert!(!pass.current().is_on(), "the pass has ended");
}

#[rstest]
#[case::no_pass_is_open(PassTrace::default())]
#[case::also_for_a_timed_one(PassTrace::timed_by(Calls::default()))]
fn current_segments(#[case] pass: PassTrace) {
    assert!(!pass.current_segments().is_on());
}

#[rstest]
#[case::the_spans_are_the_tracers(Component::Schedule, &["start schedule tick", "finish"])]
#[case::also_of_a_pass(Component::FlagSource, &["start flagsource tick", "finish"])]
fn follow(#[case] component: Component, #[case] want: &[&str]) {
    let log = Log::default();
    let followed = PassTrace::default().follow(tracer(&log));
    followed
        .background(component, "tick")
        .finish(SpanEnd::default());
    assert_eq!(log.lines(), want);
}

fn background(log: &Log, traced: bool) -> BackgroundSpan {
    let used = traced.then(|| tracer(log));
    BackgroundSpan::start(used.as_ref(), Component::Exporter, "flush", "not flushed")
}

#[rstest]
#[case::traced(true, &["start exporter flush"])]
#[case::without_a_tracer(false, &[])]
fn start(#[case] traced: bool, #[case] want: &[&str]) {
    let log = Log::default();
    let span = background(&log, traced);
    assert_eq!(log.lines(), want);
    drop(span);
}

#[rstest]
#[case::a_tracer_without_links_starts_as_without(
    a_link(),
    true,
    &["start configsync check", "finish"]
)]
#[case::with_no_link(None, true, &["start configsync check", "finish"])]
#[case::nothing_without_a_tracer(a_link(), false, &[])]
fn start_linked(#[case] link: Option<SpanLink>, #[case] traced: bool, #[case] want: &[&str]) {
    let log = Log::default();
    let recording = traced.then(|| tracer(&log));
    let links: Vec<SpanLink> = link.into_iter().collect();
    let span = BackgroundSpan::start_linked(
        recording.as_ref(),
        Component::ConfigSync,
        "check",
        &links,
        "not checked",
    );
    drop(span);
    assert_eq!(log.lines(), want);
}

#[rstest]
#[case::traced(true)]
#[case::not_traced(false)]
fn is_recording(#[case] traced: bool) {
    assert_eq!(background(&Log::default(), traced).is_recording(), traced);
}

#[rstest]
#[case::traced(true)]
#[case::not_traced(false)]
fn background_trace(#[case] traced: bool) {
    assert_eq!(background(&Log::default(), traced).trace().is_on(), traced);
}

#[rstest]
#[case::traced(true, &["start exporter flush", "set k Int(1)", "finish"])]
#[case::not_traced(false, &[])]
fn background_set(#[case] traced: bool, #[case] want: &[&str]) {
    let log = Log::default();
    let mut span = background(&log, traced);
    span.set("k", Attr::Int(1));
    drop(span);
    assert_eq!(log.lines(), want);
}

#[rstest]
#[case::traced(true, &["start exporter flush", "set k Int(2)", "finish"])]
#[case::not_traced(false, &[])]
fn background_set_with(#[case] traced: bool, #[case] want: &[&str]) {
    let log = Log::default();
    let mut span = background(&log, traced);
    span.set_with("k", || Attr::Int(2));
    drop(span);
    assert_eq!(log.lines(), want);
}

#[rstest]
#[case::with_its_own_words(true, &["start exporter flush", "fail timed out", "finish"])]
#[case::not_traced(false, &[])]
fn finish_failed(#[case] traced: bool, #[case] want: &[&str]) {
    let log = Log::default();
    background(&log, traced).finish_failed("timed out");
    assert_eq!(log.lines(), want);
}

#[rstest]
#[case::well(false, &["start exporter flush", "finish"])]
#[case::failed(true, &["start exporter flush", "fail not flushed", "finish"])]
fn finish(#[case] failed: bool, #[case] want: &[&str]) {
    let log = Log::default();
    background(&log, true).finish(failed);
    assert_eq!(log.lines(), want);
}

#[rstest]
#[case::of_a_link(a_link(), false)]
#[case::of_none(None, true)]
fn ids_span(#[case] link: Option<SpanLink>, #[case] none: bool) {
    // a subscriber, so that a span that is made is not disabled
    let _logs = semaffore_testhelpers::capture_logs();
    assert_eq!(semaffore_core::ids_span(link).is_none(), none);
}
