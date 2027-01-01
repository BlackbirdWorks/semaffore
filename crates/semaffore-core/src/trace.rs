//! The tracing port: what the relay tells a tracer, and nothing about OpenTelemetry.
//!
//! Go to Rust map: `pkgs/tracing` (`Background`, `RequestSpanOptions`, the `semaphore.work` and `semaphore.component`
//! attributes) and the server span of the `huma-middleware` tracing package. The adapter crate `semaffore-otel`
//! implements [`Tracer`]; with no tracer configured nobody holds a [`Tracer`] and nothing here is called.

use parking_lot::Mutex;
use std::collections::HashMap;
use std::net::SocketAddr;
use std::sync::Arc;
use std::sync::OnceLock;
use std::sync::atomic::{AtomicU64, Ordering};

/// The part of the relay that does background work (`semaphore.component`, Go `tracing.Component*`).
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Component {
    /// Flag source passes (Go `ComponentFlagSource`).
    FlagSource,
    /// Usage exporter flushes (Go `ComponentExporter`).
    Exporter,
    /// Segment snapshot refresh, version check, and held-set refresh (Go `ComponentSegments`).
    Segments,
    /// The check of the sources that a client behind the served configuration asks for.
    ConfigSync,
    /// The tick of the changes that time makes (Go `ComponentSchedule`).
    Schedule,
}

impl Component {
    /// The attribute value and the first word of the span name.
    ///
    /// # Examples
    ///
    /// ```
    /// use semaffore_core::Component;
    ///
    /// assert_eq!(Component::FlagSource.name(), "flagsource");
    /// assert_eq!(Component::Exporter.name(), "exporter");
    /// assert_eq!(Component::Segments.name(), "segments");
    /// ```
    #[must_use]
    pub const fn name(self) -> &'static str {
        match self {
            Self::FlagSource => "flagsource",
            Self::Exporter => "exporter",
            Self::Segments => "segments",
            Self::ConfigSync => "configsync",
            Self::Schedule => "schedule",
        }
    }
}

/// Validated trace context identifier for linking background work to a triggering span.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub struct SpanLink {
    trace_id: [u8; 16],
    span_id: [u8; 8],
    trace_flags: u8,
}

impl SpanLink {
    /// Construct a link from W3C trace/span IDs and flags; returns `None` when either ID is all zeros.
    ///
    /// # Examples
    ///
    /// ```
    /// use semaffore_core::SpanLink;
    ///
    /// assert!(SpanLink::new([0; 16], [1; 8], 1).is_none());
    /// assert!(SpanLink::new([1; 16], [0; 8], 1).is_none());
    /// let link = SpanLink::new([1; 16], [2; 8], 1).unwrap();
    /// assert_eq!(link.trace_id(), [1; 16]);
    /// assert_eq!(link.span_id(), [2; 8]);
    /// assert_eq!(link.trace_flags(), 1);
    /// ```
    #[must_use]
    pub const fn new(trace_id: [u8; 16], span_id: [u8; 8], trace_flags: u8) -> Option<Self> {
        if u128::from_be_bytes(trace_id) == 0 || u64::from_be_bytes(span_id) == 0 {
            return None;
        }
        Some(Self {
            trace_id,
            span_id,
            trace_flags,
        })
    }

    /// 16-byte trace ID.
    #[must_use]
    pub const fn trace_id(self) -> [u8; 16] {
        self.trace_id
    }

    /// 8-byte span ID.
    #[must_use]
    pub const fn span_id(self) -> [u8; 8] {
        self.span_id
    }

    /// W3C trace flags byte.
    #[must_use]
    pub const fn trace_flags(self) -> u8 {
        self.trace_flags
    }
}

/// What the tracer is told when a server span starts. No key, query string, body or context value is in it.
#[derive(Debug, Clone, Copy)]
pub struct ServerStart<'a> {
    /// The request method as the client wrote it.
    pub method: &'a str,
    /// The route template (`/ofrep/v1/evaluate/flags/{flagKey}`), none when no route matched.
    pub route: Option<&'static str>,
    /// The request path, without the query string.
    pub path: &'a str,
    /// The `Host` of the request.
    pub host: &'a str,
    /// The peer of the connection.
    pub peer: Option<SocketAddr>,
    /// The client address when the caller may be believed (the right-most `X-Forwarded-For` entry), else none.
    pub client: Option<&'a str>,
    /// The `User-Agent`.
    pub user_agent: Option<&'a str>,
    /// The HTTP version, as `1.1`.
    pub http_version: &'static str,
    /// Whether the request came over TLS, which the relay ended (the `url.scheme` is then `https`).
    pub tls: bool,
    /// The headers of the request, for the trace context that the caller sends in the configured format.
    pub headers: &'a dyn HeaderLookup,
}

/// The headers of a request by name, whatever their letter case. A tracer reads the trace context alone from them.
pub trait HeaderLookup: std::fmt::Debug {
    /// The first value of the header `name`, when it is text.
    fn header(&self, name: &str) -> Option<&str>;
}

/// A request without headers.
impl HeaderLookup for () {
    fn header(&self, _name: &str) -> Option<&str> {
        None
    }
}

/// How a span ended.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub struct SpanEnd {
    /// The HTTP status that was sent, for a server span.
    pub status: Option<u16>,
    /// The work failed (a panic, or a pass with failures); a server span derives it from the status.
    pub failed: bool,
    /// The bytes read from the request body, for a server span (recorded when more than 0).
    pub request_body: u64,
    /// The bytes written as the response body, for a server span (recorded when more than 0).
    pub response_body: u64,
}

/// The kind of a child span.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum SpanKind {
    /// Work inside the relay (Go `SpanKindInternal`, the default).
    Internal,
    /// A call to another service (Go `SpanKindClient`).
    Client,
}

/// The value of a span attribute. Only plain values: no context, key or identifier of a request goes here.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum Attr {
    /// Text.
    Str(String),
    /// A whole number.
    Int(i64),
    /// A flag.
    Bool(bool),
    /// A list of texts.
    Strs(Vec<String>),
    /// A number with a fraction, as its bits (so that the value stays `Eq`).
    Float(u64),
}

/// One open span. Dropping it ends the span; [`Span::finish`] ends it with an outcome.
pub trait Span: Send {
    /// End the span with this outcome; a second call is ignored.
    fn finish(&mut self, end: SpanEnd);

    /// The handle that starts children of this span.
    fn trace(&self) -> Trace;

    /// Whether the span records (Go `Span.IsRecording`): a sampler that dropped the trace leaves a span that does not.
    /// A span that cannot tell records.
    fn is_recording(&self) -> bool {
        true
    }

    /// Set an attribute.
    fn set(&mut self, key: &'static str, value: Attr);

    /// Set an attribute whose name the operator chose (a header or metadata key of `spanAttributes`).
    fn set_named(&mut self, key: &str, value: Attr) {
        let _ = (key, value);
    }

    /// Set the status to error with this description (a fixed text: no key, id or credential).
    fn fail(&mut self, description: &str);

    /// Set the status to ok (Go `codes.Ok`).
    fn ok(&mut self);

    /// Validated link context of this span, if supported and valid.
    fn link(&self) -> Option<SpanLink> {
        None
    }

    /// Record an exception event on this span when it is recording (no secret or user data).
    fn record_exception(&mut self, exception_type: &str, message: &str) {
        let _ = (exception_type, message);
    }
}

/// What starts a child span: the open span of a request or of another child.
pub trait Parent: Send + Sync {
    /// Start a child of the span, ended when the child is dropped.
    fn child(&self, name: &str, kind: SpanKind) -> Box<dyn Span>;

    /// Validated link context of the parent span, if supported and valid.
    fn link(&self) -> Option<SpanLink> {
        None
    }
}

/// The handle that a call path carries to start child spans.
///
/// It is passed explicitly: no thread-local, no `tracing` span ([`PassTrace`] hands the one of a flag source or segment pass to
/// the sources, whose port takes none). With tracing off it holds nothing, and [`Trace::child`]
/// creates and allocates nothing.
#[derive(Clone, Default)]
pub struct Trace(Option<Arc<dyn Parent>>);

impl std::fmt::Debug for Trace {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_tuple("Trace").field(&self.0.is_some()).finish()
    }
}

impl Trace {
    /// The handle of no tracing.
    ///
    /// # Examples
    ///
    /// ```
    /// use semaffore_core::{SpanKind, Trace};
    ///
    /// let trace = Trace::off();
    /// assert!(!trace.is_on());
    /// assert!(!trace.child("flagEvaluation", SpanKind::Internal).is_on());
    /// ```
    #[must_use]
    pub const fn off() -> Self {
        Self(None)
    }

    /// The handle on a parent (the adapter makes it).
    #[must_use]
    pub fn on(parent: Arc<dyn Parent>) -> Self {
        Self(Some(parent))
    }

    /// Whether a child would be recorded; guard the building of a name or an attribute with it.
    #[must_use]
    pub const fn is_on(&self) -> bool {
        self.0.is_some()
    }

    /// Validated link context for linking background work to this span.
    #[must_use]
    pub fn link(&self) -> Option<SpanLink> {
        self.0.as_ref().and_then(|parent| parent.link())
    }

    /// Start a child span; a no-op value when tracing is off.
    #[must_use]
    pub fn child(&self, name: &str, kind: SpanKind) -> Child {
        Child(self.0.as_ref().map(|parent| parent.child(name, kind)))
    }
}

/// A child span, or nothing. Dropping it ends the span.
#[derive(Default)]
pub struct Child(Option<Box<dyn Span>>);

impl Child {
    /// Whether the span records: there is one, and the sampler did not drop it.
    #[must_use]
    pub fn is_on(&self) -> bool {
        self.0.as_ref().is_some_and(|span| span.is_recording())
    }

    /// The handle for the children of this span.
    #[must_use]
    pub fn trace(&self) -> Trace {
        self.0.as_ref().map_or_else(Trace::off, |span| span.trace())
    }

    /// Set an attribute.
    pub fn set(&mut self, key: &'static str, value: Attr) {
        if let Some(span) = self.0.as_mut() {
            span.set(key, value);
        }
    }

    /// Set an attribute whose name the operator chose.
    pub fn set_named(&mut self, key: &str, value: Attr) {
        if let Some(span) = self.0.as_mut() {
            span.set_named(key, value);
        }
    }

    /// Set an attribute whose value is built only when the span records.
    pub fn set_with(&mut self, key: &'static str, value: impl FnOnce() -> Attr) {
        if let Some(span) = self.0.as_mut().filter(|span| span.is_recording()) {
            span.set(key, value());
        }
    }

    /// Set the status to error.
    pub fn fail(&mut self, description: &str) {
        if let Some(span) = self.0.as_mut() {
            span.fail(description);
        }
    }

    /// Set the status to ok.
    pub fn ok(&mut self) {
        if let Some(span) = self.0.as_mut() {
            span.ok();
        }
    }

    /// Record an exception event on this child span when it is recording.
    pub fn record_exception(&mut self, exception_type: &str, message: &str) {
        if let Some(span) = self.0.as_mut() {
            span.record_exception(exception_type, message);
        }
    }
}

/// The tracer the relay starts spans on.
pub trait Tracer: Send + Sync {
    /// Whether the caller is trusted: its `traceparent` is the parent, and `X-Forwarded-For` names the client
    /// (`observability.tracing.trustedCaller`).
    fn trusted_caller(&self) -> bool;

    /// Whether a request path starts no trace (`observability.tracing.skipPaths`).
    fn skips(&self, path: &str) -> bool;

    /// Start the server span of a request (`semaphore.work = request`).
    fn server(&self, start: &ServerStart<'_>) -> Box<dyn Span>;

    /// Start the root span of one pass of background work, named `<component> <operation>`, in a new trace and never
    /// under a request (`semaphore.work = background`).
    fn background(&self, component: Component, operation: &str) -> Box<dyn Span>;

    /// Start the root span of a dial the relay makes in the background: kind client, under no other span and with no
    /// `semaphore.work` (Go `valkeyotel` `valkey.dial`). `None` when this tracer has no such span.
    fn dial(&self, name: &'static str) -> Option<Box<dyn Span>> {
        let _ = name;
        None
    }

    /// Start a background root span with span links to triggering requests (Go `tracing.Background` with `WithLinks`).
    fn background_linked(
        &self,
        component: Component,
        operation: &str,
        links: &[SpanLink],
    ) -> Box<dyn Span> {
        let _ = links;
        self.background(component, operation)
    }
}

/// A tracer shared by the parts that start spans.
pub type SharedTracer = Arc<dyn Tracer>;

/// The trace of the flag source pass that is running, for the source adapters.
///
/// The source port carries no [`Trace`] (Go passes `ctx`), so the calls of a store read it from here to be children of
/// `flagsource poll`.
///
/// Passes of different places run at the same time, each in its own task, so the value is kept by task: a call reads
/// the pass of the task that makes it. Outside a pass it is [`Trace::off`].
///
/// # Examples
///
/// ```
/// use semaffore_core::PassTrace;
///
/// assert!(!PassTrace::default().current().is_on());
/// ```
#[derive(Debug, Clone, Default)]
pub struct PassTrace {
    open: Arc<Mutex<OpenPasses>>,
    next: Arc<AtomicU64>,
    calls: crate::calls::Calls,
    roots: Roots,
}

/// The tracer that [`PassTrace::follow`] was given, for the calls that no pass holds.
#[derive(Clone, Default)]
struct Roots(Arc<OnceLock<SharedTracer>>);

impl std::fmt::Debug for Roots {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("Roots").finish_non_exhaustive()
    }
}

tokio::task_local! {
    // the task of the pass that the work of this task is done for
    static PASS_TASK: Option<tokio::task::Id>;
}

/// The task whose pass the running work belongs to.
fn pass_task() -> Option<tokio::task::Id> {
    PASS_TASK
        .try_with(|task| *task)
        .unwrap_or_else(|_| tokio::task::try_id())
}

impl PassTrace {
    /// `work`, for a task of its own, still under the pass of the task that calls this.
    ///
    /// # Examples
    ///
    /// ```
    /// use semaffore_core::PassTrace;
    ///
    /// # tokio::runtime::Builder::new_current_thread().build().unwrap().block_on(async {
    /// let task = tokio::spawn(PassTrace::of_this_pass(async { 1 }));
    /// assert_eq!(task.await.unwrap(), 1);
    /// # });
    /// ```
    pub fn of_this_pass<F: Future>(work: F) -> impl Future<Output = F::Output> {
        PASS_TASK.scope(pass_task(), work)
    }
}

/// The open root spans of each task, the oldest first: a connection pass of the segments has two at once, and its one
/// pipelined call is told under the first.
type OpenPasses = HashMap<Option<tokio::task::Id>, Vec<(u64, Component, Trace)>>;

impl PassTrace {
    /// A handle of its own whose calls are told to `calls`: its stores are timed, and no pass is followed.
    ///
    /// ```
    /// use semaffore_core::Calls;
    /// use semaffore_core::PassTrace;
    ///
    /// assert!(PassTrace::timed_by(Calls::default()).calls().timer().is_none());
    /// ```
    #[must_use]
    pub fn timed_by(calls: crate::calls::Calls) -> Self {
        Self {
            calls,
            ..Self::default()
        }
    }

    /// The timer of the calls of the stores that hold this handle: they are the ones that trace under it.
    #[must_use]
    pub const fn calls(&self) -> &crate::calls::Calls {
        &self.calls
    }

    /// The handle that starts children of the pass of this task.
    #[must_use]
    pub fn current(&self) -> Trace {
        self.of(Component::FlagSource)
    }

    /// The handle that starts children of the segment pass of this task; off outside one.
    ///
    /// # Examples
    ///
    /// ```
    /// use semaffore_core::PassTrace;
    ///
    /// assert!(!PassTrace::default().current_segments().is_on());
    /// ```
    #[must_use]
    pub fn current_segments(&self) -> Trace {
        self.of(Component::Segments)
    }

    fn of(&self, component: Component) -> Trace {
        self.open
            .lock()
            .get(&pass_task())
            .and_then(|open| open.iter().find(|(_, of, _)| *of == component))
            .map_or_else(Trace::off, |(_, _, trace)| trace.clone())
    }

    /// A client span that is the root of a trace of its own, for a call that belongs to no pass: the start-up check of
    /// a store (Go: the span of the SDK under a context with no span). Off until [`PassTrace::follow`] has a tracer.
    ///
    /// # Examples
    ///
    /// ```
    /// use semaffore_core::PassTrace;
    ///
    /// assert!(!PassTrace::default().root_client("S3.HeadBucket").is_on());
    /// ```
    #[must_use]
    pub fn root_client(&self, name: &'static str) -> Child {
        Child(self.roots.0.get().and_then(|tracer| tracer.dial(name)))
    }

    /// `tracer` for the loader whose passes this value follows: the same spans, and the flag source root span is the
    /// one of [`PassTrace::current`] while it is open.
    #[must_use]
    pub fn follow(&self, tracer: SharedTracer) -> SharedTracer {
        // one tracer for the life of the relay: every loader follows the same one
        let _ = self.roots.0.set(Arc::clone(&tracer));
        Arc::new(Following {
            tracer,
            pass: self.clone(),
        })
    }
}

struct Following {
    tracer: SharedTracer,
    pass: PassTrace,
}

impl Following {
    fn hold(&self, component: Component, span: Box<dyn Span>) -> Box<dyn Span> {
        match component {
            Component::FlagSource | Component::Segments => {
                let task = tokio::task::try_id();
                let id = self.pass.next.fetch_add(1, Ordering::Relaxed);
                self.pass
                    .open
                    .lock()
                    .entry(task)
                    .or_default()
                    .push((id, component, span.trace()));
                Box::new(PassSpan {
                    span,
                    task,
                    id,
                    pass: self.pass.clone(),
                })
            }
            Component::Exporter | Component::ConfigSync | Component::Schedule => span,
        }
    }
}

impl Tracer for Following {
    fn trusted_caller(&self) -> bool {
        self.tracer.trusted_caller()
    }

    fn skips(&self, path: &str) -> bool {
        self.tracer.skips(path)
    }

    fn server(&self, start: &ServerStart<'_>) -> Box<dyn Span> {
        self.tracer.server(start)
    }

    fn background(&self, component: Component, operation: &str) -> Box<dyn Span> {
        self.hold(component, self.tracer.background(component, operation))
    }

    fn background_linked(
        &self,
        component: Component,
        operation: &str,
        links: &[SpanLink],
    ) -> Box<dyn Span> {
        let span = self.tracer.background_linked(component, operation, links);
        self.hold(component, span)
    }
}

/// The root span of a pass: ending or dropping it clears the [`PassTrace`].
struct PassSpan {
    span: Box<dyn Span>,
    task: Option<tokio::task::Id>,
    id: u64,
    pass: PassTrace,
}

impl PassSpan {
    fn clear(&self) {
        let mut open = self.pass.open.lock();
        if let Some(passes) = open.get_mut(&self.task) {
            passes.retain(|(id, _, _)| *id != self.id);
            if passes.is_empty() {
                open.remove(&self.task);
            }
        }
    }
}

impl Span for PassSpan {
    fn finish(&mut self, end: SpanEnd) {
        self.clear();
        self.span.finish(end);
    }

    fn trace(&self) -> Trace {
        self.span.trace()
    }

    fn is_recording(&self) -> bool {
        self.span.is_recording()
    }

    fn set(&mut self, key: &'static str, value: Attr) {
        self.span.set(key, value);
    }

    fn fail(&mut self, description: &str) {
        self.span.fail(description);
    }

    fn ok(&mut self) {
        self.span.ok();
    }

    fn link(&self) -> Option<SpanLink> {
        self.span.link()
    }

    fn record_exception(&mut self, exception_type: &str, message: &str) {
        self.span.record_exception(exception_type, message);
    }
}

impl Drop for PassSpan {
    fn drop(&mut self) {
        self.clear();
    }
}

/// RAII handle for a background root span.
///
/// Dropping it during a panic unwind records a redacted `exception` event and ends the span with
/// `error_description` (matching Go `panicguard.Call` followed by a failed span end). Dropping it
/// normally without calling [`BackgroundSpan::finish`] (for example when a shutdown cancels the
/// future) ends the span without an error status (matching Go `CutByShutdown`).
pub struct BackgroundSpan {
    span: Option<Box<dyn Span>>,
    error_description: &'static str,
}

impl std::fmt::Debug for BackgroundSpan {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("BackgroundSpan")
            .field("active", &self.span.is_some())
            .finish_non_exhaustive()
    }
}

impl BackgroundSpan {
    /// Start a background root span with `component`, `operation`, and fixed error status text.
    ///
    /// # Examples
    ///
    /// ```
    /// use semaffore_core::{BackgroundSpan, Component};
    ///
    /// let span = BackgroundSpan::start(None, Component::Exporter, "flush", "flush failed");
    /// assert!(!span.is_recording());
    /// span.finish(false);
    /// ```
    #[must_use]
    pub fn start(
        tracer: Option<&SharedTracer>,
        component: Component,
        operation: &str,
        error_description: &'static str,
    ) -> Self {
        Self::start_linked(tracer, component, operation, &[], error_description)
    }

    /// Start a background root span linked to the spans in `links`.
    #[must_use]
    pub fn start_linked(
        tracer: Option<&SharedTracer>,
        component: Component,
        operation: &str,
        links: &[SpanLink],
        error_description: &'static str,
    ) -> Self {
        Self {
            span: tracer.map(|t| t.background_linked(component, operation, links)),
            error_description,
        }
    }

    /// Whether the underlying span records attributes and events.
    #[must_use]
    pub fn is_recording(&self) -> bool {
        self.span.as_ref().is_some_and(|span| span.is_recording())
    }

    /// Return a handle that starts child spans under this background span.
    #[must_use]
    pub fn trace(&self) -> Trace {
        self.span
            .as_ref()
            .map_or_else(Trace::off, |span| span.trace())
    }

    /// Set an attribute on the span if present.
    pub fn set(&mut self, key: &'static str, value: Attr) {
        if let Some(span) = self.span.as_mut() {
            span.set(key, value);
        }
    }

    /// Set an attribute whose value is built only when the span is recording.
    pub fn set_with(&mut self, key: &'static str, value: impl FnOnce() -> Attr) {
        if let Some(span) = self.span.as_mut().filter(|span| span.is_recording()) {
            span.set(key, value());
        }
    }

    /// End the span with an error status of its own, for a failure that the description of the start does not name.
    ///
    /// # Examples
    ///
    /// ```
    /// use semaffore_core::{BackgroundSpan, Component};
    ///
    /// let span = BackgroundSpan::start(None, Component::FlagSource, "poll", "incomplete");
    /// span.finish_failed("failed");
    /// ```
    pub fn finish_failed(mut self, description: &'static str) {
        self.error_description = description;
        self.finish(true);
    }

    /// End the span explicitly; when `failed` is true, sets error status with `error_description`.
    pub fn finish(mut self, failed: bool) {
        if let Some(mut span) = self.span.take() {
            if failed {
                span.fail(self.error_description);
            }
            span.finish(SpanEnd::default());
        }
    }
}

impl Drop for BackgroundSpan {
    fn drop(&mut self) {
        if let Some(mut span) = self.span.take() {
            if std::thread::panicking() {
                span.record_exception("panic", "panic recovered in background work");
                span.fail(self.error_description);
            }
            span.finish(SpanEnd::default());
        }
    }
}

/// The `tracing` span that gives the log lines of a request, a flush or a check their `trace_id` and `span_id` (Go takes
/// them from the context of the line). [`tracing::Span::none`] without a link.
///
/// It is for log lines only: spans of a trace are passed explicitly (see [`Trace`]). A future is run in it with
/// `tracing::Instrument`, which enters it for each poll and for the drop.
///
/// ```
/// use semaffore_core::{SpanLink, ids_span};
///
/// assert!(ids_span(None).is_none());
/// let _span = ids_span(SpanLink::new([1; 16], [2; 8], 1));
/// ```
#[must_use]
pub fn ids_span(link: Option<SpanLink>) -> tracing::Span {
    link.map_or_else(tracing::Span::none, |link| {
        // at `error`, so that every log level keeps it
        tracing::error_span!(
            "trace_ids",
            trace_id = format_args!("{:032x}", u128::from_be_bytes(link.trace_id())),
            span_id = format_args!("{:016x}", u64::from_be_bytes(link.span_id())),
        )
    })
}
