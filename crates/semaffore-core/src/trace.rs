//! The tracing port: what the relay tells a tracer, and nothing about OpenTelemetry.
//!
//! Go to Rust map: `pkgs/tracing` (`Background`, `RequestSpanOptions`, the `semaphore.work` and `semaphore.component`
//! attributes) and the server span of the `huma-middleware` tracing package. The adapter crate `semaffore-otel`
//! implements [`Tracer`]; with no tracer configured nobody holds a [`Tracer`] and nothing here is called.

use std::net::SocketAddr;
use std::sync::Arc;

/// The part of the relay that does background work (`semaphore.component`, Go `tracing.Component*`).
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Component {
    /// Flag source passes (Go `ComponentFlagSource`).
    FlagSource,
    /// Usage exporter flushes (Go `ComponentExporter`).
    Exporter,
}

impl Component {
    /// The attribute value and the first word of the span name.
    ///
    /// # Examples
    ///
    /// ```
    /// use semaffore_core::trace::Component;
    ///
    /// assert_eq!(Component::FlagSource.name(), "flagsource");
    /// assert_eq!(Component::Exporter.name(), "exporter");
    /// ```
    #[must_use]
    pub const fn name(self) -> &'static str {
        match self {
            Self::FlagSource => "flagsource",
            Self::Exporter => "exporter",
        }
    }
}

/// What the tracer is told when a server span starts. No key, query string, body or context value is in it.
#[derive(Debug, Clone, Copy)]
pub struct ServerStart<'a> {
    /// The request method as the client wrote it.
    pub method: &'a str,
    /// The route template (`/ofrep/v1/evaluate/flags/{flagKey}`), none when no route matched.
    pub route: Option<&'a str>,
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
    pub http_version: &'a str,
    /// The incoming `traceparent`.
    pub traceparent: Option<&'a str>,
    /// The incoming `tracestate`.
    pub tracestate: Option<&'a str>,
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

    /// Set the status to error with this description (a fixed text: no key, id or credential).
    fn fail(&mut self, description: &str);

    /// Set the status to ok (Go `codes.Ok`).
    fn ok(&mut self);
}

/// What starts a child span: the open span of a request or of another child.
pub trait Parent: Send + Sync {
    /// Start a child of the span, ended when the child is dropped.
    fn child(&self, name: &str, kind: SpanKind) -> Box<dyn Span>;
}

/// The handle that a call path carries to start child spans.
///
/// It is passed explicitly: no thread-local, no `tracing` span. With tracing off it holds nothing, and [`Trace::child`]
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
    /// use semaffore_core::trace::{SpanKind, Trace};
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
}

/// A tracer shared by the parts that start spans.
pub type SharedTracer = Arc<dyn Tracer>;

/// Run `work` inside a background root span when a tracer is set; the span ends with `failed` of the outcome.
pub async fn traced<T, F>(
    tracer: Option<&SharedTracer>,
    component: Component,
    operation: &str,
    work: F,
    failed: impl FnOnce(&T) -> bool,
) -> T
where
    F: Future<Output = T>,
{
    let mut guard = PanicEnd(tracer.map(|tracer| tracer.background(component, operation)));
    let outcome = work.await;
    if let Some(mut span) = guard.0.take() {
        span.finish(SpanEnd {
            status: None,
            failed: failed(&outcome),
            ..SpanEnd::default()
        });
    }
    outcome
}

/// Holds the span of a background pass while the work runs: when the work panics, the unwind drops it and the span ends
/// with an error status (Go: a recovered panic is a failed pass, `panicguard.Call` then the failed end of the span). A
/// drop without a panic (the future cancelled at shutdown) ends the span as it is, as Go ends a cut flush.
struct PanicEnd(Option<Box<dyn Span>>);

impl Drop for PanicEnd {
    fn drop(&mut self) {
        if std::thread::panicking()
            && let Some(mut span) = self.0.take()
        {
            span.finish(SpanEnd {
                status: None,
                failed: true,
                ..SpanEnd::default()
            });
        }
    }
}
