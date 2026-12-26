//! The client spans of a lookup whose transaction the server refuses: the call that was refused and the plain call
//! that follows are two round trips, each with its own client span. Feature `emulator`; the container is started by
//! the test and removed on drop.
#![cfg(feature = "emulator")]
#![cfg(test)]

use std::process::Command as Process;
use std::sync::Arc;
use std::time::Duration;

use opentelemetry::trace::SpanKind;
use opentelemetry_sdk::trace::InMemorySpanExporter;
use semaffore_config::{Connection, ValkeyConnection};
use semaffore_core::{Class, Command, Component, PassTrace, Store, Tracer};
use semaffore_otel::{OtelTracer, Settings};
use semaffore_testhelpers::{ManualWaiter, free_port, wait_until};
use semaffore_valkey::{DialTracer, GlideOptions, RetryWaiter, ValkeyStore};

// valkey 9.1
const IMAGE: &str = "docker.io/valkey/valkey@sha256:92ba8a0e8a8830667bf251bf1784f154bbe9ac3087d80d2c65463ac079f4397e";

fn docker(args: &[&str]) -> String {
    let out = Process::new("docker").args(args).output().unwrap();
    String::from_utf8_lossy(&out.stdout).trim().to_owned()
}

/// A Valkey container whose default user may not run `MULTI` or `EXEC`, removed on drop.
struct Server {
    id: String,
    port: u16,
}

impl Server {
    async fn start() -> Self {
        Self::start_as(true).await
    }

    /// With `refuse` the default user may not run `MULTI` or `EXEC`.
    async fn start_as(refuse: bool) -> Self {
        let port = free_port();
        let name = format!("semaffore-fbspan-{}-{port}", std::process::id());
        let port_text = port.to_string();
        let id = docker(&[
            "run",
            "--label",
            &semaffore_testhelpers::containers::owned(),
            "--rm",
            "-d",
            "--network",
            "host",
            "--name",
            &name,
            IMAGE,
            "valkey-server",
            "--bind",
            "127.0.0.1",
            "--port",
            &port_text,
        ]);
        assert!(!id.is_empty(), "docker run gave no container id");
        let server = Self { id, port };
        let ready = wait_until(
            Duration::from_millis(100),
            Duration::from_secs(60),
            async || server.cli(&["PING"]) == "PONG",
        )
        .await;
        assert!(ready, "valkey not ready in 60 s");
        if refuse {
            server.cli(&["ACL", "SETUSER", "default", "-multi", "-exec"]);
        }
        server
    }

    fn cli(&self, args: &[&str]) -> String {
        let port = self.port.to_string();
        let mut all = vec!["exec", &self.id, "valkey-cli", "-p", &port];
        all.extend_from_slice(args);
        docker(&all)
    }
}

impl Drop for Server {
    fn drop(&mut self) {
        docker(&["rm", "-f", &self.id]);
    }
}

#[tokio::test]
async fn a_refused_transaction_and_the_plain_call_after_it_each_have_a_client_span() {
    let server = Server::start().await;
    let (store, exporter, tracer) = connect(&server).await;
    let root = tracer.background(Component::FlagSource, "lookup");
    let trace = root.trace();
    let commands = [Command::Members {
        key: "k".to_owned(),
        ids: vec!["a".to_owned()],
    }];
    let answered = store.round_trip_traced(&commands, &trace).await;
    assert!(answered.is_ok(), "the plain call after the refusal answers");
    drop(root);
    let spans = exporter.get_finished_spans().unwrap();
    let mut clients: Vec<_> = spans
        .iter()
        .filter(|span| span.span_kind == SpanKind::Client)
        .collect();
    clients.sort_by_key(|span| span.start_time);
    let names: Vec<&str> = clients.iter().map(|span| span.name.as_ref()).collect();
    assert_eq!(names, ["MULTI SMISMEMBER EXEC", "SMISMEMBER"]);
    assert!(
        matches!(
            clients[0].status,
            opentelemetry::trace::Status::Error { .. }
        ),
        "the refused call is an error"
    );
    assert!(
        matches!(clients[1].status, opentelemetry::trace::Status::Ok),
        "the plain call is ok"
    );
    drop(tracer);
}

/// A call that its caller gives up (the lookup bound of the core) is an error with an exception event.
#[tokio::test]
async fn a_cut_call_fails_the_client_span() {
    let server = Server::start_as(false).await;
    let (store, exporter, tracer) = connect(&server).await;
    let root = tracer.background(Component::FlagSource, "lookup");
    let trace = root.trace();
    let commands = [Command::Members {
        key: "k".to_owned(),
        ids: vec!["a".to_owned()],
    }];
    assert!(store.round_trip(&commands).await.is_ok(), "connected");
    // the server holds every command, so the caller's bound is what ends the call
    server.cli(&["CLIENT", "PAUSE", "60000", "ALL"]);
    let cut = tokio::time::timeout(
        Duration::from_millis(100),
        store.round_trip_traced(&commands, &trace),
    )
    .await;
    assert!(cut.is_err(), "the paused server answered");
    drop(root);
    let spans = exporter.get_finished_spans().unwrap();
    let client = spans
        .iter()
        .find(|span| span.span_kind == SpanKind::Client)
        .unwrap();
    assert!(
        matches!(client.status, opentelemetry::trace::Status::Error { .. }),
        "the cut call is an error"
    );
    let class = client
        .attributes
        .iter()
        .find(|kv| kv.key.as_str() == "error.type")
        .map(|kv| kv.value.to_string());
    assert_eq!(class.as_deref(), Some("timeout"));
    assert_eq!(client.events.len(), 1);
    assert_eq!(client.events[0].name, "exception");
}

/// An error reply of a command arrives inside the answer: the client span is an error, with a fixed text.
#[tokio::test]
async fn an_error_reply_in_the_answer_fails_the_client_span() {
    let server = Server::start_as(false).await;
    server.cli(&["SET", "k", "text"]);
    let (store, exporter, tracer) = connect(&server).await;
    let root = tracer.background(Component::FlagSource, "lookup");
    let trace = root.trace();
    let commands = [Command::Members {
        key: "k".to_owned(),
        ids: vec!["a".to_owned()],
    }];
    let answered = store.round_trip_traced(&commands, &trace).await;
    assert!(answered.is_ok(), "an error reply fails its own lookup only");
    drop(root);
    let spans = exporter.get_finished_spans().unwrap();
    let clients: Vec<_> = spans
        .iter()
        .filter(|span| span.span_kind == SpanKind::Client)
        .collect();
    assert_eq!(clients.len(), 1);
    assert_eq!(
        clients[0].status,
        opentelemetry::trace::Status::error("a command answered with an error")
    );
    drop(tracer);
}

// semaphore `traceUnreached`: a lookup that finds no connection has the client span of a call, named after the kind,
// with the class of the failure, and the evaluation is told the same class
#[tokio::test]
async fn a_lookup_on_a_store_that_never_connected_has_a_span_with_its_class() {
    let (store, exporter, tracer) = connect_port(free_port()).await;
    let root = tracer.background(Component::FlagSource, "lookup");
    let trace = root.trace();
    let commands = [Command::Members {
        key: "k".to_owned(),
        ids: vec!["a".to_owned()],
    }];
    let answered = store.round_trip_traced(&commands, &trace).await;
    assert_eq!(answered.unwrap_err().class(), Class::Refused);
    drop(root);
    let spans = exporter.get_finished_spans().unwrap();
    let clients: Vec<_> = spans
        .iter()
        .filter(|span| span.span_kind == SpanKind::Client)
        .collect();
    assert_eq!(clients.len(), 1);
    assert_eq!(clients[0].name, "valkey lookup");
    assert_eq!(
        clients[0].status,
        opentelemetry::trace::Status::error("refused")
    );
    let attributes: Vec<String> = clients[0]
        .attributes
        .iter()
        .map(|kv| format!("{}={}", kv.key, kv.value))
        .collect();
    for want in ["db.system.name=valkey", "error.type=refused"] {
        assert!(attributes.iter().any(|a| a == want), "{attributes:?}");
    }
    drop(tracer);
}

async fn connect(server: &Server) -> (ValkeyStore, InMemorySpanExporter, OtelTracer) {
    connect_port(server.port).await
}

fn connection(port: u16) -> ValkeyConnection {
    let yaml = format!(
        "version: 2\nconnections:\n  v: {{type: valkey, addresses: [\"127.0.0.1:{port}\"], retry: {{attempts: 1}}, lookupTimeout: 2s}}\n  fs: {{type: file, path: flags}}\nflags: {{sources: [{{connection: fs, key: a.json}}]}}\n",
    );
    let bootstrap = semaffore_testhelpers::bootstrap(&yaml).unwrap();
    let Some(Connection::Valkey(conn)) = bootstrap.connections.get("v") else {
        panic!("no valkey connection");
    };
    conn.clone()
}

fn settings() -> Settings {
    Settings {
        endpoint: None,
        service_name: None,
        sampler: None,
        skip_paths: Vec::new(),
        trusted_caller: false,
        version: "test".to_owned(),
        ca_pem: None,
        variables: semaffore_otel::Variables::default(),
    }
}

async fn connect_port(port: u16) -> (ValkeyStore, InMemorySpanExporter, OtelTracer) {
    let store =
        ValkeyStore::connect_with("v", &connection(port), &GlideOptions::default(), &|_| None)
            .await
            .unwrap();
    let exporter = InMemorySpanExporter::default();
    let tracer = OtelTracer::with_simple_exporter(&settings(), exporter.clone());
    (store, exporter, tracer)
}

/// Semaphore's client traces each dial it makes (`valkeyotel` `trackDialing`): a client span `valkey.dial` of the server
/// address, a root when the dial is background work. The class of a failure stands where semaphore has the error text.
#[tokio::test]
async fn each_try_of_the_background_dial_has_a_root_span_of_its_own() {
    struct Case {
        name: &'static str,
        port: u16,
        status: opentelemetry::trace::Status,
        class: Option<&'static str>,
    }
    let server = Server::start_as(false).await;
    let cases = [
        Case {
            name: "a store that answers",
            port: server.port,
            status: opentelemetry::trace::Status::Ok,
            class: None,
        },
        Case {
            name: "nothing listens",
            port: free_port(),
            status: opentelemetry::trace::Status::error("refused"),
            class: Some("refused"),
        },
    ];
    for case in cases {
        let exporter = InMemorySpanExporter::default();
        let tracer = Arc::new(OtelTracer::with_simple_exporter(
            &settings(),
            exporter.clone(),
        ));
        let waiter = Arc::new(ManualWaiter::default());
        let options = GlideOptions {
            dial_tracer: Some(DialTracer(tracer)),
            retry_waiter: Some(RetryWaiter(waiter)),
            ..GlideOptions::default()
        };
        let store = ValkeyStore::connect_with("v", &connection(case.port), &options, &|_| None)
            .await
            .unwrap();
        let ended = async || !exporter.get_finished_spans().unwrap().is_empty();
        assert!(
            wait_until(Duration::from_millis(20), Duration::from_secs(30), ended).await,
            "{}",
            case.name
        );
        let spans = exporter.get_finished_spans().unwrap();
        let dial = &spans[0];
        assert_eq!(dial.name, "valkey.dial", "{}", case.name);
        assert_eq!(dial.span_kind, SpanKind::Client, "{}", case.name);
        assert_eq!(
            dial.parent_span_id,
            opentelemetry::trace::SpanId::INVALID,
            "{}",
            case.name
        );
        assert_eq!(dial.status, case.status, "{}", case.name);
        let port = case.port.to_string();
        let mut want = vec![
            ("db.system", "valkey"),
            ("server.address", "127.0.0.1"),
            ("server.port", port.as_str()),
        ];
        want.extend(case.class.map(|class| ("error.type", class)));
        let got: Vec<(String, String)> = dial
            .attributes
            .iter()
            .map(|kv| (kv.key.to_string(), kv.value.to_string()))
            .collect();
        let want: Vec<(String, String)> = want
            .iter()
            .map(|(key, value)| ((*key).to_owned(), (*value).to_owned()))
            .collect();
        assert_eq!(got, want, "{}", case.name);
        drop(store);
    }
}

/// Semaphore `startRetryTx`: the try of a refused transaction is background work, a root span of its own and never a
/// child of the request whose lookup started it.
#[tokio::test]
async fn the_recheck_of_a_refused_transaction_has_a_root_span_of_its_own() {
    let server = Server::start().await;
    let exporter = InMemorySpanExporter::default();
    let tracer = Arc::new(OtelTracer::with_simple_exporter(
        &settings(),
        exporter.clone(),
    ));
    let options = GlideOptions {
        dial_tracer: Some(DialTracer(tracer)),
        transaction_recheck: Some(Duration::ZERO),
        ..GlideOptions::default()
    };
    let store = ValkeyStore::connect_with("v", &connection(server.port), &options, &|_| None)
        .await
        .unwrap();
    let commands = [Command::Members {
        key: "k".to_owned(),
        ids: vec!["a".to_owned()],
    }];
    let rechecked = async || {
        assert!(store.round_trip(&commands).await.is_ok());
        let spans = exporter.get_finished_spans().unwrap();
        spans
            .iter()
            .any(|span| span.name == "segments transaction recheck")
    };
    assert!(
        wait_until(
            Duration::from_millis(20),
            Duration::from_secs(30),
            rechecked
        )
        .await
    );
    let spans = exporter.get_finished_spans().unwrap();
    let span = spans
        .iter()
        .find(|span| span.name == "segments transaction recheck")
        .unwrap();
    assert_eq!(span.span_kind, SpanKind::Internal);
    assert_eq!(span.parent_span_id, opentelemetry::trace::SpanId::INVALID);
}

// the names and sizes are those of the client spans of semaphore for the same keys
#[tokio::test]
async fn each_read_of_the_background_work_has_a_client_span_under_its_pass() {
    let server = Server::start_as(false).await;
    let set = "semaphore:segment:{snap}";
    server.cli(&["SADD", set, "a"]);
    let pass = PassTrace::default();
    let options = GlideOptions {
        pass_trace: pass.clone(),
        ..GlideOptions::default()
    };
    let store = ValkeyStore::connect_with("v", &connection(server.port), &options, &|_| None)
        .await
        .unwrap();
    assert!(store.wait_up(Duration::from_secs(30)).await);
    let exporter = InMemorySpanExporter::default();
    let tracer = pass.follow(Arc::new(OtelTracer::with_simple_exporter(
        &settings(),
        exporter.clone(),
    )));
    let root = tracer.background(Component::Segments, "snapshot refresh");
    let meta = ["semaphore:segment:{always}:meta".to_owned()];
    store.members(set).await.unwrap();
    store
        .version("semaphore:segment:snap:version")
        .await
        .unwrap();
    store.size(set).await.unwrap();
    store.metadata(&meta).await.unwrap();
    drop(root);
    // outside a pass nothing is traced
    store.size(set).await.unwrap();
    let spans = exporter.get_finished_spans().unwrap();
    let root = spans
        .iter()
        .find(|span| span.name == "segments snapshot refresh")
        .unwrap();
    let got: Vec<(String, bool, Option<String>)> = spans
        .iter()
        .filter(|span| span.span_kind == SpanKind::Client)
        .map(|span| {
            let size = span
                .attributes
                .iter()
                .find(|kv| kv.key.as_str() == "db.stmt_size")
                .map(|kv| kv.value.to_string());
            (
                span.name.to_string(),
                span.parent_span_id == root.span_context.span_id(),
                size,
            )
        })
        .collect();
    let want = [
        ("SSCAN", "39"),
        ("GET", "33"),
        ("SCARD", "29"),
        ("HMGET", "107"),
    ]
    .map(|(name, size)| (name.to_owned(), true, Some(size.to_owned())));
    assert_eq!(got, want);
}
