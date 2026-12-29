//! The relay as a process: its variables and its flags, and the signals it handles. Each row starts the real
//! binary on a free port and waits for what it asserts by polling, with a bound.

#![cfg(test)]

use base64::Engine as _;
use rstest::rstest;
use std::io::{Read, Write};
use std::net::{TcpListener, TcpStream};
use std::path::{Path, PathBuf};
use std::process::{Child, Command, Stdio};
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::mpsc;
use std::sync::{Arc, Condvar, Mutex};
use std::time::{Duration, Instant};

use semaffore::environment::{Environment, resolve};
use semaffore_testhelpers::{clear_environment, free_port, signal_target, test_timeout};

const SET: &str = "flags:\n  f:\n    variations: {a: 1, b: 2}\n    defaultRule: {variation: a}\n";

/// The `shutdown` block with the drain delay `drain` and a timeout as long as the guard, within what the relay takes
/// (1 s to 10 m).
fn shutdown(drain: &str) -> String {
    format!(
        "  shutdown: {{drainDelay: {drain}, timeout: {}s}}\n",
        test_timeout()
            .clamp(Duration::from_secs(1), Duration::from_mins(10))
            .as_secs()
    )
}

/// A directory with one flag set and a bootstrap file that serves it on `port`.
struct Site {
    dir: tempfile::TempDir,
}

impl Site {
    fn new(port: u16, extra: &str) -> Self {
        let dir = tempfile::tempdir().unwrap();
        std::fs::create_dir(dir.path().join("flagsets")).unwrap();
        std::fs::write(dir.path().join("flagsets").join("s.yaml"), SET).unwrap();
        let site = Self { dir };
        site.write(&site.bootstrap(port, extra));
        site
    }

    fn bootstrap(&self, port: u16, extra: &str) -> String {
        format!(
            "version: 2\nconnections:\n  control: {{type: file, path: {}}}\nflagSets:\n  jitter: 0\n  sources:\n    - {{connection: control, prefix: flagsets/}}\nserver:\n  listeners:\n    - {{name: api, address: \"127.0.0.1:{port}\"}}\n{extra}",
            self.dir.path().display()
        )
    }

    fn write(&self, text: &str) {
        std::fs::write(self.config(), text).unwrap();
    }

    fn config(&self) -> PathBuf {
        self.dir.path().join("bootstrap.yaml")
    }
}

/// The relay process; its output goes to a file that the row reads.
struct Relay {
    child: Child,
    log: PathBuf,
}

impl Relay {
    fn start(dir: &Path, args: &[&str], env: &[(&str, &str)]) -> Self {
        let log = dir.join("relay.log");
        let file = std::fs::File::create(&log).unwrap();
        let mut command = Command::new(env!("CARGO_BIN_EXE_semaffore"));
        command
            .args(args)
            .stdout(Stdio::from(file.try_clone().unwrap()))
            .stderr(Stdio::from(file));
        for name in [
            "SEMAPHORE_CONFIG",
            "SEMAPHORE_LISTEN",
            "SEMAPHORE_OPS_LISTEN",
            "SEMAPHORE_LOG_LEVEL",
            "SEMAPHORE_LOG_FORMAT",
            "SEMAPHORE_CACHE_DIR",
            "SEMAPHORE_SHUTDOWN_DRAIN_DELAY",
            "SEMAPHORE_SHUTDOWN_TIMEOUT",
        ] {
            command.env_remove(name);
        }
        // what the runner exports would change what `/info` says of OpenTelemetry
        for (name, _) in std::env::vars_os() {
            if name.to_str().is_some_and(|name| name.starts_with("OTEL_")) {
                command.env_remove(name);
            }
        }
        let child = command.envs(env.iter().copied()).spawn().unwrap();
        Self { child, log }
    }

    fn signal(&self, name: &str) {
        let status = Command::new("kill")
            .arg(format!("-{name}"))
            .arg(
                signal_target(self.child.id())
                    .expect("no thread of the relay waits in epoll_wait")
                    .to_string(),
            )
            .status()
            .unwrap();
        assert!(status.success(), "kill -{name}");
    }

    fn output(&self) -> String {
        std::fs::read_to_string(&self.log).unwrap_or_default()
    }

    /// Wait until the output holds `text`, under the guard [`test_timeout`].
    fn has_logged(&mut self, text: &str) -> bool {
        self.has_logged_times(text, 1)
    }

    /// Wait until the output holds `text` `times` times, under the guard [`test_timeout`].
    fn has_logged_times(&mut self, text: &str, times: usize) -> bool {
        until(|| {
            self.output().matches(text).count() >= times || self.child.try_wait().unwrap().is_some()
        }) && self.output().matches(text).count() >= times
    }

    /// The exit code, when the process ends under the guard [`test_timeout`].
    fn code(&mut self) -> Option<i32> {
        let mut code = None;
        until(|| {
            code = self
                .child
                .try_wait()
                .unwrap()
                .map(|s| s.code().unwrap_or(-1));
            code.is_some()
        });
        code
    }
}

impl Drop for Relay {
    fn drop(&mut self) {
        let _ = self.child.kill();
        let _ = self.child.wait();
    }
}

/// Poll `done` until it holds or the guard [`test_timeout`] is over.
fn until(mut done: impl FnMut() -> bool) -> bool {
    let began = Instant::now();
    let bound = test_timeout();
    while began.elapsed() < bound {
        if done() {
            return true;
        }
        // synchronous bounded poll for external child-process OS state (/readyz, /proc/*/wchan, exit, log file)
        std::thread::sleep(Duration::from_millis(20));
    }
    false
}

/// The status of `GET path` on `port`, none when nothing answers.
///
/// One request waits as long as any other wait: `ThreadSanitizer` stops the whole relay while it symbolizes its first
/// report, a suppressed one included, which takes longer than a request normally needs.
fn status(port: u16, path: &str) -> Option<u16> {
    status_at("127.0.0.1", port, path)
}

/// [`status`] of `host`.
fn status_at(host: &str, port: u16, path: &str) -> Option<u16> {
    let mut stream = TcpStream::connect((host, port)).ok()?;
    stream.set_read_timeout(Some(test_timeout())).ok()?;
    write!(stream, "GET {path} HTTP/1.0\r\nHost: x\r\n\r\n").ok()?;
    let mut text = String::new();
    stream.read_to_string(&mut text).ok()?;
    text.split(' ').nth(1)?.parse().ok()
}

/// Whether `/readyz` answers 200 under the guard [`test_timeout`]; the answer that ends the wait is the one judged.
fn ready(relay: &mut Relay, port: u16) -> bool {
    let mut ready = false;
    until(|| {
        ready = status(port, "/readyz") == Some(200);
        ready || relay.child.try_wait().unwrap().is_some()
    });
    ready
}

/// One row of [`every_form_of_a_listen_address_serves`].
struct ListenCase {
    name: &'static str,
    /// The host of the address, as written.
    host: &'static str,
    /// The address comes from the variables and not from the file.
    variable: bool,
    /// The hosts that answer and the hosts that do not.
    answers: &'static [&'static str],
    silent: &'static [&'static str],
    needs_ipv6: bool,
}

fn listen_cases() -> Vec<ListenCase> {
    let case = |name, host, variable| ListenCase {
        name,
        host,
        variable,
        answers: &["127.0.0.1", "::1"],
        silent: &[],
        needs_ipv6: false,
    };
    vec![
        case("no host, in the file", "", false),
        case("no host, in the variables", "", true),
        case("the IPv6 wildcard", "[::]", false),
        case(
            "the IPv4 wildcard, which takes both families as in Go",
            "0.0.0.0",
            false,
        ),
        ListenCase {
            answers: &["127.0.0.1"],
            silent: &["::1"],
            ..case("an IPv4 address", "127.0.0.1", false)
        },
        ListenCase {
            answers: &["::1"],
            silent: &["127.0.0.1"],
            needs_ipv6: true,
            ..case("an IPv6 address", "[::1]", false)
        },
        ListenCase {
            answers: &["localhost"],
            ..case("a name", "localhost", true)
        },
    ]
}

/// Each accepted form of a listen address, from the file and from the variables, through a real start of the relay.
#[test]
fn every_form_of_a_listen_address_serves() {
    // a machine without IPv6 has no `::1` to ask
    let ipv6 = TcpListener::bind("[::1]:0").is_ok();
    for case in listen_cases() {
        if case.needs_ipv6 && !ipv6 {
            continue;
        }
        let (api, ops) = (free_port(), free_port());
        let listen = format!("{}:{api}", case.host);
        let listen_ops = format!("{}:{ops}", case.host);
        let file_address = |port, written: &str| {
            if case.variable {
                format!("127.0.0.1:{port}")
            } else {
                written.to_owned()
            }
        };
        let site = Site::new(api, "");
        let written = site
            .bootstrap(api, "")
            .replace(&format!("127.0.0.1:{api}"), &file_address(api, &listen));
        site.write(&format!(
            "{written}    - {{name: ops, role: ops, address: \"{}\"}}\n",
            file_address(ops, &listen_ops)
        ));
        let config = site.config();
        let mut env = vec![("SEMAPHORE_CONFIG", config.to_str().unwrap())];
        if case.variable {
            env.push(("SEMAPHORE_LISTEN", listen.as_str()));
            env.push(("SEMAPHORE_OPS_LISTEN", listen_ops.as_str()));
        }
        let relay = &mut Relay::start(site.dir.path(), &[], &env);
        // the start line of each listener names its address
        for address in [&listen, &listen_ops] {
            assert!(
                relay.has_logged(&format!("\"address\":\"{address}\"")),
                "{}: {}",
                case.name,
                relay.output()
            );
        }
        for port in [api, ops] {
            for host in case.answers.iter().filter(|host| ipv6 || **host != "::1") {
                // the api listener has no probes when there is an ops listener: any answer shows it serves
                let mut answered = None;
                until(|| {
                    answered = status_at(host, port, "/livez");
                    answered.is_some() || relay.child.try_wait().unwrap().is_some()
                });
                assert!(
                    answered.is_some(),
                    "{}: {host} port {port}: {}",
                    case.name,
                    relay.output()
                );
            }
            for host in case.silent.iter().filter(|host| ipv6 || **host != "::1") {
                assert_eq!(
                    status_at(host, port, "/livez"),
                    None,
                    "{}: {host}",
                    case.name
                );
            }
        }
    }
}

/// A listener without a host is one socket of both families: an IPv4 client is accepted there as an IPv4-mapped IPv6
/// address, and its spans name the plain IPv4 address, as Go's do.
#[test]
fn the_span_of_an_ipv4_client_names_its_ipv4_address() {
    let collector = TcpListener::bind("127.0.0.1:0").unwrap();
    let endpoint = format!("http://{}", collector.local_addr().unwrap());
    let (exports, exported) = mpsc::channel();
    std::thread::spawn(move || {
        for stream in collector.incoming() {
            let Ok(mut stream) = stream else { break };
            let _ = exports.send(export(&mut stream));
        }
    });
    let port = free_port();
    let site = Site::new(port, &shutdown("0s"));
    let tracing = format!("observability:\n  tracing: {{otlpEndpoint: \"{endpoint}\"}}\n");
    let written = site
        .bootstrap(port, &shutdown("0s"))
        .replace(&format!("127.0.0.1:{port}"), &format!(":{port}"));
    site.write(&format!("{written}{tracing}"));
    let config = site.config();
    let env = [("SEMAPHORE_CONFIG", config.to_str().unwrap())];
    let mut relay = Relay::start(site.dir.path(), &[], &env);
    assert!(ready(&mut relay, port), "{}", relay.output());
    // any path that is not a probe: probes start no span
    assert_eq!(status(port, "/nothing"), Some(404));
    // the stop flushes the spans
    relay.signal("TERM");
    assert_eq!(relay.code(), Some(0), "{}", relay.output());

    // the protobuf form of a string attribute: the key, then `AnyValue { string_value }`
    let mut missing: Vec<Vec<u8>> = ["network.peer.address", "client.address"]
        .iter()
        .map(|key| [key.as_bytes(), b"\x12\x0b\x0a\x09127.0.0.1"].concat())
        .collect();
    while !missing.is_empty() {
        let Ok(request) = exported.recv_timeout(test_timeout()) else {
            break;
        };
        missing.retain(|want| !request.windows(want.len()).any(|w| w == want));
    }
    let missing: Vec<_> = missing.iter().map(|m| String::from_utf8_lossy(m)).collect();
    assert!(missing.is_empty(), "no export held {missing:?}");
}

/// The counter of the lookups that the segment stores refused while their connections were being dialled.
const REFUSED_LOOKUPS: &str = "semaffore.segment.refused_while_dialing";

/// The bootstrap file with a segment store that nothing serves: its counter is in the export from the start.
fn with_segment_store(bootstrap: &str) -> String {
    let store = "  audiences: {type: valkey, addresses: [\"127.0.0.1:1\"]}\n";
    bootstrap.replace("connections:\n", &format!("connections:\n{store}"))
}

/// The bootstrap file with in-process evaluation turned on, when `on`.
fn with_in_process(bootstrap: &str, on: bool) -> String {
    let server = if on {
        "server:\n  inProcessEvaluation: true\n"
    } else {
        "server:\n"
    };
    bootstrap.replacen("server:\n", server, 1)
}

/// The counts of the data collector are in an export exactly when the collector is served.
fn assert_collector_counts(metrics: &[u8], served: bool, case: &str) {
    let exported = holds(metrics, b"semaffore.collector.events");
    assert_eq!(exported, served, "{case}: the counts of the data collector");
}

/// The running relay joins its tracer and its meter provider: a request is in the exported
/// `http.server.request.duration`, with the attributes of the HTTP server metrics of the Go relay. The counts of the data
/// collector are exported only with in-process evaluation, which the TLS row turns on.
#[test]
fn a_request_is_in_the_exported_request_duration_metric() {
    for tls in [false, true] {
        request_duration_over(tls);
    }
}

fn request_duration_over(tls: bool) {
    let case = if tls { "TLS" } else { "cleartext" };
    let collector = TcpListener::bind("127.0.0.1:0").unwrap();
    let endpoint = format!("http://{}", collector.local_addr().unwrap());
    let (exports, exported) = mpsc::channel();
    std::thread::spawn(move || {
        for stream in collector.incoming() {
            let Ok(mut stream) = stream else { break };
            let _ = exports.send(export(&mut stream));
        }
    });
    let (port, ops) = (free_port(), free_port());
    let site = Site::new(port, &shutdown("0s"));
    let pair = rcgen::generate_simple_self_signed(["localhost".to_owned()]).unwrap();
    let (cert, key) = (
        site.dir.path().join("tls.crt"),
        site.dir.path().join("tls.key"),
    );
    std::fs::write(&cert, pair.cert.pem()).unwrap();
    std::fs::write(&key, pair.signing_key.serialize_pem()).unwrap();
    let api = if tls {
        format!(
            ", tls: {{certFile: \"{}\", keyFile: \"{}\"}}",
            cert.display(),
            key.display()
        )
    } else {
        String::new()
    };
    let tracing = format!("observability:\n  tracing: {{otlpEndpoint: \"{endpoint}\"}}\n");
    // the probes stay in cleartext on the operations listener
    let listeners = site.bootstrap(port, &shutdown("0s")).replace(
        &format!("address: \"127.0.0.1:{port}\"}}\n"),
        &format!(
            "address: \"127.0.0.1:{port}\"{api}}}\n    - {{name: ops, role: ops, address: \"127.0.0.1:{ops}\"}}\n"
        ),
    );
    site.write(&(with_in_process(&with_segment_store(&listeners), tls) + &tracing));
    let config = site.config();
    let env = [("SEMAPHORE_CONFIG", config.to_str().unwrap())];
    let mut relay = Relay::start(site.dir.path(), &[], &env);
    assert!(ready(&mut relay, ops), "{case}: {}", relay.output());
    let mut stream = TcpStream::connect(("127.0.0.1", port)).unwrap();
    stream.set_read_timeout(Some(test_timeout())).unwrap();
    let request = "POST /ofrep/v1/evaluate/flags/absent HTTP/1.1\r\nHost: x\r\nConnection: close\r\n\
         Content-Type: application/json\r\nContent-Length: 2\r\n\r\n{}";
    let answer = if tls {
        over_tls(stream, pair.cert.der().clone(), request)
    } else {
        stream.write_all(request.as_bytes()).unwrap();
        let mut answer = String::new();
        stream.read_to_string(&mut answer).unwrap();
        answer
    };
    let code: u16 = answer.split(' ').nth(1).unwrap().parse().unwrap();
    // the stop flushes the metrics
    relay.signal("TERM");
    assert_eq!(relay.code(), Some(0), "{case}: {}", relay.output());

    let mut metrics = Vec::new();
    while let Ok(request) = exported.recv_timeout(test_timeout()) {
        if request.starts_with(b"POST /v1/metrics") {
            metrics = request;
            if holds(&metrics, b"http.server.request.duration") {
                break;
            }
        }
    }
    for name in ["http.server.request.duration", REFUSED_LOOKUPS] {
        assert!(holds(&metrics, name.as_bytes()), "{case}: no {name}");
    }
    assert_collector_counts(&metrics, tls, case);
    let want: [(&str, &str); 5] = [
        ("http.request.method", "POST"),
        ("url.scheme", if tls { "https" } else { "http" }),
        ("network.protocol.name", "http"),
        ("network.protocol.version", "1.1"),
        ("http.route", "/ofrep/v1/evaluate/flags/{flagKey}"),
    ];
    for (key, value) in want {
        assert!(
            holds(&metrics, &string_attribute(key, value)),
            "{case}: {key}={value} is not in the export"
        );
    }
    // `AnyValue { int_value }`, a varint of two bytes for a status
    let [low, high] = [code & 0x7f | 0x80, code >> 7].map(|b| u8::try_from(b).unwrap());
    let status = [
        b"http.response.status_code".as_slice(),
        &[0x12, 3, 0x18, low, high],
    ]
    .concat();
    assert!(
        holds(&metrics, &status),
        "{case}: status {code} is not in the export"
    );
    assert!(
        !holds(&metrics, b"error.type"),
        "{case}: Go sets no error.type"
    );
    // Go names the server only by a configured name, and the relay configures none
    for absent in [b"server.address".as_slice(), b"server.port"] {
        assert!(!holds(&metrics, absent), "{case}: a server named");
    }
}

/// The answer to one request over TLS, to a relay whose certificate is `trusted`.
fn over_tls(
    stream: TcpStream,
    trusted: rustls::pki_types::CertificateDer<'static>,
    request: &str,
) -> String {
    let mut roots = rustls::RootCertStore::empty();
    roots.add(trusted).unwrap();
    let provider = Arc::new(rustls::crypto::aws_lc_rs::default_provider());
    let client = rustls::ClientConfig::builder_with_provider(provider)
        .with_safe_default_protocol_versions()
        .unwrap()
        .with_root_certificates(roots)
        .with_no_client_auth();
    let name = rustls::pki_types::ServerName::try_from("localhost").unwrap();
    let session = rustls::ClientConnection::new(Arc::new(client), name).unwrap();
    let mut stream = rustls::StreamOwned::new(session, stream);
    stream.write_all(request.as_bytes()).unwrap();
    let mut answer = String::new();
    // the relay may close without a TLS close notice: what was read is the answer
    let _ = stream.read_to_string(&mut answer);
    answer
}

fn holds(bytes: &[u8], want: &[u8]) -> bool {
    bytes.windows(want.len()).any(|w| w == want)
}

/// The protobuf form of a short string attribute: the key, then `AnyValue { string_value }`.
fn string_attribute(key: &str, value: &str) -> Vec<u8> {
    let len = u8::try_from(value.len()).unwrap();
    [
        key.as_bytes(),
        &[0x12, len.saturating_add(2), 0x0a, len],
        value.as_bytes(),
    ]
    .concat()
}

/// Read one export with its body and answer it.
fn export(stream: &mut TcpStream) -> Vec<u8> {
    let mut request = Vec::new();
    let mut chunk = [0; 4096];
    while let Ok(read @ 1..) = stream.read(&mut chunk) {
        request.extend_from_slice(&chunk[..read]);
        if let Some(head) = request.windows(4).position(|w| w == b"\r\n\r\n") {
            let length = String::from_utf8_lossy(&request[..head])
                .to_ascii_lowercase()
                .lines()
                .find_map(|line| line.strip_prefix("content-length:")?.trim().parse().ok())
                .unwrap_or(0_usize);
            if request.len().saturating_sub(head.saturating_add(4)) >= length {
                break;
            }
        }
    }
    let _ = stream.write_all(b"HTTP/1.1 200 OK\r\nContent-Length: 0\r\nConnection: close\r\n\r\n");
    request
}

#[test]
fn a_second_signal_ends_the_drain_at_once_with_code_1() {
    struct Case {
        name: &'static str,
        signals: [&'static str; 2],
    }
    let cases = [
        Case {
            name: "term then term",
            signals: ["TERM", "TERM"],
        },
        Case {
            name: "term then int",
            signals: ["TERM", "INT"],
        },
        Case {
            name: "int then term",
            signals: ["INT", "TERM"],
        },
    ];
    for case in cases {
        let port = free_port();
        let site = Site::new(port, &shutdown("60s"));
        let config = site.config();
        let mut relay = Relay::start(
            site.dir.path(),
            &[],
            &[("SEMAPHORE_CONFIG", config.to_str().unwrap())],
        );
        assert!(ready(&mut relay, port), "{}: not ready", case.name);
        relay.signal(case.signals[0]);
        assert!(
            until(|| status(port, "/readyz") == Some(503)),
            "{}: readiness did not turn off",
            case.name
        );
        assert!(
            relay.child.try_wait().unwrap().is_none(),
            "{}: ended during the drain delay on one signal",
            case.name
        );
        relay.signal(case.signals[1]);
        assert_eq!(relay.code(), Some(1), "{}", case.name);
        assert!(
            relay.output().contains("the drain delay was cut short"),
            "{}: {}",
            case.name,
            relay.output()
        );
    }
}

/// A request whose body never ends. The `100 Continue` answer proves that the relay is reading it.
fn in_flight_request(port: u16) -> TcpStream {
    let mut stream = TcpStream::connect(("127.0.0.1", port)).unwrap();
    stream.set_read_timeout(Some(test_timeout())).unwrap();
    write!(
        stream,
        "POST /ofrep/v1/evaluate/flags/f HTTP/1.1\r\nHost: x\r\nX-API-Key: k1\r\nContent-Type: application/json\r\nContent-Length: 100\r\nExpect: 100-continue\r\n\r\n"
    )
    .unwrap();
    let mut answer = [0; b"HTTP/1.1 100 Continue\r\n\r\n".len()];
    stream.read_exact(&mut answer).unwrap();
    assert_eq!(&answer, b"HTTP/1.1 100 Continue\r\n\r\n");
    stream
}

/// semaphore `TestShutdownContextEndedDuringTheHTTPDrain`.
#[test]
fn a_second_signal_ends_the_wait_for_a_request_in_flight_with_code_1() {
    struct Case {
        name: &'static str,
        second: &'static str,
    }
    let cases = [
        Case {
            name: "term again",
            second: "TERM",
        },
        Case {
            name: "int",
            second: "INT",
        },
    ];
    for case in cases {
        let port = free_port();
        // the longest timeout the relay takes; a stop that it ends exits 0 without the line below, so the row holds
        // whatever the guard is
        let site = Site::new(port, "  shutdown: {drainDelay: 0s, timeout: 600s}\n");
        // the evaluation routes need a key: without one the body is never read
        std::fs::write(
            site.dir.path().join("flags.yaml"),
            "f:\n  variations: {a: 1, b: 2}\n  defaultRule: {variation: a}\n",
        )
        .unwrap();
        std::fs::write(
            site.dir.path().join("flagsets").join("s.yaml"),
            "name: s\napiKeys: [k1]\nflags:\n  - key: flags.yaml\n",
        )
        .unwrap();
        let config = site.config();
        let mut relay = Relay::start(
            site.dir.path(),
            &[],
            &[("SEMAPHORE_CONFIG", config.to_str().unwrap())],
        );
        assert!(ready(&mut relay, port), "{}: {}", case.name, relay.output());
        let mut request = in_flight_request(port);
        relay.signal("TERM");
        assert!(
            until(|| TcpStream::connect(("127.0.0.1", port)).is_err()),
            "{}: the listener stayed open: {}",
            case.name,
            relay.output()
        );
        assert!(
            relay.child.try_wait().unwrap().is_none(),
            "{}: did not wait for the request in flight: {}",
            case.name,
            relay.output()
        );
        relay.signal(case.second);
        assert_eq!(relay.code(), Some(1), "{}: {}", case.name, relay.output());
        assert!(
            relay.output().contains("shutdown: stopped hard"),
            "{}: {}",
            case.name,
            relay.output()
        );
        let mut answer = Vec::new();
        // the end may be a close or a reset
        let _ = request.read_to_end(&mut answer);
        assert_eq!(
            answer,
            Vec::<u8>::new(),
            "{}: nothing is answered",
            case.name
        );
    }
}

#[test]
fn a_single_signal_ends_after_the_drain_delay_with_code_0() {
    let port = free_port();
    let site = Site::new(port, &shutdown("1s"));
    let config = site.config();
    let mut relay = Relay::start(
        site.dir.path(),
        &[],
        &[("SEMAPHORE_CONFIG", config.to_str().unwrap())],
    );
    assert!(ready(&mut relay, port));
    let signalled = Instant::now();
    relay.signal("TERM");
    assert_eq!(relay.code(), Some(0));
    assert!(
        signalled.elapsed() >= Duration::from_secs(1),
        "the relay ended before its drain delay of 1s: {:?}",
        signalled.elapsed()
    );
}

#[test]
fn sighup_reads_the_bootstrap_file_again_and_the_relay_keeps_serving() {
    struct Case {
        name: &'static str,
        text: fn(&Site, u16) -> String,
        logged: &'static str,
    }
    let cases = [
        Case {
            name: "the same file",
            text: |site, port| site.bootstrap(port, ""),
            logged: "nothing that needs a restart changed",
        },
        Case {
            name: "another poll interval",
            text: |site, port| {
                site.bootstrap(port, "")
                    .replace("jitter: 0", "jitter: 0\n  pollInterval: 30s")
            },
            logged: "bootstrap settings changed that need a restart",
        },
        Case {
            name: "a file that does not load",
            text: |_, _| "version: 2\nbogus: true\n".to_owned(),
            logged: "the reload of the bootstrap file was refused, the relay keeps its settings",
        },
        Case {
            name: "a file without flag sources",
            text: |_, _| "version: 2\n".to_owned(),
            logged: "the reload of the bootstrap file was refused, the relay keeps its settings",
        },
        Case {
            name: "a source on a connection that does not run",
            text: |site, port| {
                site.bootstrap(port, "")
                    .replace("connection: control", "connection: nope")
            },
            logged: "the reload of the bootstrap file was refused, the relay keeps its settings",
        },
    ];
    for case in cases {
        let port = free_port();
        let site = Site::new(port, "");
        let config = site.config();
        let mut relay = Relay::start(
            site.dir.path(),
            &[],
            &[("SEMAPHORE_CONFIG", config.to_str().unwrap())],
        );
        assert!(ready(&mut relay, port), "{}: not ready", case.name);
        site.write(&(case.text)(&site, port));
        relay.signal("HUP");
        assert!(
            relay.has_logged(case.logged),
            "{}: {}",
            case.name,
            relay.output()
        );
        assert_eq!(status(port, "/readyz"), Some(200), "{}", case.name);
        assert!(
            relay.child.try_wait().unwrap().is_none(),
            "{}: ended",
            case.name
        );
        // a second reload works as well: the signal is not used up. A change that needs a restart is logged once for
        // each change of the list, so the file changes again.
        let again = (case.text)(&site, port);
        site.write(&if case.logged.contains("need a restart") {
            again.replace("jitter: 0", "jitter: 0.1")
        } else {
            again
        });
        relay.signal("HUP");
        assert!(relay.has_logged_times(case.logged, 2), "{}", case.name);
    }
}

/// The status of the evaluation of the flag `f` with `key`, none when nothing answers.
fn evaluate(port: u16, key: &str) -> Option<u16> {
    evaluate_with(port, &format!("X-API-Key: {key}\r\n"))
}

/// The same request without a key.
fn evaluate_keyless(port: u16) -> Option<u16> {
    evaluate_with(port, "")
}

fn evaluate_with(port: u16, header: &str) -> Option<u16> {
    let body = r#"{"context":{"targetingKey":"u"}}"#;
    let mut stream = TcpStream::connect(("127.0.0.1", port)).ok()?;
    stream.set_read_timeout(Some(test_timeout())).ok()?;
    write!(
        stream,
        "POST /ofrep/v1/evaluate/flags/f HTTP/1.0\r\nHost: x\r\n{header}Content-Type: application/json\r\nContent-Length: {}\r\n\r\n{body}",
        body.len()
    )
    .ok()?;
    let mut text = String::new();
    stream.read_to_string(&mut text).ok()?;
    text.split(' ').nth(1)?.parse().ok()
}

#[test]
fn sighup_applies_a_changed_source_list_while_the_relay_keeps_serving() {
    struct Case {
        name: &'static str,
        sources: &'static [&'static str],
        /// The answer to the key of the flag set `a` and of the flag set `b`.
        want: (u16, u16),
        ready: &'static str,
    }
    let cases = [
        Case {
            name: "another source",
            sources: &["b/"],
            want: (401, 200),
            ready: "serving",
        },
        Case {
            name: "a source added",
            sources: &["b/", "a/"],
            want: (200, 200),
            ready: "serving",
        },
        Case {
            name: "the same sources in another order",
            sources: &["a/", "b/"],
            want: (200, 200),
            ready: "serving",
        },
        Case {
            name: "a source removed",
            sources: &["a/"],
            want: (200, 401),
            ready: "serving",
        },
        Case {
            name: "a source that cannot be listed",
            sources: &["loop/"],
            want: (401, 401),
            ready: "degraded",
        },
        Case {
            name: "the first source again",
            sources: &["a/"],
            want: (200, 401),
            ready: "serving",
        },
    ];
    let port = free_port();
    let site = Site::new(port, "");
    // a looping link where a directory is asked for: the listing fails
    std::os::unix::fs::symlink("loop", site.dir.path().join("loop")).unwrap();
    for set in ["a", "b"] {
        let dir = site.dir.path().join(set);
        std::fs::create_dir(&dir).unwrap();
        // a fake key that is only the name of the set
        let text = format!("name: {set}\napiKeys: [{set}]\nflags:\n  - key: f.yaml\n");
        std::fs::write(dir.join("set.yaml"), text).unwrap();
    }
    let flags = "f:\n  variations: {a: 1}\n  defaultRule: {variation: a}\n";
    std::fs::write(site.dir.path().join("f.yaml"), flags).unwrap();
    let listed = |sources: &[&str]| {
        let lines: Vec<String> = sources
            .iter()
            .map(|prefix| format!("    - {{connection: control, prefix: {prefix}}}\n"))
            .collect();
        site.bootstrap(port, "").replace(
            "    - {connection: control, prefix: flagsets/}\n",
            &lines.concat(),
        )
    };
    site.write(&listed(&["a/"]));
    let config = site.config();
    let mut relay = Relay::start(
        site.dir.path(),
        &[],
        &[("SEMAPHORE_CONFIG", config.to_str().unwrap())],
    );
    assert!(ready(&mut relay, port), "start: not ready");
    assert_eq!(evaluate(port, "a"), Some(200), "start");
    for case in cases {
        site.write(&listed(case.sources));
        relay.signal("HUP");
        let state = format!("\"state\":\"{}\"", case.ready);
        let mut got = (None, None, String::new());
        let matched = until(|| {
            got = (
                evaluate(port, "a"),
                evaluate(port, "b"),
                body(port, "/readyz"),
            );
            got.0 == Some(case.want.0) && got.1 == Some(case.want.1) && got.2.contains(&state)
        });
        assert!(matched, "{}: {got:?}\n{}", case.name, relay.output());
        assert_eq!(status(port, "/readyz"), Some(200), "{}", case.name);
    }
    assert!(
        !relay.output().contains("need a restart"),
        "{}",
        relay.output()
    );
}

/// API keys, in base64: plain strings as an operator writes them.
const FIRST_KEY: &str = "cmVsYXktb2xkLWtleQ==";
const SECOND_KEY: &str = "cmVsYXktbmV3LWtleQ==";
const SET_KEY: &str = "cmVsYXktb3RoZXIta2V5";

fn decoded(text: &str) -> String {
    let bytes = base64::engine::general_purpose::STANDARD
        .decode(text)
        .unwrap();
    String::from_utf8(bytes).unwrap()
}

/// A site with the flag files `f.yaml` (the flag `f`) and `g.yaml` (the flag `g`), and a flag set file with a key and one that is refused.
fn site_with_flags_block(port: u16) -> Site {
    let site = Site::new(port, "");
    let root = site.dir.path();
    for flag in ["f", "g"] {
        let text = format!("{flag}:\n  variations: {{a: 1}}\n  defaultRule: {{variation: a}}\n");
        std::fs::write(root.join(format!("{flag}.yaml")), text).unwrap();
    }
    let set = format!("apiKeys: [{}]\nflags:\n  - key: f.yaml\n", decoded(SET_KEY));
    std::fs::write(root.join("flagsets").join("s.yaml"), set).unwrap();
    // neither keys nor `public: true`: refused, and counted in `/info`
    let open = "flags:\n  - key: g.yaml\n";
    std::fs::write(root.join("flagsets").join("t.yaml"), open).unwrap();
    site
}

/// The `flags` block that reads `file` under `keys` (base64).
fn flags_block(keys: &[&str], file: &str) -> String {
    let keys: Vec<String> = keys.iter().map(|key| decoded(key)).collect();
    format!(
        "flags:\n  apiKeys: [{}]\n  sources: [{{connection: control, key: {file}}}]\n",
        keys.join(", ")
    )
}

/// One reload of the `flags` block.
struct BlockCase {
    name: &'static str,
    /// The `flags` block of the file, empty for none.
    block: String,
    /// The answers of the flag `f` to the first key, the second key, the key of the flag set file and no key.
    want: (u16, u16, u16, u16),
    logged: &'static str,
    /// How often the relay has said by now that the flag set of the block turns public.
    warned: usize,
}

const PUBLIC: &str = "it is served without an API key (public)";
const APPLIED: &str = "reload: the flag sources changed and are applied";
const REFUSED: &str = "the reload of the bootstrap file was refused, the relay keeps its settings";

/// The reloads, one after the other.
fn flags_block_cases() -> Vec<BlockCase> {
    vec![
        BlockCase {
            name: "a key added",
            block: flags_block(&[FIRST_KEY, SECOND_KEY], "f.yaml"),
            want: (200, 200, 200, 401),
            logged: APPLIED,
            warned: 0,
        },
        BlockCase {
            name: "a key removed",
            block: flags_block(&[SECOND_KEY], "f.yaml"),
            want: (401, 200, 200, 401),
            logged: APPLIED,
            warned: 0,
        },
        BlockCase {
            name: "a refused file: a key that is not a string",
            block: flags_block(&[FIRST_KEY], "f.yaml").replace("apiKeys: [", "apiKeys: [7, "),
            want: (401, 200, 200, 401),
            logged: REFUSED,
            warned: 0,
        },
        BlockCase {
            name: "a refused file: a source on a connection that does not run",
            block: flags_block(&[FIRST_KEY], "f.yaml").replace("control", "nope"),
            want: (401, 200, 200, 401),
            logged: REFUSED,
            warned: 0,
        },
        BlockCase {
            name: "another flag file, without the flag",
            block: flags_block(&[SECOND_KEY], "g.yaml"),
            want: (401, 404, 200, 401),
            logged: APPLIED,
            warned: 0,
        },
        BlockCase {
            name: "the block removed",
            block: String::new(),
            want: (401, 401, 200, 401),
            logged: APPLIED,
            warned: 0,
        },
        BlockCase {
            name: "the block added",
            block: flags_block(&[FIRST_KEY], "f.yaml"),
            want: (200, 401, 200, 401),
            logged: APPLIED,
            warned: 0,
        },
        BlockCase {
            name: "every key removed",
            block: flags_block(&[], "f.yaml"),
            want: (401, 401, 200, 200),
            logged: APPLIED,
            warned: 1,
        },
        BlockCase {
            name: "another flag file, still without a key",
            block: flags_block(&[], "g.yaml"),
            want: (401, 401, 200, 404),
            logged: APPLIED,
            warned: 1,
        },
        BlockCase {
            name: "the block removed again",
            block: String::new(),
            want: (401, 401, 200, 401),
            logged: APPLIED,
            warned: 1,
        },
        BlockCase {
            name: "the block added without a key",
            block: flags_block(&[], "f.yaml"),
            want: (401, 401, 200, 200),
            logged: APPLIED,
            warned: 2,
        },
    ]
}

#[test]
fn sighup_applies_the_flags_block_and_refuses_a_removed_key() {
    let (port, ops) = (free_port(), free_port());
    let site = site_with_flags_block(port);
    // `/info` is on the ops listener, in every version of the file
    let file = |block: &str| {
        let api = format!("address: \"127.0.0.1:{port}\"}}\n");
        let both = format!("{api}    - {{name: ops, role: ops, address: \"127.0.0.1:{ops}\"}}\n");
        site.bootstrap(port, block).replace(&api, &both)
    };
    site.write(&file(&flags_block(&[FIRST_KEY], "f.yaml")));
    let config = site.config();
    let mut relay = Relay::start(
        site.dir.path(),
        &[],
        &[("SEMAPHORE_CONFIG", config.to_str().unwrap())],
    );
    assert!(ready(&mut relay, port), "not ready: {}", relay.output());
    let (first, second, set) = (decoded(FIRST_KEY), decoded(SECOND_KEY), decoded(SET_KEY));
    let answers = || {
        (
            evaluate(port, &first).unwrap_or_default(),
            evaluate(port, &second).unwrap_or_default(),
            evaluate(port, &set).unwrap_or_default(),
            evaluate_keyless(port).unwrap_or_default(),
        )
    };
    assert_eq!(answers(), (200, 401, 200, 401), "start");
    // what `/info` says about the refused flag set files: no reload of the `flags` block changes it
    let invalid = || {
        let loader = info(ops).map(|info| info["config"]["flagSources"].clone());
        loader.map(|loader| (loader["invalidCount"].clone(), loader["invalid"].clone()))
    };
    assert!(
        until(|| invalid().is_some_and(|(count, _)| count == 1)),
        "{:?}",
        invalid()
    );
    let refused = invalid();
    for case in flags_block_cases() {
        let times = relay.output().matches(case.logged).count();
        site.write(&file(&case.block));
        relay.signal("HUP");
        assert!(
            relay.has_logged_times(case.logged, times.saturating_add(1)),
            "{}: {}",
            case.name,
            relay.output()
        );
        let mut got = (0, 0, 0, 0);
        let matched = until(|| {
            got = answers();
            got == case.want
        });
        assert!(matched, "{}: {got:?}\n{}", case.name, relay.output());
        assert_eq!(status(port, "/readyz"), Some(200), "{}", case.name);
        assert_eq!(invalid(), refused, "{}", case.name);
        // the log is written by a thread of its own: wait for the lines
        if case.warned > 0 {
            assert!(relay.has_logged_times(PUBLIC, case.warned), "{}", case.name);
        }
        let output = relay.output();
        assert_eq!(
            output.matches(PUBLIC).count(),
            case.warned,
            "{}: {output}",
            case.name
        );
    }
    let output = relay.output();
    assert!(!output.contains("need a restart"), "{output}");
    for key in [first, second, set] {
        assert!(!output.contains(&key), "a key is in the log");
    }
}

/// Whether a file below `dir` holds `text`.
fn dir_holds(dir: &Path, text: &str) -> bool {
    let Ok(entries) = std::fs::read_dir(dir) else {
        return false;
    };
    entries.flatten().any(|entry| {
        let path = entry.path();
        if path.is_dir() {
            dir_holds(&path, text)
        } else {
            std::fs::read(&path).is_ok_and(|bytes| String::from_utf8_lossy(&bytes).contains(text))
        }
    })
}

#[test]
fn a_restored_copy_does_not_bring_back_a_key_that_a_reload_removed() {
    let port = free_port();
    let site = site_with_flags_block(port);
    let cache = site.dir.path().join("cache");
    let text = |keys: &[&str]| {
        let extra = format!(
            "cacheDir: {}\n{}",
            cache.display(),
            flags_block(keys, "f.yaml")
        );
        site.bootstrap(port, &extra)
    };
    site.write(&text(&[FIRST_KEY]));
    let config = site.config();
    let env = [("SEMAPHORE_CONFIG", config.to_str().unwrap())];
    let (first, second) = (decoded(FIRST_KEY), decoded(SECOND_KEY));
    let mut relay = Relay::start(site.dir.path(), &[], &env);
    assert!(ready(&mut relay, port), "not ready: {}", relay.output());
    assert!(
        until(|| dir_holds(&cache, &first)),
        "the key was never saved"
    );

    site.write(&text(&[SECOND_KEY]));
    relay.signal("HUP");
    assert!(
        until(|| dir_holds(&cache, &second) && !dir_holds(&cache, &first)),
        "the copy keeps the removed key: {}",
        relay.output()
    );
    assert_eq!(evaluate(port, &first), Some(401), "after the reload");
    drop(relay);

    // the flag file is gone, so only the copy can answer
    std::fs::remove_file(site.dir.path().join("f.yaml")).unwrap();
    let mut relay = Relay::start(site.dir.path(), &[], &env);
    assert!(
        until(|| evaluate(port, &second) == Some(200)),
        "the copy does not serve: {}",
        relay.output()
    );
    assert_eq!(evaluate(port, &first), Some(401), "after the restart");
    assert_eq!(relay.child.try_wait().unwrap(), None, "{}", relay.output());
    drop(relay);

    // the file removes every key: what was saved for key holders is not served without one
    site.write(&text(&[]));
    let mut relay = Relay::start(site.dir.path(), &[], &env);
    let set = decoded(SET_KEY);
    assert!(
        until(|| evaluate(port, &set) == Some(200)),
        "the copy does not serve: {}",
        relay.output()
    );
    assert_eq!(evaluate_keyless(port), Some(401), "without a key");
    assert_eq!(relay.child.try_wait().unwrap(), None, "{}", relay.output());
}

/// The answer to `GET path`, empty when nothing answers.
fn body(port: u16, path: &str) -> String {
    let answer = || {
        let mut stream = TcpStream::connect(("127.0.0.1", port)).ok()?;
        stream.set_read_timeout(Some(test_timeout())).ok()?;
        write!(stream, "GET {path} HTTP/1.0\r\nHost: x\r\n\r\n").ok()?;
        let mut text = String::new();
        stream.read_to_string(&mut text).ok()?;
        Some(text)
    };
    answer().unwrap_or_default()
}

#[test]
fn a_reload_names_the_settings_that_need_a_restart_and_nothing_else() {
    struct Case {
        name: &'static str,
        text: fn(&Site, u16) -> String,
        settings: &'static str,
        /// What the `server` block of the first file holds.
        server: &'static str,
    }
    let cases = [
        Case {
            name: "a moved listener",
            text: |site, port| {
                let moved = port.wrapping_add(1).to_string();
                site.bootstrap(port, "").replace(&port.to_string(), &moved)
            },
            settings: "\"settings\":\"server.listeners\"",
            server: "",
        },
        Case {
            name: "a poll interval and a listener",
            text: |site, port| {
                let moved = port.wrapping_add(1).to_string();
                site.bootstrap(port, "")
                    .replace(&port.to_string(), &moved)
                    .replace("jitter: 0", "jitter: 0\n  pollInterval: 30s")
            },
            settings: "\"settings\":\"flagSets.pollInterval,server.listeners\"",
            server: "",
        },
        // semaphore compares the text of a URL setting, not what it names
        Case {
            name: "a base URL with a slash more",
            text: |site, port| {
                site.bootstrap(
                    port,
                    "  streams: {sse: {enabled: true, publicUrl: \"https://a.com/\"}}\n",
                )
            },
            settings: "\"settings\":\"server.streams\"",
            server: "  streams: {sse: {enabled: true, publicUrl: \"https://a.com\"}}\n",
        },
        Case {
            name: "an origin in other letters",
            text: |site, port| {
                site.bootstrap(
                    port,
                    "  streams: {sse: {enabled: true}, allowedOrigins: [\"https://a.com\"]}\n",
                )
            },
            settings: "\"settings\":\"server.streams\"",
            server: "  streams: {sse: {enabled: true}, allowedOrigins: [\"https://A.com\"]}\n",
        },
    ];
    for case in cases {
        let port = free_port();
        let site = Site::new(port, "");
        let config = site.config();
        site.write(&site.bootstrap(port, case.server));
        let mut relay = Relay::start(
            site.dir.path(),
            &[],
            &[("SEMAPHORE_CONFIG", config.to_str().unwrap())],
        );
        assert!(ready(&mut relay, port), "{}: not ready", case.name);
        site.write(&(case.text)(&site, port));
        relay.signal("HUP");
        assert!(
            relay.has_logged(case.settings),
            "{}: {}",
            case.name,
            relay.output()
        );
        let output = relay.output();
        let line = output.lines().find(|l| l.contains(case.settings)).unwrap();
        assert!(
            line.contains("WARN") || line.contains("\"warn\""),
            "{}: {line}",
            case.name
        );
        assert!(
            !line.contains("other/") && !line.contains("127.0.0.1"),
            "{}: {line}",
            case.name
        );
    }
}

#[test]
fn a_reload_names_the_ignored_keys_again_only_when_they_changed() {
    const MESSAGE: &str = "bootstrap keys not supported by this relay are ignored";
    let port = free_port();
    let site = Site::new(port, "");
    let config = site.config();
    let first = format!(
        "{}observability: {{metrics: {{}}}}\n",
        site.bootstrap(port, "")
    );
    site.write(&first);
    let mut relay = Relay::start(
        site.dir.path(),
        &[],
        &[("SEMAPHORE_CONFIG", config.to_str().unwrap())],
    );
    assert!(ready(&mut relay, port), "not ready");
    let lines = |relay: &Relay| relay.output().matches(MESSAGE).count();
    relay.signal("HUP");
    assert!(relay.has_logged("nothing that needs a restart"));
    assert_eq!(lines(&relay), 1, "{}", relay.output());
    site.write(&format!("{first}notifiers: {{}}\n"));
    relay.signal("HUP");
    assert!(
        relay.has_logged("notifiers,observability.metrics"),
        "{}",
        relay.output()
    );
    assert_eq!(lines(&relay), 2, "{}", relay.output());
}

#[test]
fn a_sighup_after_the_stop_signal_is_not_read() {
    let port = free_port();
    let site = Site::new(port, &shutdown("60s"));
    let config = site.config();
    let mut relay = Relay::start(
        site.dir.path(),
        &[],
        &[("SEMAPHORE_CONFIG", config.to_str().unwrap())],
    );
    assert!(ready(&mut relay, port));
    relay.signal("TERM");
    assert!(until(|| status(port, "/readyz") == Some(503)));
    site.write("version: 2\nbogus: true\n");
    relay.signal("HUP");
    relay.signal("TERM");
    assert_eq!(relay.code(), Some(1));
    // the line of the first applied change is no reload of the bootstrap file
    let output = relay.output().replace("runtime reload", "");
    assert!(!output.contains("reload"), "{output}");
}

/// The environment of a row, as the binary would read it.
fn environment(pairs: &'static [(&'static str, &'static str)]) -> Environment {
    Environment::read(|name| {
        pairs
            .iter()
            .find(|(key, _)| *key == name)
            .map(|(_, value)| (*value).to_owned())
    })
}

fn given(g: &semaffore_config::Given) -> (&str, &str) {
    (g.value.as_str(), g.source.as_str())
}

#[test]
fn the_variables_resolve_to_overrides_with_their_source() {
    struct Case {
        name: &'static str,
        env: &'static [(&'static str, &'static str)],
        config: Option<&'static str>,
        listen: Option<(&'static str, &'static str)>,
        cache_dir: Option<(&'static str, &'static str)>,
    }
    let cases = [
        Case {
            name: "nothing set",
            env: &[],
            config: None,
            listen: None,
            cache_dir: None,
        },
        Case {
            name: "the config variable",
            env: &[("SEMAPHORE_CONFIG", "v.yaml")],
            config: Some("v.yaml"),
            listen: None,
            cache_dir: None,
        },
        Case {
            name: "the listen variable",
            env: &[("SEMAPHORE_LISTEN", "b:2")],
            config: None,
            listen: Some(("b:2", "environment variable SEMAPHORE_LISTEN")),
            cache_dir: None,
        },
        Case {
            name: "an empty variable is not set",
            env: &[("SEMAPHORE_LISTEN", ""), ("SEMAPHORE_CONFIG", "")],
            config: None,
            listen: None,
            cache_dir: None,
        },
        Case {
            name: "the cache dir variable",
            env: &[("SEMAPHORE_CACHE_DIR", "/c")],
            config: None,
            listen: None,
            cache_dir: Some(("/c", "environment variable SEMAPHORE_CACHE_DIR")),
        },
    ];
    for case in cases {
        let got = resolve(&environment(case.env));
        assert_eq!(got.config, case.config.map(PathBuf::from), "{}", case.name);
        assert_eq!(
            got.overrides.listen.as_ref().map(given),
            case.listen,
            "{}",
            case.name
        );
        assert_eq!(
            got.overrides.cache_dir.as_ref().map(given),
            case.cache_dir,
            "{}",
            case.name
        );
    }
}

#[test]
fn the_debug_form_of_the_environment_shows_names_only() {
    struct Case {
        name: &'static str,
        input: &'static [(&'static str, &'static str)],
        want: &'static str,
    }
    let cases = [
        Case {
            name: "nothing set",
            input: &[],
            want: "{}",
        },
        Case {
            name: "a collector URL and a path",
            input: &[
                (
                    "OTEL_EXPORTER_OTLP_ENDPOINT",
                    "http://collector:4318/private",
                ),
                ("SEMAPHORE_CONFIG", "v.yaml"),
            ],
            want: r#"{"OTEL_EXPORTER_OTLP_ENDPOINT", "SEMAPHORE_CONFIG"}"#,
        },
    ];
    for case in cases {
        let got = format!("{:?}", environment(case.input));
        assert_eq!(got, case.want, "{}", case.name);
    }
}

#[test]
fn the_other_variables_are_read_by_name() {
    let env = Environment::read(|name| match name {
        "SEMAPHORE_LOG_LEVEL" => Some("debug".to_owned()),
        "SEMAPHORE_LOG_FORMAT" => Some("text".to_owned()),
        "SEMAPHORE_OPS_LISTEN" => Some("o:3".to_owned()),
        "SEMAPHORE_SHUTDOWN_DRAIN_DELAY" => Some("2s".to_owned()),
        "SEMAPHORE_SHUTDOWN_TIMEOUT" => Some("3s".to_owned()),
        _ => None,
    });
    let got = resolve(&env).overrides;
    let sources = [
        (got.log_level, "debug", "SEMAPHORE_LOG_LEVEL"),
        (got.log_format, "text", "SEMAPHORE_LOG_FORMAT"),
        (got.ops_listen, "o:3", "SEMAPHORE_OPS_LISTEN"),
        (got.drain_delay, "2s", "SEMAPHORE_SHUTDOWN_DRAIN_DELAY"),
        (got.timeout, "3s", "SEMAPHORE_SHUTDOWN_TIMEOUT"),
    ];
    for (given, value, variable) in sources {
        let given = given.unwrap();
        assert_eq!(given.value, value, "{variable}");
        assert_eq!(given.source, format!("environment variable {variable}"));
    }
}

/// A row that starts the relay with arguments and variables and looks at where it serves and what it logs.
struct Row {
    name: &'static str,
    env: Vec<(&'static str, String)>,
    /// The port that must answer.
    port: u16,
    want_log: &'static str,
    /// The log has no JSON line.
    plain: bool,
    /// Text that must not be in the log.
    absent: &'static str,
    args: Vec<&'static str>,
}

fn row(name: &'static str, port: u16) -> Row {
    Row {
        name,
        env: Vec::new(),
        port,
        want_log: "",
        plain: false,
        absent: "",
        args: Vec::new(),
    }
}

fn run_rows(rows: Vec<Row>) {
    for row in rows {
        // a row that moves a listener serves somewhere else than the file says
        let moved = row.env.iter().any(|(name, _)| name.contains("LISTEN"));
        let site = Site::new(if moved { free_port() } else { row.port }, "");
        let config = site.config().display().to_string();
        let mut env: Vec<(&str, &str)> = vec![("SEMAPHORE_CONFIG", config.as_str())];
        env.extend(row.env.iter().map(|(k, v)| (*k, v.as_str())));
        let mut relay = Relay::start(site.dir.path(), &row.args, &env);
        assert!(
            ready(&mut relay, row.port),
            "{}: {}",
            row.name,
            relay.output()
        );
        if !row.want_log.is_empty() {
            assert!(
                relay.has_logged(row.want_log),
                "{}: {}",
                row.name,
                relay.output()
            );
        }
        // the log has its own writer: only the log of a relay that ended shows that a line was never written
        if !row.absent.is_empty() {
            relay.signal("TERM");
            assert_eq!(relay.code(), Some(0), "{}: {}", row.name, relay.output());
        }
        let output = relay.output();
        if row.plain {
            assert!(
                !output.trim_start().starts_with('{'),
                "{}: {output}",
                row.name
            );
        }
        if !row.absent.is_empty() {
            assert!(!output.contains(row.absent), "{}: {output}", row.name);
        }
    }
}

#[test]
fn the_listen_variables_move_the_listeners() {
    let (p1, p2) = (free_port(), free_port());
    run_rows(vec![
        Row {
            env: vec![("SEMAPHORE_LISTEN", format!("127.0.0.1:{p1}"))],
            ..row("SEMAPHORE_LISTEN", p1)
        },
        Row {
            env: vec![("SEMAPHORE_OPS_LISTEN", format!("127.0.0.1:{p2}"))],
            want_log: "ops listening",
            ..row("SEMAPHORE_OPS_LISTEN", p2)
        },
    ]);
}

#[test]
fn the_log_and_cache_variables_are_applied() {
    let (p1, p2, p3) = (free_port(), free_port(), free_port());
    run_rows(vec![
        Row {
            env: vec![
                ("SEMAPHORE_LOG_FORMAT", "text".into()),
                ("SEMAPHORE_LOG_LEVEL", "info".into()),
            ],
            plain: true,
            want_log: "listening",
            ..row("SEMAPHORE_LOG_FORMAT", p1)
        },
        Row {
            env: vec![("SEMAPHORE_LOG_LEVEL", "error".into())],
            absent: "listening",
            ..row("SEMAPHORE_LOG_LEVEL", p2)
        },
        Row {
            // not a directory, so the refusal shows that the variable reached the cache directory
            env: vec![("SEMAPHORE_CACHE_DIR", "/dev/null".into())],
            want_log: "cache directory refused",
            ..row("SEMAPHORE_CACHE_DIR", p3)
        },
    ]);
}

/// Which allocator the binary runs on; a sanitizer build keeps the system one.
#[test]
fn the_start_log_names_the_allocator() {
    let port = free_port();
    let site = Site::new(port, "");
    let config = site.config().display().to_string();
    let mut relay = Relay::start(site.dir.path(), &[], &[("SEMAPHORE_CONFIG", &config)]);
    assert!(ready(&mut relay, port), "{}", relay.output());
    // The sanitizer jobs say what they expect from outside: a build script that missed the sanitizer would name the
    // allocator of a plain build here too, and agree with itself.
    let name = semaffore_testhelpers::expected_allocator(cfg!(any(miri, system_allocator)));
    let want = format!("\"allocator\":\"{name}\"");
    // the log is written by a thread of its own: wait for the line
    assert!(relay.has_logged(&want), "{want} in {}", relay.output());
    let output = relay.output();
    assert!(output.contains(&want), "{want} in {output}");
}

#[test]
fn the_config_variable_starts_the_relay() {
    let port = free_port();
    let site = Site::new(port, "");
    let config = site.config().display().to_string();
    let mut relay = Relay::start(site.dir.path(), &[], &[("SEMAPHORE_CONFIG", &config)]);
    assert!(ready(&mut relay, port), "{}", relay.output());
}

#[test]
fn the_variables_of_the_shutdown_are_applied() {
    let port = free_port();
    let site = Site::new(port, "");
    let config = site.config().display().to_string();
    let mut relay = Relay::start(
        site.dir.path(),
        &[],
        &[
            ("SEMAPHORE_CONFIG", &config),
            ("SEMAPHORE_SHUTDOWN_DRAIN_DELAY", "60s"),
            ("SEMAPHORE_SHUTDOWN_TIMEOUT", "4s"),
        ],
    );
    assert!(ready(&mut relay, port));
    relay.signal("TERM");
    assert!(until(|| status(port, "/readyz") == Some(503)));
    assert!(
        relay.child.try_wait().unwrap().is_none(),
        "the drain delay of the variable was not kept"
    );
    relay.signal("TERM");
    assert_eq!(relay.code(), Some(1));
}

#[test]
fn a_bad_variable_is_refused_with_its_source() {
    struct Case {
        name: &'static str,
        env: &'static [(&'static str, &'static str)],
        want: &'static str,
    }
    let cases = [
        Case {
            name: "SEMAPHORE_LISTEN",
            env: &[("SEMAPHORE_LISTEN", "nonsense")],
            want: "server.listeners[0].address: invalid value: set by environment variable SEMAPHORE_LISTEN: expected host:port such as :1031",
        },
        Case {
            name: "SEMAPHORE_OPS_LISTEN",
            env: &[("SEMAPHORE_OPS_LISTEN", "nonsense")],
            want: "server.listeners[1].address: invalid value: set by environment variable SEMAPHORE_OPS_LISTEN: expected host:port such as :1031",
        },
        Case {
            name: "SEMAPHORE_LOG_LEVEL",
            env: &[("SEMAPHORE_LOG_LEVEL", "bogus")],
            want: "observability.logging.level: invalid value: set by environment variable SEMAPHORE_LOG_LEVEL: allowed values: debug, info, warn or error",
        },
        Case {
            name: "SEMAPHORE_LOG_FORMAT",
            env: &[("SEMAPHORE_LOG_FORMAT", "bogus")],
            want: "observability.logging.format: invalid value: set by environment variable SEMAPHORE_LOG_FORMAT: allowed values: json or text",
        },
        Case {
            name: "SEMAPHORE_SHUTDOWN_TIMEOUT",
            env: &[("SEMAPHORE_SHUTDOWN_TIMEOUT", "nonsense")],
            want: "server.shutdown.timeout: invalid duration: set by environment variable SEMAPHORE_SHUTDOWN_TIMEOUT: expected a positive duration such as \"30s\"",
        },
        Case {
            name: "SEMAPHORE_SHUTDOWN_TIMEOUT zero",
            env: &[("SEMAPHORE_SHUTDOWN_TIMEOUT", "0ms")],
            want: "server.shutdown.timeout: invalid duration: set by environment variable SEMAPHORE_SHUTDOWN_TIMEOUT",
        },
        Case {
            name: "SEMAPHORE_SHUTDOWN_DRAIN_DELAY",
            env: &[("SEMAPHORE_SHUTDOWN_DRAIN_DELAY", "-1s")],
            want: "server.shutdown.drainDelay: invalid duration: set by environment variable SEMAPHORE_SHUTDOWN_DRAIN_DELAY: expected a duration such as \"10s\" (\"0s\" for none)",
        },
    ];
    for case in cases {
        let site = Site::new(free_port(), "");
        let config = site.config().display().to_string();
        let mut env = vec![("SEMAPHORE_CONFIG", config.as_str())];
        env.extend(case.env);
        let mut relay = Relay::start(site.dir.path(), &[], &env);
        assert_eq!(relay.code(), Some(1), "{}: {}", case.name, relay.output());
        assert!(
            relay.output().contains(case.want),
            "{}: {}",
            case.name,
            relay.output()
        );
        // the error names the variable and never gives its value back
        for (_, value) in case.env {
            assert!(
                !relay.output().contains(value),
                "{}: the value is in the output: {}",
                case.name,
                relay.output()
            );
        }
    }
}

#[test]
fn a_variable_that_is_not_utf8_is_refused_with_its_name() {
    use std::os::unix::ffi::OsStrExt;
    struct Case {
        name: &'static str,
        variable: &'static str,
        want: &'static str,
    }
    let cases = [
        Case {
            name: "log level",
            variable: "SEMAPHORE_LOG_LEVEL",
            want: "set by environment variable SEMAPHORE_LOG_LEVEL",
        },
        Case {
            name: "listen address",
            variable: "SEMAPHORE_LISTEN",
            want: "set by environment variable SEMAPHORE_LISTEN",
        },
        Case {
            name: "cache directory",
            variable: "SEMAPHORE_CACHE_DIR",
            want: "semaffore: environment variable SEMAPHORE_CACHE_DIR: value is not UTF-8\n",
        },
    ];
    for case in cases {
        let site = Site::new(free_port(), "");
        let log = site.dir.path().join("relay.log");
        let file = std::fs::File::create(&log).unwrap();
        let mut child = clear_environment(&mut Command::new(env!("CARGO_BIN_EXE_semaffore")))
            .env("SEMAPHORE_CONFIG", site.config())
            .env(case.variable, std::ffi::OsStr::from_bytes(b"\xff\xfe"))
            .stdout(Stdio::from(file.try_clone().unwrap()))
            .stderr(Stdio::from(file))
            .spawn()
            .unwrap();
        let mut code = None;
        until(|| {
            code = child.try_wait().unwrap().and_then(|status| status.code());
            code.is_some()
        });
        // a relay that started instead of refusing is not left behind
        let _ = child.kill();
        let _ = child.wait();
        let output = std::fs::read_to_string(&log).unwrap_or_default();
        assert_eq!(code, Some(1), "{}: {output}", case.name);
        assert!(output.contains(case.want), "{}: {output}", case.name);
    }
}

#[test]
fn a_sighup_reads_the_file_with_the_variables_of_the_start() {
    let (file_port, port) = (free_port(), free_port());
    let site = Site::new(file_port, "");
    let config = site.config().display().to_string();
    let listen = format!("127.0.0.1:{port}");
    let mut relay = Relay::start(
        site.dir.path(),
        &[],
        &[("SEMAPHORE_CONFIG", &config), ("SEMAPHORE_LISTEN", &listen)],
    );
    assert!(ready(&mut relay, port), "{}", relay.output());
    relay.signal("HUP");
    assert!(
        relay.has_logged("nothing that needs a restart changed"),
        "the variable was not applied again: {}",
        relay.output()
    );
}

/// `@file` stands for the bootstrap file and `@missing` for a path with no file.
#[rstest]
#[case::config_with_an_equals_sign(&["--config=@file"], None)]
#[case::config_as_two_arguments(&["--config", "@file"], None)]
#[case::the_variable(&[], Some("@file"))]
#[case::the_flag_wins_over_the_variable(&["--config=@file"], Some("@missing"))]
#[case::an_empty_flag_leaves_the_variable(&["--config="], Some("@file"))]
#[case::given_twice_the_last_one_counts(&["--config=@missing", "--config", "@file"], None)]
#[case::between_version_false_and_the_end_of_the_flags(
    &["--version=false", "--config=@file", "--"],
    None
)]
fn the_relay_starts_from_the_config_flag_or_the_variable(
    #[case] args: &[&str],
    #[case] variable: Option<&str>,
) {
    let port = free_port();
    let site = Site::new(port, "");
    let file = site.config().display().to_string();
    let missing = site.dir.path().join("none.yaml").display().to_string();
    let fill = |text: &str| text.replace("@file", &file).replace("@missing", &missing);
    let args: Vec<String> = args.iter().map(|arg| fill(arg)).collect();
    let args: Vec<&str> = args.iter().map(String::as_str).collect();
    let variable = variable.map(fill);
    let env: Vec<(&str, &str)> = variable
        .iter()
        .map(|path| ("SEMAPHORE_CONFIG", path.as_str()))
        .collect();
    let mut relay = Relay::start(site.dir.path(), &args, &env);
    assert!(ready(&mut relay, port), "{}", relay.output());
}

/// The file names one address, the variables (when `variables`) a second one and the flags a third: the relay serves
/// on the ones of the flags.
#[rstest]
#[case::over_the_file(false)]
#[case::over_the_variables_and_the_file(true)]
fn the_listen_flags_move_the_listeners(#[case] variables: bool) {
    let (file, api, ops) = (free_port(), free_port(), free_port());
    let (variable_api, variable_ops) = (free_port(), free_port());
    let site = Site::new(file, "");
    let config = format!("--config={}", site.config().display());
    let listen = format!("127.0.0.1:{api}");
    let ops_listen = format!("--ops-listen=127.0.0.1:{ops}");
    let variable_listen = format!("127.0.0.1:{variable_api}");
    let variable_ops_listen = format!("127.0.0.1:{variable_ops}");
    let env = if variables {
        vec![
            ("SEMAPHORE_LISTEN", variable_listen.as_str()),
            ("SEMAPHORE_OPS_LISTEN", variable_ops_listen.as_str()),
        ]
    } else {
        Vec::new()
    };
    let mut relay = Relay::start(
        site.dir.path(),
        &[&config, "--listen", &listen, &ops_listen],
        &env,
    );
    assert!(ready(&mut relay, ops), "{}", relay.output());
    for port in [api, ops] {
        let want = format!("\"address\":\"127.0.0.1:{port}\"");
        assert!(relay.has_logged(&want), "{want} in {}", relay.output());
    }
    assert!(
        until(|| status(api, "/livez").is_some()),
        "{}",
        relay.output()
    );
    // the flags are applied again when the file is read again
    relay.signal("HUP");
    assert!(
        relay.has_logged("nothing that needs a restart changed"),
        "{}",
        relay.output()
    );
}

/// The row of [`the_log_and_cache_flags_are_applied`] that `port` serves.
fn flag_row(args: &[&'static str], port: u16) -> Row {
    Row {
        args: args.to_vec(),
        ..row("flags", port)
    }
}

#[rstest]
#[case::log_format(&["--log-format=text"], &[], "listening", "", true)]
#[case::log_level(&["--log-level", "error"], &[], "", "listening", false)]
#[case::log_flags_over_the_variables(
    &["--log-level=info", "--log-format=json"],
    &[("SEMAPHORE_LOG_LEVEL", "error"), ("SEMAPHORE_LOG_FORMAT", "text")],
    "\"message\":\"listening\"",
    "",
    false
)]
// not a directory, so the refusal shows that the flag reached the cache directory
#[case::cache_dir(&["--cache-dir=/dev/null"], &[], "cache directory refused", "", false)]
#[case::an_empty_cache_dir_turns_the_variable_off(
    &["--cache-dir="],
    &[("SEMAPHORE_CACHE_DIR", "/dev/null")],
    "",
    "cache directory refused",
    false
)]
fn the_log_and_cache_flags_are_applied(
    #[case] args: &[&'static str],
    #[case] env: &[(&'static str, &str)],
    #[case] want_log: &'static str,
    #[case] absent: &'static str,
    #[case] plain: bool,
) {
    run_rows(vec![Row {
        env: env
            .iter()
            .map(|(name, value)| (*name, (*value).to_owned()))
            .collect(),
        want_log,
        absent,
        plain,
        ..flag_row(args, free_port())
    }]);
}

#[test]
fn the_cache_dir_flag_wins_over_the_variable() {
    let port = free_port();
    let site = Site::new(port, "");
    let (flag, variable) = (
        site.dir.path().join("flag"),
        site.dir.path().join("variable"),
    );
    let args = [
        format!("--config={}", site.config().display()),
        format!("--cache-dir={}", flag.display()),
    ];
    let mut relay = Relay::start(
        site.dir.path(),
        &[&args[0], &args[1]],
        &[("SEMAPHORE_CACHE_DIR", variable.to_str().unwrap())],
    );
    assert!(ready(&mut relay, port), "{}", relay.output());
    assert!(until(|| dir_holds(&flag, "")), "{}", relay.output());
    assert!(!variable.exists(), "{}", relay.output());
}

#[rstest]
#[case::log_level("--log-level=loud", "set by flag --log-level")]
#[case::log_format("--log-format=xml", "set by flag --log-format")]
#[case::listen("--listen=nowhere", "set by flag --listen")]
#[case::ops_listen("--ops-listen=nowhere", "set by flag --ops-listen")]
fn a_bad_flag_value_is_refused_with_its_source(#[case] arg: &str, #[case] want: &str) {
    let site = Site::new(free_port(), "");
    let config = format!("--config={}", site.config().display());
    let mut relay = Relay::start(site.dir.path(), &[&config, arg], &[]);
    assert_eq!(relay.code(), Some(1), "{}", relay.output());
    assert!(relay.output().contains(want), "{}", relay.output());
}

#[rstest]
#[case::unknown_flag(&["--nope"], "unknown flag --nope")]
#[case::unknown_flag_after_help(&["--help", "--nope=x"], "unknown flag --nope")]
#[case::missing_value(
    &["--config"],
    "--config: invalid command line: --config=FILE needs a value"
)]
#[case::positional(&["serve"], "unexpected argument")]
#[case::an_empty_argument(&[""], "unexpected argument")]
#[case::version_with_a_value_that_is_no_bool(
    &["--version=maybe"],
    "--version: bool value must be true, 1, yes, false, 0 or no"
)]
#[case::version_with_an_empty_value(
    &["--version="],
    "--version: bool value must be true, 1, yes, false, 0 or no"
)]
fn a_command_line_that_does_not_parse_is_refused(#[case] args: &[&str], #[case] want: &str) {
    let dir = tempfile::tempdir().unwrap();
    let mut relay = Relay::start(dir.path(), args, &[]);
    assert_eq!(relay.code(), Some(2), "{}", relay.output());
    let usage = include_str!("fixtures/help.txt");
    assert_eq!(
        relay.output(),
        format!("semaffore: invalid command line: {want}\n\n{usage}")
    );
}

#[rstest]
#[case::long_help(&["--help"])]
#[case::short_help(&["-h"])]
#[case::help_wins_over_version(&["--help", "--version"])]
#[case::short_flags_together(&["-vh"])]
#[case::help_wins_over_a_config(&["--version", "--config=x.yaml", "-h"])]
fn help_prints_the_flags(#[case] args: &[&str]) {
    let dir = tempfile::tempdir().unwrap();
    let mut relay = Relay::start(dir.path(), args, &[]);
    assert_eq!(relay.code(), Some(0), "{}", relay.output());
    assert_eq!(relay.output(), include_str!("fixtures/help.txt"));
}

/// The release check reads this line, so it is held byte for byte.
#[rstest]
#[case::long_version(&["--version"])]
#[case::short_version(&["-v"])]
#[case::version_after_a_config(&["--config=x.yaml", "--version"])]
fn version_prints_the_version(#[case] args: &[&str]) {
    let dir = tempfile::tempdir().unwrap();
    let mut relay = Relay::start(dir.path(), args, &[]);
    assert_eq!(relay.code(), Some(0), "{}", relay.output());
    assert_eq!(
        relay.output(),
        format!("semaffore {}\n", semaffore_http::VERSION)
    );
}

#[test]
fn a_start_with_no_bootstrap_file_names_both_ways_to_give_it() {
    let dir = tempfile::tempdir().unwrap();
    let mut relay = Relay::start(dir.path(), &[], &[]);
    assert_eq!(relay.code(), Some(1), "{}", relay.output());
    assert_eq!(
        relay.output(),
        "semaffore: no bootstrap file given: use --config or SEMAPHORE_CONFIG\n"
    );
}

/// A server that takes every connection and never answers: a call into it is held open. The row reads how many
/// connections came. Dropping it stops the accept thread and the readers and joins them.
struct Hung {
    address: String,
    accepted: Arc<(Mutex<usize>, Condvar)>,
    stop: Arc<AtomicBool>,
    thread: Option<std::thread::JoinHandle<()>>,
}

impl Hung {
    fn start() -> Self {
        let listener = TcpListener::bind("127.0.0.1:0").unwrap();
        let address = listener.local_addr().unwrap().to_string();
        let accepted = Arc::new((Mutex::new(0_usize), Condvar::new()));
        let stop = Arc::new(AtomicBool::new(false));
        let (count, stopping) = (Arc::clone(&accepted), Arc::clone(&stop));
        let thread = std::thread::spawn(move || {
            let mut readers = Vec::new();
            while let Ok((mut stream, _)) = listener.accept() {
                if stopping.load(Ordering::SeqCst) {
                    break;
                }
                let (lock, cvar) = &*count;
                let mut seen = lock
                    .lock()
                    .unwrap_or_else(std::sync::PoisonError::into_inner);
                *seen = (*seen).saturating_add(1);
                cvar.notify_all();
                drop(seen);
                let held = stream.try_clone().unwrap();
                // the connection is read until the peer goes away or this server closes it; nothing is answered
                let reader = std::thread::spawn(move || {
                    let mut buffer = [0_u8; 64];
                    while stream.read(&mut buffer).is_ok_and(|read| read > 0) {}
                });
                readers.push((held, reader));
            }
            for (held, reader) in readers {
                let _ = held.shutdown(std::net::Shutdown::Both);
                let _ = reader.join();
            }
        });
        Self {
            address,
            accepted,
            stop,
            thread: Some(thread),
        }
    }

    fn reached(&self) -> bool {
        let (lock, cvar) = &*self.accepted;
        let seen = *cvar
            .wait_timeout_while(
                lock.lock()
                    .unwrap_or_else(std::sync::PoisonError::into_inner),
                test_timeout(),
                |count| *count == 0,
            )
            .unwrap_or_else(std::sync::PoisonError::into_inner)
            .0;
        seen > 0
    }
}

impl Drop for Hung {
    fn drop(&mut self) {
        self.stop.store(true, Ordering::SeqCst);
        // a connection wakes the accept thread, which sees the flag and ends
        let _ = TcpStream::connect(&self.address);
        if let Some(thread) = self.thread.take() {
            let _ = thread.join();
        }
    }
}

/// The second signal ends the last stage, the stop of OpenTelemetry, and the exit is clean: Go `stopTelemetry` returns
/// nothing, so a cut stage adds no error (the Go test of the name holds the core stop, see `shutdown_join.rs`). The
/// collector never answers.
#[test]
fn a_second_signal_ends_the_telemetry_stage_and_the_exit_is_clean() {
    struct Case {
        name: &'static str,
        shutdown: &'static str,
        want_code: Option<i32>,
    }
    let cases = [Case {
        name: "a collector that never answers, a timeout of a minute",
        shutdown: "drainDelay: 0s, timeout: 60s",
        want_code: Some(0),
    }];
    for case in cases {
        let port = free_port();
        let collector = Hung::start();
        let site = Site::new(
            port,
            &format!(
                "  shutdown: {{{}}}\nobservability:\n  tracing: {{otlpEndpoint: \"http://{}\"}}\n",
                case.shutdown, collector.address
            ),
        );
        let config = site.config();
        let mut relay = Relay::start(
            site.dir.path(),
            &[],
            &[("SEMAPHORE_CONFIG", config.to_str().unwrap())],
        );
        assert!(ready(&mut relay, port), "{}: {}", case.name, relay.output());
        relay.signal("TERM");
        assert!(
            relay.has_logged("shutdown: OpenTelemetry is stopping, last"),
            "{}: {}",
            case.name,
            relay.output()
        );
        assert!(
            collector.reached(),
            "{}: the last spans were not sent",
            case.name
        );
        assert!(
            relay.child.try_wait().unwrap().is_none(),
            "{}: the last stage ended without the second signal: {}",
            case.name,
            relay.output()
        );
        relay.signal("INT");
        assert_eq!(
            relay.code(),
            case.want_code,
            "{}: {}",
            case.name,
            relay.output()
        );
        assert!(
            !relay.output().contains("stopped hard"),
            "{}: {}",
            case.name,
            relay.output()
        );
        // left to its own bound the stage ends with the same code, and says so
        assert!(
            !relay
                .output()
                .contains("did not stop within the shutdown bound"),
            "{}: the second signal did not cut the stage: {}",
            case.name,
            relay.output()
        );
    }
}

/// The body of `GET /info` on `port`, none when nothing answers with 200.
fn info(port: u16) -> Option<serde_json::Value> {
    let mut stream = TcpStream::connect(("127.0.0.1", port)).ok()?;
    stream.set_read_timeout(Some(test_timeout())).ok()?;
    write!(stream, "GET /info HTTP/1.0\r\nHost: x\r\n\r\n").ok()?;
    let mut text = String::new();
    stream.read_to_string(&mut text).ok()?;
    let (head, body) = text.split_once("\r\n\r\n")?;
    head.split(' ').nth(1).filter(|code| *code == "200")?;
    serde_json::from_str(body).ok()
}

/// The `openTelemetry` and `listeners` of the answer of a running relay, as the Go relay gives them for the same file
/// (one difference: the default service name is this relay's own).
#[test]
fn info_of_a_running_relay_says_what_open_telemetry_and_the_listeners_do() {
    struct Case {
        name: &'static str,
        api: &'static str,
        observability: &'static str,
        want_open_telemetry: serde_json::Value,
        /// The name, source and names of each TLS listener.
        want_listeners: serde_json::Value,
    }
    let signal = serde_json::json!({
        "exporter": "otlp",
        "protocol": "http/protobuf",
        "endpoint": "127.0.0.1:9",
        "source": "bootstrap",
    });
    let mut traces = signal.clone();
    traces["sampler"] = "parentbased_always_on".into();
    traces["samplerSource"] = "default".into();
    let cases = [
        Case {
            name: "tracing and metrics on",
            api: "",
            observability: "observability:\n  tracing: {otlpEndpoint: \"http://127.0.0.1:9\"}\n",
            want_open_telemetry: serde_json::json!({
                "traces": traces,
                "metrics": signal,
                "serviceName": "semaffore",
                "serviceNameSource": "default",
                "propagators": ["baggage", "traceparent", "tracestate"],
                "enabled": true,
            }),
            want_listeners: serde_json::Value::Null,
        },
        Case {
            name: "a TLS listener",
            api: ", tls: {selfSigned: {hosts: [localhost]}}",
            observability: "",
            want_open_telemetry: serde_json::json!({
                "reason": "no endpoint or exporter configured",
                "enabled": false,
            }),
            want_listeners: serde_json::json!([["api", "selfSigned", true]]),
        },
    ];
    for case in cases {
        let (port, ops) = (free_port(), free_port());
        let site = Site::new(port, "");
        let text = site.bootstrap(port, "").replace(
            &format!("address: \"127.0.0.1:{port}\"}}\n"),
            &format!(
                "address: \"127.0.0.1:{port}\"{}}}\n    - {{name: ops, role: ops, address: \"127.0.0.1:{ops}\"}}\n{}",
                case.api, case.observability
            ),
        );
        site.write(&text);
        let config = site.config();
        let mut relay = Relay::start(
            site.dir.path(),
            &[],
            &[("SEMAPHORE_CONFIG", config.to_str().unwrap())],
        );
        assert!(ready(&mut relay, ops), "{}: {}", case.name, relay.output());
        let got = info(ops).unwrap();
        assert_eq!(
            got["openTelemetry"], case.want_open_telemetry,
            "{}",
            case.name
        );
        let listeners = got
            .get("listeners")
            .and_then(serde_json::Value::as_array)
            .map_or(serde_json::Value::Null, |listeners| {
                listeners
                    .iter()
                    .map(|one| {
                        let localhost = one["names"]
                            .as_array()
                            .is_some_and(|names| names.contains(&"localhost".into()));
                        serde_json::json!([one["name"], one["source"], localhost])
                    })
                    .collect()
            });
        assert_eq!(listeners, case.want_listeners, "{}", case.name);
    }
}

#[test]
fn info_names_the_settings_that_wait_for_a_restart() {
    let (port, ops) = (free_port(), free_port());
    let site = Site::new(port, "");
    let running = site.bootstrap(port, "").replace(
        &format!("address: \"127.0.0.1:{port}\"}}\n"),
        &format!(
            "address: \"127.0.0.1:{port}\"}}\n    - {{name: ops, role: ops, address: \"127.0.0.1:{ops}\"}}\n"
        ),
    );
    site.write(&running);
    let config = site.config();
    let mut relay = Relay::start(
        site.dir.path(),
        &[],
        &[("SEMAPHORE_CONFIG", config.to_str().unwrap())],
    );
    assert!(ready(&mut relay, ops), "not ready: {}", relay.output());
    let pending = || info(ops).map(|got| got["config"]["pendingRestart"].clone());
    assert_eq!(pending(), Some(serde_json::json!([])));
    for (text, want) in [
        (
            running.replace("server:\n", "server:\n  versionHeader: false\n"),
            serde_json::json!(["server.versionHeader"]),
        ),
        (running.clone(), serde_json::json!([])),
    ] {
        site.write(&text);
        relay.signal("HUP");
        assert!(
            until(|| pending().as_ref() == Some(&want)),
            "want {want}, got {:?}: {}",
            pending(),
            relay.output()
        );
    }
}

/// semaphore: a root that goes away is a failed listing, never the removal of its flag sets, and a relay does not
/// start without it (`filestore.New`).
#[test]
fn a_missing_root_keeps_the_flag_sets_and_stops_the_next_start() {
    let port = free_port();
    let site = Site::new(port, "");
    let root = site.dir.path().join("root");
    std::fs::create_dir(&root).unwrap();
    std::fs::rename(site.dir.path().join("flagsets"), root.join("flagsets")).unwrap();
    std::fs::write(
        root.join("flagsets").join("s.yaml"),
        "apiKeys: [s]\nflags:\n  - key: f.yaml\n",
    )
    .unwrap();
    std::fs::write(
        root.join("f.yaml"),
        "f:\n  variations: {a: 1}\n  defaultRule: {variation: a}\n",
    )
    .unwrap();
    let cache = site.dir.path().join("cache");
    site.write(&format!(
        "version: 2\nconnections:\n  control: {{type: file, path: {}}}\ncacheDir: {}\nflagSets:\n  jitter: 0\n  pollInterval: 1s\n  sources:\n    - {{connection: control, prefix: flagsets/}}\nserver:\n  listeners:\n    - {{name: api, address: \"127.0.0.1:{port}\"}}\n",
        root.display(),
        cache.display()
    ));
    let config = site.config();
    let env = [("SEMAPHORE_CONFIG", config.to_str().unwrap())];
    let saved = || std::fs::read_dir(cache.join("objects")).map_or(0, Iterator::count);
    let mut relay = Relay::start(site.dir.path(), &[], &env);
    assert!(ready(&mut relay, port), "not ready: {}", relay.output());
    assert!(until(|| saved() == 2), "nothing saved");

    std::fs::rename(&root, site.dir.path().join("away")).unwrap();
    assert!(
        relay.has_logged("could not be listed"),
        "{}",
        relay.output()
    );
    assert_eq!(evaluate(port, "s"), Some(200), "while running");
    assert_eq!(saved(), 2, "the copy while running");
    drop(relay);

    let mut relay = Relay::start(site.dir.path(), &[], &env);
    assert_eq!(relay.code(), Some(1), "{}", relay.output());
    assert_eq!(saved(), 2, "the copy after the failed start");
}

/// The `config` object of `GET /info` on the ops port `ops`.
fn info_config(ops: u16) -> serde_json::Value {
    let answer = body(ops, "/info");
    let json = answer.split_once("\r\n\r\n").map_or("", |(_, json)| json);
    serde_json::from_str::<serde_json::Value>(json).unwrap()["config"].clone()
}

#[test]
fn info_shows_the_segments_and_the_ignored_reloads_as_semaphore_does() {
    struct Case {
        name: &'static str,
        hangup: bool,
        reloads: serde_json::Value,
        outcome: &'static str,
        code: &'static str,
    }
    let (port, ops) = (free_port(), free_port());
    let listener = format!("    - {{name: ops, role: ops, address: \"127.0.0.1:{ops}\"}}\n");
    let site = Site::new(port, &listener);
    let root = site.dir.path();
    for (file, text) in [
        (
            "flagsets/s.yaml",
            "public: true\nflags:\n  - key: f.yaml\nsegments:\n  - key: segs.yaml\n",
        ),
        (
            "f.yaml",
            "f:\n  variations: {a: 1, b: 2}\n  targeting:\n    - {query: 'targetingKey in segment(\"beta\")', variation: b}\n    - {query: 'targetingKey in segment(\"gone\")', variation: b}\n  defaultRule: {variation: a}\n",
        ),
        (
            "segs.yaml",
            "apiVersion: semaphore/v1\nkind: Segments\nsegments:\n  - {name: beta, members: [u]}\n",
        ),
    ] {
        std::fs::write(root.join(file), text).unwrap();
    }
    let config = site.config();
    let mut relay = Relay::start(root, &[], &[("SEMAPHORE_CONFIG", config.to_str().unwrap())]);
    assert!(ready(&mut relay, port), "{}", relay.output());

    let cases = [
        Case {
            name: "after the start",
            hangup: false,
            reloads: serde_json::json!({"applied": 1, "ignored": 1, "rejected": 0}),
            outcome: "applied",
            code: "applied",
        },
        Case {
            name: "after a SIGHUP of the same file",
            hangup: true,
            reloads: serde_json::json!({"applied": 1, "ignored": 2, "rejected": 0}),
            outcome: "ignored",
            code: "unchanged",
        },
    ];
    for case in cases {
        if case.hangup {
            relay.signal("HUP");
            assert!(
                relay.has_logged("nothing that needs a restart changed"),
                "{}",
                case.name
            );
        }
        let got = info_config(ops);
        let segments = serde_json::json!(
            {"static": 1, "dynamic": 0, "unresolved": 1, "unresolvedNames": ["gone"]}
        );
        assert_eq!(got["flagSets"][0]["segments"], segments, "{}", case.name);
        let kinds: Vec<_> = got["objects"]
            .as_array()
            .unwrap()
            .iter()
            .map(|object| (object["kind"].clone(), object["flags"].clone()))
            .collect();
        let want = [("segments", 1), ("flags", 1), ("flagSets", 1)]
            .map(|(kind, count)| (kind.into(), count.into()));
        assert_eq!(kinds, want, "{}", case.name);
        assert_eq!(got["reloads"], case.reloads, "{}", case.name);
        assert_eq!(got["lastReload"]["outcome"], case.outcome, "{}", case.name);
        assert_eq!(got["lastReload"]["code"], case.code, "{}", case.name);
    }
}

#[test]
fn a_place_over_max_objects_is_not_read_as_in_semaphore() {
    struct Case {
        name: &'static str,
        max_objects: usize,
        // the line of the listing over the bound, waited for first: before it a 503 is only the start
        told: Option<&'static str>,
        readyz: u16,
    }
    let cases = [
        Case {
            name: "the bound below the flag set files",
            max_objects: 1,
            told: Some("2 flag set files, the limit is 1"),
            readyz: 503,
        },
        Case {
            name: "the bound at the flag set files",
            max_objects: 2,
            told: None,
            readyz: 200,
        },
    ];
    for case in cases {
        let port = free_port();
        let site = Site::new(port, "");
        let root = site.dir.path();
        std::fs::write(root.join("flagsets").join("t.yaml"), SET).unwrap();
        let bound = format!("jitter: 0\n  maxObjects: {}", case.max_objects);
        site.write(&site.bootstrap(port, "").replace("jitter: 0", &bound));
        let config = site.config();
        let mut relay = Relay::start(root, &[], &[("SEMAPHORE_CONFIG", config.to_str().unwrap())]);
        if let Some(told) = case.told {
            assert!(relay.has_logged(told), "{}: {}", case.name, relay.output());
        }
        let mut got = None;
        until(|| {
            got = status(port, "/readyz");
            got == Some(case.readyz)
        });
        assert_eq!(got, Some(case.readyz), "{}: {}", case.name, relay.output());
        assert!(relay.child.try_wait().unwrap().is_none(), "{}", case.name);
    }
}

/// A flag set with no flag file to serve is not served by the running relay, however good its segments file is
/// (semaphore answers 401 for its key and `degraded`).
#[test]
fn a_refused_flag_file_beside_a_readable_segments_file_serves_nothing() {
    struct Case {
        name: &'static str,
        flags: &'static str,
    }
    let cases = [
        Case {
            name: "does not parse",
            flags: "f: [",
        },
        Case {
            name: "does not pass the flag check",
            flags: "f: {variations: {a: 1}}\n",
        },
    ];
    for case in cases {
        let port = free_port();
        let site = Site::new(port, "");
        let root = site.dir.path();
        for (file, text) in [
            (
                "flagsets/s.yaml",
                "public: true\nflags:\n  - key: f.yaml\nsegments:\n  - key: segs.yaml\n",
            ),
            ("f.yaml", case.flags),
            (
                "segs.yaml",
                "apiVersion: semaphore/v1\nkind: Segments\nsegments:\n  - {name: beta, members: [u]}\n",
            ),
        ] {
            std::fs::write(root.join(file), text).unwrap();
        }
        let config = site.config();
        let mut relay = Relay::start(root, &[], &[("SEMAPHORE_CONFIG", config.to_str().unwrap())]);
        assert!(ready(&mut relay, port), "{}: {}", case.name, relay.output());
        let state = body(port, "/readyz");
        // semaphore, `Readiness.state`: a flag set file that is not usable is degraded, not empty
        assert!(
            state.contains("\"degraded\""),
            "{}: {state} {}",
            case.name,
            relay.output()
        );
    }
}

/// The admin key of the reload test, base64 so that scanners stay quiet.
const ADMIN_VALUE: &str = "YW4tYWRtaW4tdmFsdWUtb2YtdGhlLXRlc3Q=";

/// Semaphore `planBootstrap`: a SIGHUP of a file whose admin key cannot be read is a rejected round, which `/info`
/// counts and names until a later round applies.
#[test]
fn info_shows_a_rejected_reload_as_semaphore_does() {
    let (port, ops) = (free_port(), free_port());
    let listener = format!("    - {{name: ops, role: ops, address: \"127.0.0.1:{ops}\"}}\n");
    let site = Site::new(port, &listener);
    let key = site.dir.path().join("admin.key");
    let value = base64::engine::general_purpose::STANDARD
        .decode(ADMIN_VALUE)
        .unwrap();
    std::fs::write(&key, value).unwrap();
    let text = format!(
        "{}auth:\n  adminKeys:\n    - {{fromFile: {}}}\n",
        site.bootstrap(port, &listener),
        key.display()
    );
    site.write(&text);
    let config = site.config();
    let mut relay = Relay::start(
        site.dir.path(),
        &[],
        &[("SEMAPHORE_CONFIG", config.to_str().unwrap())],
    );
    assert!(ready(&mut relay, ops), "not ready: {}", relay.output());
    assert_eq!(info_config(ops)["lastRejected"], serde_json::Value::Null);
    std::fs::remove_file(&key).unwrap();
    relay.signal("HUP");
    assert!(
        relay.has_logged("the reload of the bootstrap file was refused"),
        "{}",
        relay.output()
    );
    let got = info_config(ops);
    assert_eq!(got["reloads"]["rejected"], 1);
    for field in ["lastRejected", "lastReload"] {
        let round = &got[field];
        assert_eq!(
            (&round["outcome"], &round["code"], &round["generation"]),
            (
                &serde_json::json!("rejected"),
                &serde_json::json!("invalid-bootstrap"),
                &serde_json::json!(1)
            ),
            "{field}"
        );
    }
}

/// A row of the start line: what is set, and what the log then says.
struct StartLine {
    name: &'static str,
    env: &'static [(&'static str, &'static str)],
    endpoint: bool,
    logged: &'static [&'static str],
    absent: &'static [&'static str],
    warns: bool,
}

fn start_lines() -> [StartLine; 6] {
    [
        StartLine {
            name: "traces and metrics",
            warns: false,
            env: &[],
            endpoint: true,
            logged: &[
                "\"enabled\":true",
                "\"service_name\":\"semaffore\"",
                "\"service_name_source\":\"default\"",
                "\"propagators\":",
                "\"traces.exporter\":\"otlp\"",
                "\"traces.protocol\":\"http/protobuf\"",
                "\"traces.endpoint\":\"127.0.0.1:1\"",
                "\"traces.source\":\"bootstrap\"",
                "\"traces.sampler\":\"parentbased_always_on\"",
                "\"traces.sampler_source\":\"default\"",
                "\"metrics.endpoint\":\"127.0.0.1:1\"",
                "\"trusted_caller\":false",
            ],
            absent: &["otlp_header_names", "\"reason\"", "sampler_configured"],
        },
        StartLine {
            name: "traces only",
            warns: false,
            env: &[("OTEL_METRICS_EXPORTER", "none")],
            endpoint: true,
            logged: &["\"traces.exporter\":\"otlp\"", "\"metrics\":\"off\""],
            absent: &["metrics.exporter"],
        },
        StartLine {
            name: "off",
            warns: false,
            env: &[],
            endpoint: false,
            logged: &[
                "\"enabled\":false",
                "\"reason\":\"no endpoint or exporter configured\"",
                "\"trusted_caller\":false",
            ],
            absent: &["service_name", "traces", "metrics"],
        },
        StartLine {
            name: "switched off with an endpoint set",
            warns: true,
            env: &[("OTEL_SDK_DISABLED", "true")],
            endpoint: true,
            logged: &[
                "\"reason\":\"OTEL_SDK_DISABLED=true\"",
                "tracing is configured but no span can leave the relay",
                "an endpoint is set but OTEL_SDK_DISABLED=true: no span is exported",
            ],
            absent: &[],
        },
        StartLine {
            name: "a sampler that keeps nothing",
            warns: true,
            env: &[("OTEL_TRACES_SAMPLER", "always_off")],
            endpoint: true,
            logged: &["the sampler always_off keeps no trace"],
            absent: &[],
        },
        StartLine {
            name: "header names without their values",
            warns: false,
            env: &[(
                "OTEL_EXPORTER_OTLP_HEADERS",
                "x-team=@VALUE@,x-auth=@VALUE@",
            )],
            endpoint: true,
            logged: &[
                "\"otlp_headers\":2",
                "\"otlp_headers_from\":\"OTEL_EXPORTER_OTLP_HEADERS\"",
            ],
            absent: &["otlp_header_names", "x-team"],
        },
    ]
}

/// Rows of the start line whose entries are not header names: what stands before their `=` is a secret.
fn unnamed_header_lines() -> [StartLine; 4] {
    [
        StartLine {
            name: "a padded token without a header name",
            warns: false,
            env: &[("OTEL_EXPORTER_OTLP_HEADERS", "@VALUE@=")],
            endpoint: true,
            logged: &["\"otlp_headers\":1"],
            absent: &["otlp_header_names"],
        },
        StartLine {
            name: "a twice padded token without a header name",
            warns: false,
            env: &[("OTEL_EXPORTER_OTLP_HEADERS", "@VALUE@==")],
            endpoint: true,
            logged: &["\"otlp_headers\":1"],
            absent: &["otlp_header_names"],
        },
        StartLine {
            name: "a comma in a value before a padded piece, and a name that is no header name",
            warns: false,
            env: &[(
                "OTEL_EXPORTER_OTLP_HEADERS",
                "x-auth=abc,@VALUE@==,a/@VALUE@=b",
            )],
            endpoint: true,
            logged: &["\"otlp_headers\":2"],
            absent: &["otlp_header_names", "x-auth"],
        },
        // the exporter decodes a value and then refuses a line break or an accent; bytes that are no UTF-8 stay as written
        StartLine {
            name: "values that are refused only after percent decoding",
            warns: false,
            env: &[(
                "OTEL_EXPORTER_OTLP_HEADERS",
                "x-team=@VALUE@,x-line=a%0Ab,x-accent=%C3%A9,x-bytes=%FF",
            )],
            endpoint: true,
            logged: &["\"otlp_headers\":2"],
            absent: &["otlp_header_names"],
        },
    ]
}

/// Rows of the logged endpoint: host and port, or a fixed text when they can not be told apart from user info.
fn endpoint_lines() -> [StartLine; 5] {
    [
        StartLine {
            name: "a slash in the password",
            warns: false,
            env: &[(
                "OTEL_EXPORTER_OTLP_ENDPOINT",
                "http://user:12/@VALUE@@127.0.0.1:1",
            )],
            endpoint: false,
            logged: &[
                "\"traces.endpoint\":\"invalid\"",
                "\"metrics.endpoint\":\"invalid\"",
            ],
            absent: &["user:12"],
        },
        StartLine {
            name: "an at sign in the password",
            warns: false,
            env: &[(
                "OTEL_EXPORTER_OTLP_ENDPOINT",
                "http://user:@VALUE@@@VALUE@@127.0.0.1:1",
            )],
            endpoint: false,
            logged: &[
                "\"traces.endpoint\":\"127.0.0.1:1\"",
                "\"metrics.endpoint\":\"127.0.0.1:1\"",
            ],
            absent: &[],
        },
        StartLine {
            name: "an endpoint that does not parse",
            warns: false,
            env: &[("OTEL_EXPORTER_OTLP_ENDPOINT", "http://127.0.0.1:@VALUE@")],
            endpoint: false,
            logged: &[
                "\"traces.endpoint\":\"invalid\"",
                "\"metrics.endpoint\":\"invalid\"",
            ],
            absent: &[],
        },
        StartLine {
            name: "an endpoint with a user and a password",
            warns: false,
            env: &[(
                "OTEL_EXPORTER_OTLP_ENDPOINT",
                "http://user:@VALUE@@127.0.0.1:1/v1",
            )],
            endpoint: false,
            logged: &[
                "\"traces.endpoint\":\"127.0.0.1:1\"",
                "\"metrics.endpoint\":\"127.0.0.1:1\"",
            ],
            absent: &[],
        },
        StartLine {
            name: "an at sign in a path that dot segments remove",
            warns: false,
            env: &[(
                "OTEL_EXPORTER_OTLP_ENDPOINT",
                "http://@VALUE@/x@127.0.0.1:1/..",
            )],
            endpoint: false,
            logged: &[
                "\"traces.endpoint\":\"invalid\"",
                "\"metrics.endpoint\":\"invalid\"",
            ],
            absent: &[],
        },
    ]
}

/// The headers that are counted are those of the signals that are on.
fn signal_header_lines() -> [StartLine; 3] {
    [
        StartLine {
            name: "metrics headers next to traces headers",
            warns: false,
            env: &[
                ("OTEL_EXPORTER_OTLP_TRACES_HEADERS", "x-trace=@VALUE@"),
                ("OTEL_EXPORTER_OTLP_METRICS_HEADERS", "x-metric=@VALUE@"),
            ],
            endpoint: true,
            logged: &[
                "\"otlp_headers\":2",
                "\"otlp_headers_from\":\"OTEL_EXPORTER_OTLP_METRICS_HEADERS, OTEL_EXPORTER_OTLP_TRACES_HEADERS\"",
            ],
            absent: &["x-metric", "x-trace"],
        },
        StartLine {
            name: "metrics off names no metrics header",
            warns: false,
            env: &[
                ("OTEL_METRICS_EXPORTER", "none"),
                ("OTEL_EXPORTER_OTLP_HEADERS", "x-all=@VALUE@"),
                ("OTEL_EXPORTER_OTLP_METRICS_HEADERS", "x-metric=@VALUE@"),
            ],
            endpoint: true,
            logged: &[
                "\"otlp_headers\":1",
                "\"otlp_headers_from\":\"OTEL_EXPORTER_OTLP_HEADERS\"",
            ],
            absent: &["x-all", "x-metric"],
        },
        StartLine {
            name: "traces off names no traces header",
            warns: false,
            env: &[
                ("OTEL_TRACES_EXPORTER", "none"),
                ("OTEL_EXPORTER_OTLP_TRACES_HEADERS", "x-trace=@VALUE@"),
                ("OTEL_EXPORTER_OTLP_HEADERS", "x-all=@VALUE@"),
            ],
            endpoint: true,
            logged: &[
                "\"otlp_headers\":1",
                "\"otlp_headers_from\":\"OTEL_EXPORTER_OTLP_HEADERS\"",
            ],
            absent: &["x-all", "x-trace"],
        },
    ]
}

/// No header name is in the start line, a secret-looking one or a plain one, nor a piece of it: only how many are set
/// and where (semaphore tells every name).
#[rstest::rstest]
#[case::a_uuid("M2Y5YTFjN2UtNWI0ZC00ZThhLTljMmYtN2QxZTZiOGE0YzNm")]
#[case::base64("a1E3K3pQeDJMZDlWdytSbTRZYw==")]
#[case::a_long_hex_name("OWY4NmQwODE4ODRjN2Q2NTlhMmZlYWEwYzU1YWQwMTU=")]
#[case::a_plain_name("eC1UaW1ldW90cXg=")]
fn a_header_name_is_not_in_the_start_line(#[case] encoded: &str) {
    let name = decoded(encoded);
    let value = decoded(HEADER_VALUE_BASE64);
    let port = free_port();
    let site = Site::new(port, &shutdown("0s"));
    let written = site.bootstrap(port, &shutdown("0s"));
    site.write(&format!(
        "{written}observability:\n  tracing: {{otlpEndpoint: \"http://127.0.0.1:1\"}}\n"
    ));
    let config = site.config();
    let headers = format!("x-team={value},{name}={value}");
    let env = [
        ("OTEL_EXPORTER_OTLP_HEADERS", headers.as_str()),
        ("SEMAPHORE_CONFIG", config.to_str().unwrap()),
    ];
    let mut relay = Relay::start(site.dir.path(), &[], &env);
    assert!(ready(&mut relay, port), "{}", relay.output());
    assert!(relay.has_logged("\"message\":\"OpenTelemetry\""));
    let output = relay.output();
    let characters: Vec<char> = name.chars().collect();
    for piece in characters.windows(6) {
        let piece: String = piece.iter().collect();
        assert!(!output.contains(&piece), "{piece} in {output}");
    }
    assert!(!output.contains(&value), "{output}");
    for want in [
        "\"otlp_headers\":2",
        "\"otlp_headers_from\":\"OTEL_EXPORTER_OTLP_HEADERS\"",
    ] {
        assert!(output.contains(want), "{want} in {output}");
    }
    assert!(!output.contains("x-team"), "{output}");
}

/// The one line at the start that says what telemetry is on (Go `LogStart`): how many OTLP headers are set and where, never a name or a
/// value.
#[test]
fn the_start_says_what_telemetry_is_on() {
    let value = String::from_utf8(
        base64::Engine::decode(
            &base64::engine::general_purpose::STANDARD,
            HEADER_VALUE_BASE64,
        )
        .unwrap(),
    )
    .unwrap();
    let cases = start_lines()
        .into_iter()
        .chain(unnamed_header_lines())
        .chain(endpoint_lines())
        .chain(signal_header_lines());
    for case in cases {
        let port = free_port();
        let site = Site::new(port, &shutdown("0s"));
        if case.endpoint {
            let written = site.bootstrap(port, &shutdown("0s"));
            site.write(&format!(
                "{written}observability:\n  tracing: {{otlpEndpoint: \"http://127.0.0.1:1\"}}\n"
            ));
        }
        let config = site.config();
        let env: Vec<(&str, String)> = case
            .env
            .iter()
            .map(|(name, text)| (*name, text.replace("@VALUE@", &value)))
            .chain([("SEMAPHORE_CONFIG", config.to_str().unwrap().to_owned())])
            .collect();
        let env: Vec<(&str, &str)> = env.iter().map(|(n, v)| (*n, v.as_str())).collect();
        let mut relay = Relay::start(site.dir.path(), &[], &env);
        assert!(ready(&mut relay, port), "{}: {}", case.name, relay.output());
        // the log is written by a thread of its own: wait for the line
        assert!(
            relay.has_logged("\"message\":\"OpenTelemetry\""),
            "{}",
            case.name
        );
        let output = relay.output();
        let line = output
            .lines()
            .find(|line| line.contains("\"message\":\"OpenTelemetry\""))
            .unwrap_or_else(|| panic!("{}: no start line in {output}", case.name));
        assert!(line.contains("\"level\":\"INFO\""), "{}: {line}", case.name);
        for text in case.logged {
            assert!(output.contains(text), "{}: {text} in {output}", case.name);
        }
        for text in case.absent {
            assert!(!line.contains(text), "{}: {text} in {line}", case.name);
        }
        assert_eq!(
            output.contains("no span can leave"),
            case.warns,
            "{}: {output}",
            case.name
        );
        assert!(!output.contains(&value), "{}: {output}", case.name);
    }
}

/// A header value of the start line row.
const HEADER_VALUE_BASE64: &str = "Y29sbGVjdG9yLXRva2Vu";

/// `maxConnections` is a key of this relay alone; without it the answer has no `connections`, as that of semaphore.
#[test]
fn info_shows_the_open_connections_of_a_listener_with_a_limit() {
    let cases = [
        ("no limit", "", serde_json::Value::Null),
        (
            "a limit",
            ", maxConnections: 2",
            serde_json::json!([{"name": "api", "open": 1, "max": 2}]),
        ),
    ];
    for (name, key, want) in cases {
        let (port, ops) = (free_port(), free_port());
        let site = Site::new(port, "");
        let text = site.bootstrap(port, "").replace(
            &format!("address: \"127.0.0.1:{port}\"}}\n"),
            &format!(
                "address: \"127.0.0.1:{port}\"{key}}}\n    - {{name: ops, role: ops, address: \"127.0.0.1:{ops}\"}}\n"
            ),
        );
        site.write(&text);
        let config = site.config();
        let mut relay = Relay::start(
            site.dir.path(),
            &[],
            &[("SEMAPHORE_CONFIG", config.to_str().unwrap())],
        );
        assert!(ready(&mut relay, ops), "{name}: {}", relay.output());
        let _held = TcpStream::connect(("127.0.0.1", port)).unwrap();
        let connections = || {
            info(ops).map(|got| {
                got.get("connections")
                    .cloned()
                    .unwrap_or(serde_json::Value::Null)
            })
        };
        assert!(
            until(|| connections().as_ref() == Some(&want)),
            "{name}: got {:?}",
            connections()
        );
    }
}

/// At the limit of the only listener the probes wait as well, so the start says it.
#[test]
fn the_start_warns_when_the_only_listener_has_a_connection_limit() {
    let cases = [
        ("the only listener", ", maxConnections: 2", false, true),
        (
            "an ops listener beside it",
            ", maxConnections: 2",
            true,
            false,
        ),
        ("no limit", "", false, false),
    ];
    for (name, key, with_ops, want) in cases {
        let (port, ops) = (free_port(), free_port());
        let site = Site::new(port, "");
        let ops_line = if with_ops {
            format!("    - {{name: ops, role: ops, address: \"127.0.0.1:{ops}\"}}\n")
        } else {
            String::new()
        };
        let text = site.bootstrap(port, "").replace(
            &format!("address: \"127.0.0.1:{port}\"}}\n"),
            &format!("address: \"127.0.0.1:{port}\"{key}}}\n{ops_line}"),
        );
        site.write(&text);
        let config = site.config();
        let mut relay = Relay::start(
            site.dir.path(),
            &[],
            &[("SEMAPHORE_CONFIG", config.to_str().unwrap())],
        );
        assert!(ready(&mut relay, port), "{name}: {}", relay.output());
        let warned = relay
            .output()
            .contains("maxConnections is set on the only listener");
        assert_eq!(warned, want, "{name}: {}", relay.output());
    }
}

/// A credential-looking value put into the wrong variable, kept base64 as the repository rules ask.
const COLLECTOR_TOKEN: &str = "Y29sbGVjdG9yLXRva2Vu";

/// One row of [`info_says_which_exporters_run_and_holds_no_value_of_a_variable`].
struct VariablesCase {
    name: &'static str,
    env: Vec<(&'static str, String)>,
    /// Whether `/info` has the traces and the metrics.
    running: (bool, bool),
    reason: Option<&'static str>,
    /// The signals of the one error line.
    failed: Option<&'static str>,
}

fn variables_cases(token: &str) -> Vec<VariablesCase> {
    let good = || "http://127.0.0.1:9".to_owned();
    let bad = || "http://bad host".to_owned();
    let both = |name, variables: &[(&'static str, &str)]| VariablesCase {
        name,
        env: std::iter::once(("OTEL_EXPORTER_OTLP_ENDPOINT", good()))
            .chain(variables.iter().map(|(k, v)| (*k, (*v).to_owned())))
            .collect(),
        running: (true, true),
        reason: None,
        failed: None,
    };
    vec![
        VariablesCase {
            name: "the exporter of the metrics cannot be built",
            env: vec![
                ("OTEL_EXPORTER_OTLP_TRACES_ENDPOINT", good()),
                ("OTEL_EXPORTER_OTLP_METRICS_ENDPOINT", bad()),
            ],
            running: (true, false),
            reason: None,
            failed: Some(r#""signals":"metrics""#),
        },
        VariablesCase {
            name: "the exporter of the traces cannot be built",
            env: vec![
                ("OTEL_EXPORTER_OTLP_TRACES_ENDPOINT", bad()),
                ("OTEL_EXPORTER_OTLP_METRICS_ENDPOINT", good()),
            ],
            running: (false, true),
            reason: None,
            failed: Some(r#""signals":"traces""#),
        },
        VariablesCase {
            name: "no exporter can be built",
            env: vec![("OTEL_EXPORTER_OTLP_ENDPOINT", bad())],
            running: (false, false),
            reason: Some("OpenTelemetry could not be started"),
            failed: Some(r#""signals":"traces and metrics""#),
        },
        both(
            "gzip and grpc are only warned about",
            &[
                ("OTEL_EXPORTER_OTLP_COMPRESSION", "gzip"),
                ("OTEL_EXPORTER_OTLP_PROTOCOL", "grpc"),
            ],
        ),
        both(
            "no compression",
            &[("OTEL_EXPORTER_OTLP_COMPRESSION", "none")],
        ),
        both(
            "a token in the variables",
            &[
                ("OTEL_EXPORTER_OTLP_PROTOCOL", token),
                ("OTEL_EXPORTER_OTLP_COMPRESSION", token),
                ("OTEL_TRACES_EXPORTER", token),
                ("OTEL_TRACES_SAMPLER", token),
                ("OTEL_PROPAGATORS", token),
            ],
        ),
        both(
            "a token as the ratio of the sampler",
            &[
                ("OTEL_TRACES_SAMPLER", "traceidratio"),
                ("OTEL_TRACES_SAMPLER_ARG", token),
            ],
        ),
    ]
}

/// What `/info` and the output of the real binary say with the `OTEL_*` variables of its environment, which the
/// OpenTelemetry libraries read too: only what runs is told as running, and a value is never written as it is.
#[test]
fn info_says_which_exporters_run_and_holds_no_value_of_a_variable() {
    let token = decoded(COLLECTOR_TOKEN);
    for case in variables_cases(&token) {
        let (port, ops) = (free_port(), free_port());
        // `/info` is on the operations listener
        let listener = format!("    - {{name: ops, role: ops, address: \"127.0.0.1:{ops}\"}}\n");
        let site = Site::new(port, &(listener + &shutdown("0s")));
        let config = site.config();
        let mut env = vec![("SEMAPHORE_CONFIG", config.to_str().unwrap())];
        env.extend(case.env.iter().map(|(k, v)| (*k, v.as_str())));
        let mut relay = Relay::start(site.dir.path(), &[], &env);
        assert!(ready(&mut relay, ops), "{}: {}", case.name, relay.output());
        let answer = info(ops).unwrap();
        let got = &answer["openTelemetry"];
        assert_eq!(
            (
                got.get("traces").is_some(),
                got.get("metrics").is_some(),
                got["enabled"].as_bool(),
                got["reason"].as_str()
            ),
            (
                case.running.0,
                case.running.1,
                Some(case.running.0 || case.running.1),
                case.reason
            ),
            "{}: {got}",
            case.name
        );
        // the log is written by a thread of its own: wait for the line
        if case.failed.is_some() {
            assert!(
                relay.has_logged("exporter cannot be built"),
                "{}",
                case.name
            );
        }
        let output = relay.output();
        let errors: Vec<&str> = output
            .lines()
            .filter(|line| line.contains("exporter cannot be built"))
            .collect();
        assert_eq!(
            errors.len(),
            usize::from(case.failed.is_some()),
            "{}: {output}",
            case.name
        );
        if let Some(signals) = case.failed {
            assert!(errors[0].contains(signals), "{}: {output}", case.name);
        }
        for hidden in [token.as_str(), "bad host"] {
            assert!(!output.contains(hidden), "{}: {output}", case.name);
            assert!(
                !answer.to_string().contains(hidden),
                "{}: {answer}",
                case.name
            );
        }
    }
}

/// The running relay joins its S3 client and its meter provider: a listing of a flag source is in the exported
/// `http.client.request.duration` (Go `otelhttp` on the S3 transport).
#[test]
fn an_s3_call_is_in_the_exported_client_duration_metric() {
    let store = TcpListener::bind("127.0.0.1:0").unwrap();
    let s3 = format!("http://{}", store.local_addr().unwrap());
    std::thread::spawn(move || {
        for stream in store.incoming() {
            let Ok(mut stream) = stream else { break };
            let mut head = [0; 4096];
            let _ = stream.read(&mut head);
            let body = "<ListBucketResult></ListBucketResult>";
            let _ = write!(
                stream,
                "HTTP/1.1 200 OK\r\nContent-Length: {}\r\nConnection: close\r\n\r\n{body}",
                body.len()
            );
        }
    });
    let collector = TcpListener::bind("127.0.0.1:0").unwrap();
    let endpoint = format!("http://{}", collector.local_addr().unwrap());
    let (exports, exported) = mpsc::channel();
    std::thread::spawn(move || {
        for stream in collector.incoming() {
            let Ok(mut stream) = stream else { break };
            let _ = exports.send(export(&mut stream));
        }
    });
    let dir = tempfile::tempdir().unwrap();
    let config = dir.path().join("bootstrap.yaml");
    std::fs::write(
        &config,
        format!(
            "version: 2\nconnections:\n  store: {{type: s3, bucket: b, region: us-east-1, endpoint: \"{s3}\", pathStyle: true, \
             credentials: {{type: static, accessKeyId: {{fromEnv: ANY}}, secretAccessKey: {{fromEnv: ANY}}}}}}\n\
             flagSets:\n  sources:\n    - {{connection: store, prefix: flagsets/}}\ncacheDir: {}\n\
             server:\n  listeners:\n    - {{name: api, address: \"127.0.0.1:{}\"}}\n\
             observability:\n  tracing: {{otlpEndpoint: \"{endpoint}\"}}\n",
            dir.path().join("cache").display(),
            free_port(),
        ),
    )
    .unwrap();
    let env = [
        ("SEMAPHORE_CONFIG", config.to_str().unwrap()),
        ("ANY", "any"),
        ("OTEL_METRIC_EXPORT_INTERVAL", "100"),
    ];
    let relay = Relay::start(dir.path(), &[], &env);
    // one bound for the whole wait: other exports keep coming while the metric is missing
    let deadline = Instant::now() + test_timeout();
    loop {
        let request = exported.recv_timeout(deadline.saturating_duration_since(Instant::now()));
        let request = request.unwrap_or_else(|_| panic!("no export: {}", relay.output()));
        if holds(&request, b"http.client.request.duration") {
            break;
        }
    }
}

/// One connection that never began its handshake does not make a stop fail: it is closed once it is 5 seconds old, as
/// `net/http` closes it, long before the shutdown bound.
#[test]
fn a_silent_tls_connection_does_not_fail_the_stop() {
    let pair = rcgen::generate_simple_self_signed(vec!["localhost".to_owned()]).unwrap();
    let port = free_port();
    let dir = Site::new(port, "");
    let certificate = dir.dir.path().join("tls.crt");
    let key = dir.dir.path().join("tls.key");
    std::fs::write(&certificate, pair.cert.pem()).unwrap();
    std::fs::write(&key, pair.signing_key.serialize_pem()).unwrap();
    let plain = format!("address: \"127.0.0.1:{port}\"");
    let tls = format!(
        "{plain}, tls: {{certFile: {}, keyFile: {}}}",
        certificate.display(),
        key.display()
    );
    // a stop that waits the timeout out says so at `debug`, and the row fails on that line, however long the guard is
    let bootstrap = dir.bootstrap(
        port,
        "  shutdown: {drainDelay: 0s, timeout: 600s}\nobservability: {logging: {level: debug}}\n",
    );
    dir.write(&bootstrap.replace(&plain, &tls));
    let config = dir.config().display().to_string();
    let mut relay = Relay::start(dir.dir.path(), &[], &[("SEMAPHORE_CONFIG", &config)]);

    let mut silent = None;
    assert!(
        until(|| {
            silent = TcpStream::connect(("127.0.0.1", port)).ok();
            silent.is_some()
        }),
        "{}",
        relay.output()
    );
    // accepts are in the order of the connects: once a later one is answered, the silent one is held
    let mut roots = rustls::RootCertStore::empty();
    roots.add(pair.cert.der().clone()).unwrap();
    let client = rustls::ClientConfig::builder_with_provider(Arc::new(
        rustls::crypto::aws_lc_rs::default_provider(),
    ))
    .with_safe_default_protocol_versions()
    .unwrap()
    .with_root_certificates(roots)
    .with_no_client_auth();
    let name = rustls::pki_types::ServerName::try_from("localhost").unwrap();
    let session = rustls::ClientConnection::new(Arc::new(client), name).unwrap();
    let tcp = TcpStream::connect(("127.0.0.1", port)).unwrap();
    tcp.set_read_timeout(Some(test_timeout())).unwrap();
    let mut asking = rustls::StreamOwned::new(session, tcp);
    write!(asking, "GET /livez HTTP/1.0\r\nHost: x\r\n\r\n").unwrap();
    let mut answer = [0_u8; 12];
    asking.read_exact(&mut answer).unwrap();

    relay.signal("TERM");
    assert_eq!(relay.code(), Some(0), "{}", relay.output());
    assert!(
        !relay
            .output()
            .contains("the server was closed at the hard stop"),
        "the stop waited the timeout out: {}",
        relay.output()
    );
}
