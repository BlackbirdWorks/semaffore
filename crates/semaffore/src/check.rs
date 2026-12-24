//! `semaffore check`: the bootstrap file and a folder of flag files, read by the code the relay reads them with. No
//! connection is dialled and no secret reference is resolved.

use std::collections::{BTreeMap, HashSet};
use std::ffi::OsString;
use std::io::Write;
use std::path::PathBuf;
use std::process::ExitCode;
use std::sync::Arc;

use clap::Parser;
use semaffore_config::{AdminKey, Bootstrap, Connection, Overrides, Startup};
use semaffore_core::loader::Loader;
use semaffore_core::loader::check::{Finding, Severity};
use semaffore_core::segments::{Command, Reply, Store, StoreError};
use semaffore_core::source::{BoxFuture, Source};
use semaffore_core::state::{Registry, Status};
use semaffore_file::FileSource;
use semaffore_otel::Variables;

use crate::app::{RunError, WallClock, bounded};
use crate::describe;
use crate::wire;

/// Check a bootstrap file, and the flag files of a folder, as the relay would read them.
///
/// Exit code 0 when nothing is wrong (warnings are allowed), 1 when something is, 2 for wrong arguments.
#[derive(Debug, Parser)]
#[command(name = "semaffore check", version = None)]
struct Arguments {
    /// The bootstrap file.
    bootstrap: PathBuf,
    /// A folder laid out as the bucket or directory of the flag connections: each of them is read from it.
    folder: Option<PathBuf>,
}

/// A segment store that is never asked anything: a check reads files only.
struct Unasked;

impl Store for Unasked {
    fn round_trip<'a>(
        &'a self,
        _commands: &'a [Command],
    ) -> BoxFuture<'a, Result<Vec<Result<Reply, StoreError>>, StoreError>> {
        Box::pin(async { Err(StoreError::Unavailable) })
    }

    fn version<'a>(&'a self, _key: &'a str) -> BoxFuture<'a, Result<Option<String>, StoreError>> {
        Box::pin(async { Err(StoreError::Unavailable) })
    }

    fn members<'a>(
        &'a self,
        _key: &'a str,
    ) -> BoxFuture<'a, Result<Option<HashSet<String>>, StoreError>> {
        Box::pin(async { Err(StoreError::Unavailable) })
    }
}

/// Run the command: `args` start with `check`; the overrides and the telemetry variables are those of the start.
pub fn command(
    args: impl IntoIterator<Item = impl Into<OsString> + Clone>,
    overrides: &Overrides,
    telemetry: &Variables,
) -> ExitCode {
    let arguments = match Arguments::try_parse_from(args) {
        Ok(arguments) => arguments,
        Err(error) => {
            let _ = error.print();
            return if error.use_stderr() {
                ExitCode::from(2)
            } else {
                ExitCode::SUCCESS
            };
        }
    };
    let runtime = match tokio::runtime::Builder::new_current_thread()
        .enable_all()
        .build()
    {
        Ok(runtime) => runtime,
        Err(error) => {
            let _ = writeln!(std::io::stderr(), "semaffore: no runtime: {error}");
            return ExitCode::FAILURE;
        }
    };
    let findings = runtime.block_on(findings(&arguments, overrides, telemetry));
    // a refusal of the bootstrap file has one line per fault, and its names hold no control character
    let bootstrap = arguments.bootstrap.display().to_string();
    for finding in &findings {
        let level = match finding.severity {
            Severity::Problem => "error",
            Severity::Warning => "warning",
        };
        let text = if finding.file == bootstrap {
            finding
                .text
                .split('\n')
                .map(shown)
                .collect::<Vec<_>>()
                .join("\n")
        } else {
            shown(&finding.text)
        };
        let _ = writeln!(
            std::io::stderr(),
            "{level}: {}: {text}",
            shown(&finding.file)
        );
    }
    if findings
        .iter()
        .any(|finding| finding.severity == Severity::Problem)
    {
        return ExitCode::FAILURE;
    }
    let _ = writeln!(std::io::stdout(), "Valid semaffore configuration");
    ExitCode::SUCCESS
}

/// Text of a file as a terminal may take it: every character that does not print (a control character, a line break,
/// a direction mark) is shown escaped. Quotes and backslashes stay, so messages read as the start writes them.
fn shown(text: &str) -> String {
    text.chars()
        .flat_map(|c| {
            let plain = matches!(c, '"' | '\'' | '\\').then_some(c);
            let escaped = plain.is_none().then(|| c.escape_debug());
            plain.into_iter().chain(escaped.into_iter().flatten())
        })
        .collect()
}

fn finding(severity: Severity, file: &str, text: String) -> Finding {
    Finding {
        severity,
        file: file.to_owned(),
        text,
    }
}

async fn findings(
    arguments: &Arguments,
    overrides: &Overrides,
    telemetry: &Variables,
) -> Vec<Finding> {
    let file = arguments.bootstrap.display().to_string();
    let refused = |error: RunError| vec![finding(Severity::Problem, &file, error.report())];
    let text = match tokio::fs::read_to_string(&arguments.bootstrap).await {
        Ok(text) => text,
        Err(error) => return refused(error.into()),
    };
    let bootstrap = match Bootstrap::from_yaml_with(&text, overrides) {
        Ok(bootstrap) => bootstrap,
        Err(error) => return refused(error.into()),
    };
    if let Err(error) = wire::offline_rules(&bootstrap).await {
        return refused(error.into());
    }
    let mut found: Vec<Finding> = bootstrap
        .ignored
        .iter()
        .map(|key| finding(Severity::Warning, &file, format!("ignored: {key}")))
        .collect();
    found.extend(
        telemetry_warnings(&bootstrap, telemetry)
            .into_iter()
            .map(|text| finding(Severity::Warning, &file, text)),
    );
    found.extend(
        not_checked(&bootstrap)
            .await
            .into_iter()
            .map(|text| finding(Severity::Warning, &file, text)),
    );
    if let Some(folder) = &arguments.folder {
        found.extend(folder_findings(&bootstrap, folder).await);
    }
    found
}

/// What the start does that a check does not: it needs a secret, a socket, a store or a file of the relay's host.
/// Each is told, by its place in the file, so a clean check does not pass it in silence. No value is told.
async fn not_checked(bootstrap: &Bootstrap) -> Vec<String> {
    const SECRET: &str = "the secret is not resolved";
    const FILE: &str = "the file is read on the relay's host";
    let mut found = Vec::new();
    let mut tell = |place: String, why: &str| found.push(format!("not checked: {place}: {why}"));
    for (name, connection) in &bootstrap.connections {
        let place = |key: &str| format!("connections.{name}.{key}");
        match connection {
            Connection::S3(s3) => {
                if s3.credentials.as_ref().is_some_and(|block| {
                    block.access_key_id.is_some()
                        || block.secret_access_key.is_some()
                        || block.session_token.is_some()
                        || block.external_id.is_some()
                }) {
                    tell(place("credentials"), SECRET);
                }
            }
            Connection::Valkey(valkey) => {
                if valkey.password.is_some() {
                    tell(place("password"), SECRET);
                }
                let tls = valkey.tls.as_ref().filter(|tls| tls.enable);
                if tls.is_some_and(|tls| tls.ca_bundle_file.is_some()) {
                    tell(place("tls.caBundleFile"), FILE);
                }
                if valkey.startup == Some(Startup::Wait) {
                    tell(
                        place("startup"),
                        "the store is not dialled, the start waits for it",
                    );
                }
            }
            Connection::File(_) | Connection::Unsupported => {}
        }
    }
    for (index, listener) in bootstrap.server.listeners.iter().enumerate() {
        if let Some(tls) = &listener.tls
            && (tls.cert_file.is_some() || tls.cert.is_some() || tls.key.is_some())
        {
            tell(
                format!("server.listeners[{index}].tls"),
                "the certificate and the key are loaded by the start",
            );
        }
    }
    for (index, key) in bootstrap.auth.admin_keys.iter().enumerate() {
        if matches!(key, AdminKey::Secret(_)) {
            tell(format!("auth.adminKeys[{index}]"), SECRET);
        }
    }
    // the roots are looked at here; on another machine than the relay's they may well be missing
    for (name, connection) in &bootstrap.connections {
        if let Connection::File(file) = connection
            && let Some(path) = &file.path
            && FileSource::new(path).check_root().await.is_err()
        {
            let refusal = wire::WireError::NoRoot(name.clone());
            found.push(format!(
                "{refusal} (on this machine; the start refuses it if that is so on the relay's host)"
            ));
        }
    }
    found
}

/// The OpenTelemetry settings the start only warns about; it never stops for them. No value of a variable is told.
fn telemetry_warnings(bootstrap: &Bootstrap, variables: &Variables) -> Vec<String> {
    let tracing = bootstrap.observability.tracing.as_ref();
    if !semaffore_otel::enabled(tracing, variables)
        && !semaffore_otel::metrics_enabled(tracing, variables)
    {
        return Vec::new();
    }
    let endpoint = tracing
        .and_then(|tracing| tracing.otlp_endpoint.as_deref())
        .filter(|endpoint| !endpoint.is_empty())
        .and_then(semaffore_otel::endpoint_warning);
    describe::unsupported(tracing, variables)
        .into_iter()
        .map(|(name, _)| format!("{}: {name}", describe::UNSUPPORTED))
        .chain(endpoint.map(str::to_owned))
        .collect()
}

async fn folder_findings(bootstrap: &Bootstrap, folder: &std::path::Path) -> Vec<Finding> {
    let shown = folder.display().to_string();
    let source = FileSource::new(folder);
    if let Err(error) = source.check_root().await {
        return vec![finding(Severity::Problem, &shown, error.to_string())];
    }
    let source: Arc<dyn Source> = Arc::new(source);
    let mut sources = BTreeMap::new();
    let mut stores: BTreeMap<String, Arc<dyn Store>> = BTreeMap::new();
    for (name, connection) in &bootstrap.connections {
        match connection.serves() {
            Some(serves) if serves.flags => {
                sources.insert(name.clone(), Arc::clone(&source));
            }
            Some(_) => {
                stores.insert(name.clone(), Arc::new(Unasked));
            }
            None => {}
        }
    }
    let status = Arc::new(Status::new());
    let registry = Arc::new(Registry::guarded(Vec::new(), Arc::clone(&status)));
    let loader = Loader::new(wire::loader_config(bootstrap), sources, registry, status)
        .with_clock(Arc::new(WallClock))
        .with_segments(wire::segment_setup(bootstrap, stores, BTreeMap::new()));
    let mut loader = bounded(
        loader,
        wire::max_objects(bootstrap),
        &wire::span_entries(bootstrap).refused_headers,
    );
    loader.check().await
}
