//! `semaffore check`: the bootstrap file and a folder of flag files, read by the code the relay reads them with. No
//! connection is dialled and no secret reference is resolved.

use std::collections::{BTreeMap, HashSet};
use std::ffi::OsString;
use std::io::Write;
use std::path::PathBuf;
use std::process::ExitCode;
use std::sync::Arc;

use clap::Parser;
use semaffore_config::{
    AdminKey, ApiKey, Bootstrap, ConfigError, Connection, FlagEntry, Overrides, Startup,
};
use semaffore_core::loader::Loader;
use semaffore_core::loader::check::{Finding, Severity};
use semaffore_core::segments::{Command, Reply, Store, StoreError};
use semaffore_core::source::{BoxFuture, Source};
use semaffore_core::state::{Registry, Status};
use semaffore_file::FileSource;
use semaffore_otel::Variables;
use semaffore_s3::S3BuildError;
use semaffore_valkey::ValkeyBuildError;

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
    /// A folder laid out as the bucket or directory of the flag connection. One folder stands for one connection.
    folder: Option<PathBuf>,
    /// The folder of one flag connection, as NAME=FOLDER: give one for each when flags are read from several.
    #[arg(long = "connection-folder", value_name = "NAME=FOLDER", value_parser = named_folder, conflicts_with = "folder")]
    connection_folders: Vec<(String, PathBuf)>,
}

fn named_folder(argument: &str) -> Result<(String, PathBuf), &'static str> {
    argument
        .split_once('=')
        .filter(|(name, folder)| !name.is_empty() && !folder.is_empty())
        .map(|(name, folder)| (name.to_owned(), PathBuf::from(folder)))
        .ok_or("expected NAME=FOLDER")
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
    let args: Vec<OsString> = args.into_iter().map(Into::into).collect();
    let arguments = match Arguments::try_parse_from(&args) {
        Ok(arguments) => arguments,
        Err(error) => {
            // a refusal repeats the argument: it is told of the arguments as they print
            let printable = args.iter().map(|arg| shown(&arg.to_string_lossy()));
            let error = Arguments::try_parse_from(printable).err().unwrap_or(error);
            let _ = error.print();
            return if error.use_stderr() {
                ExitCode::from(2)
            } else {
                ExitCode::SUCCESS
            };
        }
    };
    let mut named = HashSet::new();
    if !arguments
        .connection_folders
        .iter()
        .all(|(name, _)| named.insert(name))
    {
        let _ = writeln!(
            std::io::stderr(),
            "error: --connection-folder is given twice for one connection"
        );
        return ExitCode::from(2);
    }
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
    let Told {
        findings,
        wrong_arguments,
    } = runtime.block_on(findings(&arguments, overrides, telemetry));
    for finding in &findings {
        let level = match finding.severity {
            Severity::Problem => "error",
            Severity::Warning => "warning",
        };
        let text = shown(&finding.text);
        let _ = writeln!(
            std::io::stderr(),
            "{level}: {}: {text}",
            shown(&finding.file)
        );
    }
    if wrong_arguments {
        return ExitCode::from(2);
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

/// What a check has to tell.
struct Told {
    findings: Vec<Finding>,
    /// An argument does not fit the file.
    wrong_arguments: bool,
}

async fn findings(arguments: &Arguments, overrides: &Overrides, telemetry: &Variables) -> Told {
    let file = arguments.bootstrap.display().to_string();
    let refused = |error: RunError| Told {
        findings: vec![finding(Severity::Problem, &file, error.report())],
        wrong_arguments: false,
    };
    let text = match tokio::fs::read_to_string(&arguments.bootstrap).await {
        Ok(text) => text,
        Err(error) => return refused(error.into()),
    };
    let bootstrap = match Bootstrap::from_yaml_with(&text, overrides) {
        Ok(bootstrap) => bootstrap,
        Err(error) => {
            let (faults, part) = bootstrap_faults(&text, error, overrides).await;
            let mut found: Vec<Finding> = faults
                .into_iter()
                .map(|fault| finding(Severity::Problem, &file, fault))
                .collect();
            // the files of the folders are judged by what reads of the bootstrap file
            if let Some(part) = part.map(readable)
                && let Ok(folders) = folders(&part, arguments)
                && !folders.is_empty()
            {
                found.extend(folder_findings(&file, &part, &folders).await);
            }
            return Told {
                findings: found,
                wrong_arguments: false,
            };
        }
    };
    // a rule of the wiring does not stop the check of the files
    let broken = wire::offline_faults(&bootstrap).await.into_iter();
    let mut found: Vec<Finding> = broken
        .flat_map(|error| lines_told(&text, &RunError::from(error).report()))
        .map(|fault| finding(Severity::Problem, &file, fault))
        .collect();
    let ignored = bootstrap.ignored.iter();
    found.extend(ignored.map(|key| finding(Severity::Warning, &file, format!("ignored: {key}"))));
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
    // both keys are in this file, so no folder is needed to tell it
    if bootstrap.flags.as_ref().is_some_and(|flags| {
        let admin = plain_admin_keys(&bootstrap);
        flags.api_keys.iter().any(|key| admin.contains(key))
    }) {
        found.push(admin_key_of(&file, "default"));
    }
    let mut wrong_arguments = false;
    match folders(&bootstrap, arguments) {
        Ok(folders) if folders.is_empty() => {}
        Ok(folders) => {
            for told in folder_findings(&file, &bootstrap, &folders).await {
                if !found.contains(&told) {
                    found.push(told);
                }
            }
        }
        // the one problem of the folders is a name the file does not declare
        Err((severity, text)) => {
            wrong_arguments = severity == Severity::Problem;
            found.push(finding(severity, &file, text));
        }
    }
    Told {
        findings: found,
        wrong_arguments,
    }
}

/// Each line of a refusal of the start, with the line of the file where its key path stands.
fn lines_told(text: &str, report: &str) -> Vec<String> {
    let paths = report.split('\n').map(|fault| {
        let told = fault.strip_prefix("bootstrap file: ").unwrap_or(fault);
        told.split_once(": ").map_or(told, |(path, _)| path)
    });
    // one parse for all the faults
    let lines = Bootstrap::lines_of(text, paths);
    report
        .split('\n')
        .zip(lines)
        .map(|(fault, line)| {
            line.map_or_else(|| fault.to_owned(), |line| format!("{fault} (line {line})"))
        })
        .collect()
}

/// What of a refused bootstrap file files can be read by: the sources on a declared connection, with a usable prefix.
fn readable(mut part: Bootstrap) -> Bootstrap {
    if let Some(sets) = &mut part.flag_sets {
        sets.sources.retain(|source| {
            let clean = source
                .prefix
                .as_deref()
                .is_none_or(|prefix| !prefix.starts_with('/') && !prefix.contains(".."));
            clean && part.connections.contains_key(&source.connection)
        });
    }
    if let Some(flags) = &mut part.flags {
        let declared = |entry: &FlagEntry| part.connections.contains_key(&entry.connection);
        flags.sources.retain(declared);
        flags.segments.retain(declared);
    }
    part
}

/// Every fault of a bootstrap file the start refuses: each value that does not decode, then, of what does, each broken
/// rule of the file and of the wiring.
async fn bootstrap_faults(
    text: &str,
    error: ConfigError,
    overrides: &Overrides,
) -> (Vec<String>, Option<Bootstrap>) {
    let mut faults: Vec<String> = Bootstrap::read_faults(text)
        .into_iter()
        .map(|fault| format!("bootstrap file: {fault}"))
        .collect();
    let (rules, part) = Bootstrap::check_rules(text, overrides);
    // a refusal that is no rule of what decodes, such as of a block read key by key, is told as the start tells it
    if faults.is_empty() && rules.is_empty() {
        faults.extend(lines_told(text, &RunError::from(error).report()));
    }
    let report = rules.join("\n");
    let mut unknown = Bootstrap::unknown_connections(text).into_iter();
    let located = lines_told(text, &report)
        .into_iter()
        .filter(|fault| !fault.is_empty())
        .enumerate()
        .map(|(at, fault)| {
            // the reader names no path for a connection that is not declared
            let fault = if fault.starts_with("connection: ")
                && let Some((path, Some(line))) = unknown.next()
            {
                format!("{fault} ({path}, line {line})")
            } else {
                fault
            };
            // as the start writes the first
            if at == 0 {
                format!("bootstrap file: {fault}")
            } else {
                fault
            }
        });
    faults.extend(located);
    if let Some(part) = &part {
        let wired = wire::offline_faults(part).await;
        let wired: Vec<String> = wired
            .into_iter()
            .filter(|fault| !repeats(fault, &faults))
            .flat_map(|fault| lines_told(text, &RunError::from(fault).report()))
            .collect();
        for line in wired {
            if !faults.contains(&line) {
                faults.push(line);
            }
        }
    }
    (faults, part)
}

/// Is a refusal of the wiring already told by a rule of the file, or of a value that does not decode?
fn repeats(fault: &wire::WireError, told: &[String]) -> bool {
    let named = |place: String| told.iter().any(|line| line.contains(&place));
    if let wire::WireError::NoPath(name)
    | wire::WireError::S3(
        S3BuildError::NoBucket(name)
        | S3BuildError::Attempts(name)
        | S3BuildError::Secret(name)
        | S3BuildError::Credentials(name),
    )
    | wire::WireError::Valkey(
        ValkeyBuildError::NoAddress(name)
        | ValkeyBuildError::Address(name)
        | ValkeyBuildError::NotSupported(name, "sentinel"),
    ) = fault
    {
        return named(format!("connections.{name}")) || named(format!("connection \"{name}\""));
    }
    if let wire::WireError::Exporter(name, _) = fault {
        return named(format!("exporters.{name}"));
    }
    matches!(
        fault,
        wire::WireError::Listeners(_) | wire::WireError::Tls(_) | wire::WireError::Key(_)
    ) && named("server.listeners".to_owned())
}

/// The folder of each flag connection, none when no folder was given. This alone says which connection a folder stands
/// for, and every reader takes its folders from here. A folder is one bucket or directory: the positional one is that
/// of the only flag connection the file declares, never of several, since a file may name any declared connection.
fn folders(
    bootstrap: &Bootstrap,
    arguments: &Arguments,
) -> Result<BTreeMap<String, PathBuf>, (Severity, String)> {
    let flag_connections: Vec<&String> = bootstrap
        .connections
        .iter()
        .filter(|(_, connection)| connection.serves().is_some_and(|serves| serves.flags))
        .map(|(name, _)| name)
        .collect();
    if let Some(folder) = &arguments.folder {
        return match flag_connections.as_slice() {
            [] => Ok(BTreeMap::new()),
            [only] => Ok(BTreeMap::from([((*only).clone(), folder.clone())])),
            several => {
                let names = several
                    .iter()
                    .map(|name| name.as_str())
                    .collect::<Vec<_>>()
                    .join(", ");
                Err((
                    Severity::Warning,
                    format!(
                        "not checked: the files of the folder: the file declares several flag connections \
                         ({names}); give each its folder with --connection-folder NAME=FOLDER"
                    ),
                ))
            }
        };
    }
    let given: BTreeMap<String, PathBuf> = arguments.connection_folders.iter().cloned().collect();
    if given.is_empty() {
        return Ok(given);
    }
    if given.keys().any(|name| !flag_connections.contains(&name)) {
        return Err((
            Severity::Problem,
            "--connection-folder names no flag connection of the file".to_owned(),
        ));
    }
    let missing: Vec<&str> = flag_connections
        .iter()
        .filter(|name| !given.contains_key(**name))
        .map(|name| name.as_str())
        .collect();
    if !missing.is_empty() {
        return Err((
            Severity::Warning,
            format!(
                "not checked: the files of the folders: no --connection-folder for {}",
                missing.join(", ")
            ),
        ));
    }
    Ok(given)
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
                tell(
                    format!("connections.{name}"),
                    "the bucket is not read and no credentials are looked up",
                );
                if s3.credentials.as_ref().is_some_and(|block| {
                    block.access_key_id.is_some()
                        || block.secret_access_key.is_some()
                        || block.session_token.is_some()
                        || block.external_id.is_some()
                }) {
                    tell(place("credentials"), SECRET);
                }
                if s3
                    .credentials
                    .as_ref()
                    .is_some_and(|block| block.token_file.is_some())
                {
                    tell(place("credentials.tokenFile"), FILE);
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
                match valkey.startup {
                    Some(Startup::Wait) => tell(
                        place("startup"),
                        "the store is not dialled, the start waits for it",
                    ),
                    Some(Startup::Skip) | None => {
                        tell(format!("connections.{name}"), "the store is not dialled");
                    }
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

async fn folder_findings(
    file: &str,
    bootstrap: &Bootstrap,
    folders: &BTreeMap<String, PathBuf>,
) -> Vec<Finding> {
    let mut sources = BTreeMap::new();
    for (name, folder) in folders {
        let mut source = FileSource::new(folder);
        if matches!(bootstrap.connections.get(name), Some(Connection::S3(_))) {
            source = source.as_bucket();
        }
        if let Err(error) = source.check_root().await {
            let shown = folder.display().to_string();
            return vec![finding(Severity::Problem, &shown, error.to_string())];
        }
        let source: Arc<dyn Source> = Arc::new(source);
        sources.insert(name.clone(), source);
    }
    let mut stores: BTreeMap<String, Arc<dyn Store>> = BTreeMap::new();
    for (name, connection) in &bootstrap.connections {
        if connection.serves().is_some_and(|serves| !serves.flags) {
            stores.insert(name.clone(), Arc::new(Unasked));
        }
    }
    let status = Arc::new(Status::new());
    let admin = plain_admin_keys(bootstrap);
    let registry = Arc::new(Registry::guarded(admin, Arc::clone(&status)));
    let config = wire::loader_config(bootstrap);
    let loader = Loader::new(config, sources, registry, Arc::clone(&status))
        .with_clock(Arc::new(WallClock))
        .with_segments(wire::segment_setup(bootstrap, stores, BTreeMap::new()));
    let mut loader = bounded(
        loader,
        wire::max_objects(bootstrap),
        &wire::span_entries(bootstrap).refused_headers,
    );
    let mut found = loader.check().await;
    found.extend(
        status
            .collisions()
            .lost_keys
            .keys()
            .map(|set| admin_key_of(file, set)),
    );
    found
}

/// The plain admin keys, which win over the keys of the flag sets as in the start; a secret reference is not read.
fn plain_admin_keys(bootstrap: &Bootstrap) -> Vec<ApiKey> {
    bootstrap
        .auth
        .admin_keys
        .iter()
        .filter_map(|key| match key {
            AdminKey::Plain(plain) => Some(plain.clone()),
            AdminKey::Secret(_) => None,
        })
        .collect()
}

/// A flag set has a key that is an admin key too. It is told by the name of the set, never by the key.
fn admin_key_of(file: &str, set: &str) -> Finding {
    let text = format!(
        "flag set {set}: an API key of it is also in auth.adminKeys; the relay does not route that key"
    );
    finding(Severity::Problem, file, text)
}
