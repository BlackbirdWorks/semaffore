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
    AdminKey, ApiKey, Bootstrap, ConfigError, Connection, Overrides, Role, S3Connection, Startup,
    ValkeyConnection, printable, valid_name,
};
use semaffore_core::SystemTicker;
use semaffore_core::TimerWaiter;
use semaffore_core::{
    BoxFuture, Command, Members, Registry, Reply, SegmentSetup, Source, Status, Store, StoreError,
};
use semaffore_file::FileSource;
use semaffore_loader::{Finding, Loader, LoaderConfig, Severity};
use semaffore_otel::Variables;
use semaffore_s3::S3BuildError;
use semaffore_valkey::ValkeyBuildError;

use crate::{
    app::{RunError, WallClock, bounded},
    describe,
    wire::{self, cap_of, lone_cap_warning, password_warning},
};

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
    #[arg(
        long = "connection-folder",
        value_name = "NAME=FOLDER",
        conflicts_with = "folder"
    )]
    connection_folders: Vec<String>,
}

const TWICE: &str = "--connection-folder is given twice for one connection";

/// How the `--connection-folder` argument at `index` is named: it is never echoed.
fn folder_argument(index: usize) -> String {
    let at = index.saturating_add(1);
    let suffix = match (at % 10, at % 100) {
        (_, 11..=13) => "th",
        (1, _) => "st",
        (2, _) => "nd",
        (3, _) => "rd",
        _ => "th",
    };
    format!("the {at}{suffix} --connection-folder argument")
}

/// The two parts of a `NAME=FOLDER` argument.
fn named_folder(argument: &str) -> Option<(&str, &str)> {
    argument
        .split_once('=')
        .filter(|(name, folder)| !name.is_empty() && !folder.is_empty())
}

/// Whether two arguments give one name, of those with one `=` alone: it says itself where its name ends.
fn repeats_a_name(arguments: &[String]) -> bool {
    let mut named = HashSet::new();
    arguments
        .iter()
        .filter(|argument| argument.matches('=').count() == 1)
        .filter_map(|argument| named_folder(argument))
        .any(|(name, _)| !named.insert(name))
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

    fn members<'a>(&'a self, _key: &'a str) -> BoxFuture<'a, Result<Option<Members>, StoreError>> {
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
            let escaped = args.iter().map(|arg| printable(&arg.to_string_lossy()));
            let error = Arguments::try_parse_from(escaped).err().unwrap_or(error);
            let _ = error.print();
            return if error.use_stderr() {
                ExitCode::from(2)
            } else {
                ExitCode::SUCCESS
            };
        }
    };
    let mut named = HashSet::new();
    for (at, argument) in arguments.connection_folders.iter().enumerate() {
        let Some((name, _)) = named_folder(argument) else {
            let _ = writeln!(
                std::io::stderr(),
                "error: {}: expected NAME=FOLDER",
                folder_argument(at)
            );
            return ExitCode::from(2);
        };
        // of a name the schema refuses, the argument may be cut at another `=`: `folders` looks at those
        let one_cut = argument.matches('=').count() == 1;
        if one_cut && valid_name(name) && !named.insert(name) {
            let _ = writeln!(std::io::stderr(), "error: {TWICE}");
            return ExitCode::from(2);
        }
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
    let Answer {
        findings,
        wrong_arguments,
    } = runtime.block_on(findings(&arguments, overrides, telemetry));
    tell(&findings, wrong_arguments)
}

/// Print the findings, or that there is none, and give the exit code of the check.
fn tell(findings: &[Finding], wrong_arguments: bool) -> ExitCode {
    for finding in findings {
        let level = match finding.severity {
            Severity::Problem => "error",
            Severity::Warning => "warning",
        };
        let text = printable(&finding.text);
        let _ = writeln!(
            std::io::stderr(),
            "{level}: {}: {text}",
            printable(&finding.file)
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

fn finding(severity: Severity, file: &str, text: String) -> Finding {
    Finding {
        severity,
        file: file.to_owned(),
        text,
    }
}

/// What a check has to tell.
struct Answer {
    findings: Vec<Finding>,
    /// An argument does not fit the file.
    wrong_arguments: bool,
}

async fn findings(arguments: &Arguments, overrides: &Overrides, telemetry: &Variables) -> Answer {
    let file = arguments.bootstrap.display().to_string();
    let refused = |error: RunError| Answer {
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
            return refused_findings(&text, &error, arguments, overrides, telemetry).await;
        }
    };
    // a rule of the wiring does not stop the check of the files
    let broken = wire::offline_faults(&bootstrap).await.into_iter();
    let mut found: Vec<Finding> = broken
        .map(|error| finding(Severity::Problem, &file, RunError::from(error).report()))
        .collect();
    found.extend(warnings(&file, &bootstrap, telemetry).await);
    // both keys are in this file, so no folder is needed to tell it
    found.extend(default_admin_key(&file, &bootstrap));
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
    Answer {
        findings: found,
        wrong_arguments,
    }
}

/// What the start warns about and what a check does not look at: told beside the faults, if there are any.
async fn warnings(file: &str, bootstrap: &Bootstrap, telemetry: &Variables) -> Vec<Finding> {
    let ignored = bootstrap
        .ignored
        .iter()
        .map(|key| format!("ignored: {key}"));
    ignored
        .chain(wiring_warnings(bootstrap))
        .chain(telemetry_warnings(bootstrap, telemetry))
        .chain(not_checked(bootstrap).await)
        .map(|text| finding(Severity::Warning, file, text))
        .collect()
}

/// The warnings of the start that the file alone decides.
fn wiring_warnings(bootstrap: &Bootstrap) -> Vec<String> {
    let mut found: Vec<String> = bootstrap
        .connections
        .iter()
        .filter_map(|(name, connection)| {
            let Connection::Valkey(valkey) = connection else {
                return None;
            };
            let warning = password_warning(valkey)?;
            Some(format!("connections.{name}: {warning}"))
        })
        .collect();
    let has_ops = bootstrap
        .server
        .listeners
        .iter()
        .any(|one| one.role == Some(Role::Ops));
    if let Some(warning) = lone_cap_warning(has_ops, cap_of(bootstrap, Role::Api)) {
        found.push(warning.to_owned());
    }
    found
}

/// Is `told` the line of an ignored key whose value a problem of `found` refuses?
fn refused_and_ignored(told: &Finding, found: &[Finding]) -> bool {
    told.text.strip_prefix("ignored: ").is_some_and(|key| {
        // the value of the key, or of a key below it
        // a topology key is followed by its reason in brackets
        let of_key = [format!(" {key}: "), format!(" {key}."), format!(" {key} (")];
        // or of an item of its list, which refuses a client option as a whole; the items of another list, such as
        // `flagFiles`, have faults of their own beside a key that is still ignored
        let of_item = key.contains(".client.").then(|| format!(" {key}["));
        // the space in front: only the first broken rule of a refusal has `bootstrap file: ` before its path
        found.iter().any(|problem| {
            let line = format!(" {}", problem.text);
            of_key.iter().chain(&of_item).any(|at| line.contains(at))
        })
    })
}

/// The default flag set has a key that is an admin key too.
fn default_admin_key(file: &str, bootstrap: &Bootstrap) -> Option<Finding> {
    let admin = plain_admin_keys(bootstrap);
    let flags = bootstrap.flags.as_ref()?;
    flags
        .api_keys
        .iter()
        .any(|key| admin.contains(key))
        .then(|| admin_key_of(file, "default"))
}

/// What of a refused bootstrap file the files of the folders can be read by: the sources on a declared connection,
/// without a `key` and with a prefix that stays below the folder.
fn readable(part: &Bootstrap) -> Bootstrap {
    let mut part = part.clone();
    let connections = &part.connections;
    let usable = |connection: &str, prefix: Option<&str>| {
        let clean = prefix.is_none_or(|prefix| !prefix.starts_with('/') && !prefix.contains(".."));
        clean && connections.contains_key(connection)
    };
    if let Some(sets) = &mut part.flag_sets {
        sets.sources.retain(|source| {
            let keyed = source.key.as_deref().is_some_and(|key| !key.is_empty());
            !keyed && usable(&source.connection, source.prefix.as_deref())
        });
    }
    if let Some(flags) = &mut part.flags {
        for entries in [&mut flags.sources, &mut flags.segments] {
            entries.retain(|entry| usable(&entry.connection, entry.prefix.as_deref()));
        }
    }
    part
}

/// Everything to tell of a bootstrap file that the start refuses: its faults, and, of a file that reads, what else can
/// be told of it and of the files of its folders.
async fn refused_findings(
    text: &str,
    error: &ConfigError,
    arguments: &Arguments,
    overrides: &Overrides,
    telemetry: &Variables,
) -> Answer {
    let file = arguments.bootstrap.display().to_string();
    let checked = Bootstrap::check_rules(text, overrides);
    let mut faults = checked.rules;
    // a refusal that is no rule of the file is told as the start tells it
    if faults.is_empty() {
        faults.push(error.to_string());
    }
    if let Some(first) = faults.first_mut() {
        *first = format!("bootstrap file: {first}");
    }
    if let Some(part) = &checked.part {
        for fault in wire::offline_faults(part).await {
            if !repeats(&fault, &faults) {
                faults.push(RunError::from(fault).report());
            }
        }
    }
    let mut found: Vec<Finding> = faults
        .into_iter()
        .map(|fault| finding(Severity::Problem, &file, fault))
        .collect();
    if let Some(part) = &checked.part {
        let mut beside = warnings(&file, part, telemetry).await;
        // a key that is refused is not told as ignored too
        beside.retain(|told| !refused_and_ignored(told, &found));
        found.extend(beside);
        found.extend(default_admin_key(&file, part));
    }
    refused_folders(&file, checked.part.as_ref(), arguments, &mut found).await;
    let twice = repeats_a_name(&arguments.connection_folders);
    // the folders of a refused file that reads have told it already
    let told = finding(Severity::Problem, &file, TWICE.to_owned());
    if twice && !found.contains(&told) {
        found.push(told);
    }
    Answer {
        findings: found,
        wrong_arguments: twice,
    }
}

/// What the files of the folders add to the findings of a refused bootstrap file.
async fn refused_folders(
    file: &str,
    part: Option<&Bootstrap>,
    arguments: &Arguments,
    found: &mut Vec<Finding>,
) {
    let Some(part) = part.map(readable) else {
        if arguments.folder.is_some() || !arguments.connection_folders.is_empty() {
            let text = "not checked: the files of the folders: the bootstrap file is refused";
            found.push(finding(Severity::Warning, file, text.to_owned()));
        }
        return;
    };
    match folders(&part, arguments) {
        Ok(folders) if folders.is_empty() => {}
        Ok(folders) => {
            let mut told = folder_findings(file, &part, &folders).await;
            told.retain(|one| !found.contains(one));
            found.append(&mut told);
        }
        Err((severity, text)) => found.push(finding(severity, file, text)),
    }
}

/// Is a refusal of the wiring already told by a rule of the file? Only the field it is about counts: another fault of
/// the same connection is no reason to leave it out.
fn repeats(fault: &wire::WireError, told: &[String]) -> bool {
    let named = |place: String| told.iter().any(|line| line.contains(&place));
    let of = |name: &str, field: &str| named(format!("connections.{name}.{field}"));
    match fault {
        wire::WireError::NoPath(name) => of(name, "path"),
        wire::WireError::S3(S3BuildError::NoBucket(name)) => {
            of(name, "bucket") || named(format!("connection \"{name}\""))
        }
        wire::WireError::S3(S3BuildError::Attempts(name)) => of(name, "retry"),
        wire::WireError::S3(S3BuildError::Secret(name) | S3BuildError::Credentials(name)) => {
            of(name, "credentials")
        }
        wire::WireError::Valkey(ValkeyBuildError::NoAddress(name)) => {
            // of a `sentinel` block the block is told: it asks for the addresses itself
            of(name, "addresses")
                || of(name, "sentinel")
                || named(format!("connections.{name}: a valkey"))
        }
        wire::WireError::Valkey(ValkeyBuildError::Address(name)) => of(name, "addresses"),
        wire::WireError::Valkey(ValkeyBuildError::NotSupported(name, "sentinel")) => {
            of(name, "sentinel")
        }
        // each text of the wiring starts with the field it is about
        wire::WireError::Exporter(name, what) => {
            let field = what.split_whitespace().next().unwrap_or_default();
            named(format!("exporters.{name}.{field}"))
        }
        wire::WireError::Listeners(_) | wire::WireError::Tls(_) | wire::WireError::Key(_) => {
            named("server.listeners".to_owned())
        }
        // the build errors of S3 and Valkey are open to new variants in their own crates
        wire::WireError::S3(_)
        | wire::WireError::Valkey(_)
        | wire::WireError::SourceNotBuilt(_)
        | wire::WireError::NoRoot(_)
        | wire::WireError::AdminKey(_)
        | wire::WireError::Enrichment
        | wire::WireError::TlsSecret { .. } => false,
    }
}

/// The folder each `--connection-folder` gives, by its connection.
fn given_folders(arguments: &Arguments) -> Result<BTreeMap<String, PathBuf>, String> {
    let mut given = BTreeMap::new();
    let parts = arguments.connection_folders.iter();
    for (name, folder) in parts.filter_map(|argument| named_folder(argument)) {
        let before = given.insert(name.to_owned(), PathBuf::from(folder));
        if before.is_some() {
            return Err(TWICE.to_owned());
        }
    }
    Ok(given)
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
    let given = given_folders(arguments).map_err(|text| (Severity::Problem, text))?;
    // flag sources and not one folder for any of them: nothing of the flag files is looked at, which a check says
    if arguments.connection_folders.is_empty() && !flag_connections.is_empty() {
        return Err((
            Severity::Warning,
            "not checked: the flag files: no folder is given; give one, or --connection-folder \
             NAME=FOLDER"
                .to_owned(),
        ));
    }
    if given.is_empty() {
        return Ok(given);
    }
    let unmatched = arguments.connection_folders.iter().position(|argument| {
        named_folder(argument)
            .is_some_and(|(name, _)| !flag_connections.iter().any(|one| *one == name))
    });
    if let Some(at) = unmatched {
        return Err((
            Severity::Problem,
            format!(
                "{} names no flag connection of the file",
                folder_argument(at)
            ),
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

const SECRET: &str = "the secret is not resolved";
const FILE: &str = "the file is read on the relay's host";

/// The lines of what a check leaves to the start.
struct NotChecked(Vec<String>);

impl NotChecked {
    fn tell(&mut self, place: &str, why: &str) {
        self.0.push(format!("not checked: {place}: {why}"));
    }

    fn connection(&mut self, name: &str, connection: &Connection) {
        match connection {
            Connection::S3(s3) => self.s3(name, s3),
            Connection::Valkey(valkey) => self.valkey(name, valkey),
            Connection::File(_) | Connection::Unsupported => {}
        }
    }

    fn s3(&mut self, name: &str, s3: &S3Connection) {
        let place = |key: &str| format!("connections.{name}.{key}");
        self.tell(
            &format!("connections.{name}"),
            "the bucket is not read and no credentials are looked up",
        );
        if s3.credentials.as_ref().is_some_and(|block| {
            block.access_key_id.is_some()
                || block.secret_access_key.is_some()
                || block.session_token.is_some()
                || block.external_id.is_some()
        }) {
            self.tell(&place("credentials"), SECRET);
        }
        if s3
            .credentials
            .as_ref()
            .is_some_and(|block| block.token_file.is_some())
        {
            self.tell(&place("credentials.tokenFile"), FILE);
        }
    }

    fn valkey(&mut self, name: &str, valkey: &ValkeyConnection) {
        let place = |key: &str| format!("connections.{name}.{key}");
        if valkey.password.is_some() {
            self.tell(&place("password"), SECRET);
        }
        let tls = valkey.tls.as_ref().filter(|tls| tls.enable);
        if tls.is_some_and(|tls| tls.ca_bundle_file.is_some()) {
            self.tell(&place("tls.caBundleFile"), FILE);
        }
        match valkey.startup {
            Some(Startup::Wait) => self.tell(
                &place("startup"),
                "the store is not dialled, the start waits for it",
            ),
            Some(Startup::Skip) | None => {
                self.tell(&format!("connections.{name}"), "the store is not dialled");
            }
        }
    }

    fn listeners(&mut self, bootstrap: &Bootstrap) {
        for (index, listener) in bootstrap.server.listeners.iter().enumerate() {
            self.tell(
                &format!("server.listeners[{index}].address"),
                "the address is not bound",
            );
            if let Some(tls) = &listener.tls
                && (tls.cert_file.is_some() || tls.cert.is_some() || tls.key.is_some())
            {
                self.tell(
                    &format!("server.listeners[{index}].tls"),
                    "the certificate and the key are loaded by the start",
                );
            }
        }
    }

    fn admin_keys(&mut self, bootstrap: &Bootstrap) {
        for (index, key) in bootstrap.auth.admin_keys.iter().enumerate() {
            if matches!(key, AdminKey::Secret(_)) {
                self.tell(&format!("auth.adminKeys[{index}]"), SECRET);
            }
        }
    }
}

/// What the start does that a check does not: it needs a secret, a socket, a store or a file of the relay's host.
/// Each is told, by its place in the file, so a clean check does not pass it in silence. No value is told.
async fn not_checked(bootstrap: &Bootstrap) -> Vec<String> {
    let mut untold = NotChecked(Vec::new());
    for (name, connection) in &bootstrap.connections {
        untold.connection(name.as_str(), connection);
    }
    untold.listeners(bootstrap);
    untold.admin_keys(bootstrap);
    let NotChecked(mut found) = untold;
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
    let (mut unrooted, mut skipped) = (Vec::new(), Vec::new());
    for (name, folder) in folders {
        let mut source = FileSource::new(folder);
        if matches!(bootstrap.connections.get(name), Some(Connection::S3(_))) {
            source = source.as_bucket();
        }
        if let Err(error) = source.check_root().await {
            let shown = folder.display().to_string();
            unrooted.push(finding(Severity::Problem, &shown, error.to_string()));
            continue;
        }
        skipped.push(name);
        let source: Arc<dyn Source> = Arc::new(source);
        sources.insert(name.clone(), source);
    }
    // the files of one connection are judged together with those of the others, so none is read
    if !unrooted.is_empty() {
        unrooted.extend(skipped.into_iter().map(|name| {
            let text = format!(
                "not checked: the files of the folder of {name}: another folder cannot be read"
            );
            finding(Severity::Warning, file, text)
        }));
        return unrooted;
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
    let config = LoaderConfig::from_bootstrap(bootstrap);
    let loader = Loader::new(config, sources, registry, Arc::clone(&status))
        .with_clock(Arc::new(WallClock))
        .with_segments(SegmentSetup::from_bootstrap(
            bootstrap,
            stores,
            BTreeMap::new(),
            Arc::new(SystemTicker::start()),
            Arc::new(TimerWaiter),
        ));
    let mut loader = bounded(
        loader,
        wire::max_objects(bootstrap),
        &wire::span_entries(bootstrap).refused_headers,
    )
    .with_declared_connections(bootstrap.connections.keys().cloned());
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
