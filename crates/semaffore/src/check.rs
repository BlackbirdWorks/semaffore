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
    AdminKey, ApiKey, Bootstrap, Checked, ConfigError, Connection, FlagEntry, Overrides, Role,
    S3Connection, Startup, ValkeyConnection, printable, valid_name,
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

/// The connection and folder of one `--connection-folder`, the connection by the name it is held under. A name the
/// schema refuses may hold a `=` of its own, so each place the argument can be cut at is looked up, the longest first.
fn resolved(argument: &str, checked: Option<&Checked>) -> Option<(String, PathBuf)> {
    let renamed = argument.rmatch_indices('=').find_map(|(at, _)| {
        let (name, folder) = argument.split_at(at);
        let told = checked?.folder_name(name)?;
        Some((told, folder.strip_prefix('=')?))
    });
    renamed
        .or_else(|| named_folder(argument))
        .map(|(name, folder)| (name.to_owned(), PathBuf::from(folder)))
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
        // of a name the schema refuses, the file says where it ends, as of an argument with more than one `=`:
        // `folders` looks at those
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
    let bootstrap = arguments.bootstrap.display().to_string();
    let mut findings = findings;
    name_the_files(&mut findings, &bootstrap);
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

/// What stands before the line of a name that is not told.
const UNTOLD: &str = "<name on line ";

/// A name that is not told stands for a line, so its own line of output names the file of that line, where it does not
/// already: a connection by the bootstrap file.
fn name_the_files(findings: &mut [Finding], bootstrap: &str) {
    for finding in findings {
        // the finding of the bootstrap file has its path as its file, and no other has
        if through(finding) && finding.file != bootstrap {
            name_the_file(finding, bootstrap);
        }
    }
}

/// Does a name that is not told lead a path of the line, as that of a connection does for each file read through it?
fn through(finding: &Finding) -> bool {
    [&finding.file, &finding.text]
        .iter()
        .any(|part| part.contains(UNTOLD) && part.contains(">/"))
}

fn name_the_file(finding: &mut Finding, bootstrap: &str) {
    finding.text = format!("{} (the name is in {bootstrap})", finding.text);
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
            return refused_findings(&text, error, arguments, overrides, telemetry).await;
        }
    };
    // a rule of the wiring does not stop the check of the files
    let broken = wire::offline_faults(&bootstrap).await.into_iter();
    let mut found: Vec<Finding> = broken
        .flat_map(|error| lines_told(&text, &RunError::from(error).report()))
        .map(|fault| finding(Severity::Problem, &file, fault))
        .collect();
    found.extend(warnings(&file, &bootstrap, &[], telemetry).await);
    // both keys are in this file, so no folder is needed to tell it
    found.extend(default_admin_key(&file, &bootstrap));
    let mut wrong_arguments = false;
    match folders(&bootstrap, arguments, &[], None) {
        Ok(folders) if folders.is_empty() => {}
        Ok(folders) => {
            for told in folder_findings(&file, &bootstrap, &folders, BTreeMap::new()).await {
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
            // a name that is told by its line says that line itself, and no other
            let line = line.filter(|line| !fault.contains(&format!("{UNTOLD}{line} column ")));
            line.map_or_else(|| fault.to_owned(), |line| format!("{fault} (line {line})"))
        })
        .collect()
}

/// What the start warns about and what a check does not look at: told beside the faults, if there are any.
async fn warnings(
    file: &str,
    bootstrap: &Bootstrap,
    lost: &[String],
    telemetry: &Variables,
) -> Vec<Finding> {
    let ignored = bootstrap
        .ignored
        .iter()
        .map(|key| format!("ignored: {key}"));
    ignored
        .chain(wiring_warnings(bootstrap, lost))
        .chain(telemetry_warnings(bootstrap, telemetry))
        .chain(not_checked(bootstrap).await)
        .map(|text| finding(Severity::Warning, file, text))
        .collect()
}

/// The warnings of the start that the file alone decides. One that reads a setting that is not read (`lost`) is not
/// told: what stands in for a refused value is not what the file says.
fn wiring_warnings(bootstrap: &Bootstrap, lost: &[String]) -> Vec<String> {
    let mut found: Vec<String> = bootstrap
        .connections
        .iter()
        .filter_map(|(name, connection)| {
            let Connection::Valkey(valkey) = connection else {
                return None;
            };
            let warning = password_warning(valkey).filter(|_| !unread_tls(lost, name))?;
            Some(format!("connections.{name}: {warning}"))
        })
        .collect();
    let has_ops = bootstrap
        .server
        .listeners
        .iter()
        .any(|one| one.role == Some(Role::Ops));
    if !unread_listener_role(lost)
        && let Some(warning) = lone_cap_warning(has_ops, cap_of(bootstrap, Role::Api))
    {
        found.push(warning.to_owned());
    }
    found
}

/// Is `tls.enable` of the connection `name` not read?
fn unread_tls(lost: &[String], name: &str) -> bool {
    let tls = format!("connections.{name}.tls");
    lost.iter()
        .any(|at| *at == tls || at.strip_prefix(&tls) == Some(".enable"))
}

/// Is a listener, or the role of one, not read? It may be the ops listener.
fn unread_listener_role(lost: &[String]) -> bool {
    lost.iter().any(|at| {
        at.strip_prefix("server.listeners[")
            .and_then(|rest| rest.split_once(']'))
            .is_some_and(|(_, field)| field.is_empty() || field == ".role")
    })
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

/// Everything to tell of a bootstrap file that the start refuses: its faults, and what of the file and of the folders
/// can still be checked.
async fn refused_findings(
    text: &str,
    error: ConfigError,
    arguments: &Arguments,
    overrides: &Overrides,
    telemetry: &Variables,
) -> Answer {
    let file = arguments.bootstrap.display().to_string();
    let (faults, checked) = bootstrap_faults(text, error, overrides).await;
    let mut found: Vec<Finding> = faults
        .into_iter()
        .map(|fault| finding(Severity::Problem, &file, fault))
        .collect();
    let Some(part) = &checked.part else {
        // no connection is listed, so the file cannot say where a refused name ends
        let twice = repeats_a_name(&arguments.connection_folders);
        if twice {
            found.push(finding(Severity::Problem, &file, TWICE.to_owned()));
        }
        return Answer {
            findings: found,
            wrong_arguments: twice,
        };
    };
    let mut beside = warnings(&file, part, &checked.lost, telemetry).await;
    // what is not checked names the entry of the file, not the one of what is left of a list
    for told in &mut beside {
        if told.text.starts_with("not checked: ") {
            told.text = checked.written(&told.text);
        }
    }
    // a key that is refused is not told as ignored too
    beside.retain(|told| !refused_and_ignored(told, &found));
    found.extend(beside);
    found.extend(default_admin_key(&file, part));
    let folder_given = arguments.folder.is_some() || !arguments.connection_folders.is_empty();
    let (part, skipped, keyed) = readable(&checked, part);
    for text in unchecked(&checked.lost, skipped, folder_given) {
        found.push(finding(Severity::Warning, &file, text));
    }
    for place in keyed {
        let text = format!("not checked: {place}: it has a key, so no files are read for it");
        found.push(finding(Severity::Warning, &file, text));
    }
    // the files of the folders are judged by what reads of the bootstrap file
    match folders(&part, arguments, &checked.lost, Some(&checked)) {
        Ok(folders) if folders.is_empty() => {}
        Ok(folders) => {
            for told in folder_findings(&file, &part, &folders, checked.told_names()).await {
                if !found.contains(&told) {
                    found.push(told);
                }
            }
        }
        Err((severity, text)) => found.push(finding(severity, &file, text)),
    }
    Answer {
        findings: found,
        wrong_arguments: given_folders(arguments, Some(&checked)).is_err(),
    }
}

/// Is the settings of the connection `name` not read, for a fault of its own?
fn unread_connection(lost: &[String], name: &str) -> bool {
    let path = format!("connections.{name}");
    lost.iter().any(|at| at == "connections" || *at == path)
}

/// Is `connections`, or an entry of it, not read? A value that is lost below an entry that reads is none.
fn unread_entry(lost: &[String], bootstrap: &Bootstrap) -> bool {
    let field_of_one_that_reads = |entry: &str| {
        bootstrap.connections.keys().any(|name| {
            entry
                .strip_prefix(name.as_str())
                .is_some_and(|rest| rest.starts_with('.'))
        })
    };
    lost.iter().any(|at| {
        at == "connections"
            || at
                .strip_prefix("connections.")
                .is_some_and(|entry| !field_of_one_that_reads(entry))
    })
}

/// What of a refused bootstrap file files can be read by: the sources on a declared connection, with a usable prefix;
/// the places of those whose connection is not read, and of the set sources with a `key`.
fn readable(checked: &Checked, part: &Bootstrap) -> (Bootstrap, Vec<String>, Vec<String>) {
    let mut part = part.clone();
    // a `flags` block without its sources serves nothing to read
    if checked.lost.iter().any(|at| at == "flags.sources") {
        part.flags = None;
    }
    let mut skipped = Vec::new();
    // the start refuses a `key` here, so the wiring never has one: without its prefix such a source would name the
    // whole connection
    let mut keyed = Vec::new();
    let mut usable = |list: &str, at: usize, connection: &str, prefix: Option<&str>| {
        let place = checked.written(&format!("{list}[{at}]"));
        let unread = checked.lost.iter().any(|lost| {
            ["key", "prefix"]
                .iter()
                .any(|field| *lost == format!("{place}.{field}"))
        });
        let clean = prefix.is_none_or(|prefix| !prefix.starts_with('/') && !prefix.contains(".."));
        if unread_connection(&checked.lost, connection) {
            skipped.push(place);
        }
        !unread && clean && part.connections.contains_key(connection)
    };
    if let Some(sets) = &mut part.flag_sets {
        let mut at = 0_usize;
        sets.sources.retain(|source| {
            let kept = usable(
                "flagSets.sources",
                at,
                &source.connection,
                source.prefix.as_deref(),
            );
            let key = source.key.as_deref().is_some_and(|key| !key.is_empty());
            if key {
                keyed.push(checked.written(&format!("flagSets.sources[{at}]")));
            }
            at = at.saturating_add(1);
            kept && !key
        });
    }
    if let Some(flags) = &mut part.flags {
        for (list, entries) in [
            ("flags.sources", &mut flags.sources),
            ("flags.segments", &mut flags.segments),
        ] {
            let mut at = 0_usize;
            entries.retain(|entry: &FlagEntry| {
                let kept = usable(list, at, &entry.connection, entry.prefix.as_deref());
                at = at.saturating_add(1);
                kept
            });
        }
    }
    (part, skipped, keyed)
}

/// A line for each connection that is not read, and with a folder for each source that names one.
fn unchecked(lost: &[String], skipped: Vec<String>, folder_given: bool) -> Vec<String> {
    let connections = lost.iter().filter(|path| {
        *path == "connections"
            || path
                .strip_prefix("connections.")
                .is_some_and(|name| !name.contains('.'))
    });
    let mut found: Vec<String> = connections
        .map(|path| {
            format!(
                "not checked: {path}: it is not read, so nothing that goes through it is checked"
            )
        })
        .collect();
    if folder_given {
        found.extend(skipped.into_iter().map(|place| {
            format!("not checked: {place}: the files it names are not read, for its connection is not read")
        }));
    }
    found
}

/// Every fault of a bootstrap file the start refuses: each value that does not decode, then, of what does, each broken
/// rule of the file and of the wiring.
async fn bootstrap_faults(
    text: &str,
    error: ConfigError,
    overrides: &Overrides,
) -> (Vec<String>, Checked) {
    let checked = Bootstrap::check_rules(text, overrides);
    let mut faults: Vec<String> = checked
        .faults
        .iter()
        .map(|fault| format!("bootstrap file: {fault}"))
        .collect();
    // a refusal that is no rule of what decodes, such as of a block read key by key, is told as the start tells it
    if faults.is_empty() && checked.rules.is_empty() {
        faults.extend(lines_told(text, &RunError::from(error).report()));
    }
    let report = checked.rules.join("\n");
    let located = lines_told(text, &report)
        .into_iter()
        .filter(|fault| !fault.is_empty())
        .enumerate()
        // as the start writes the first
        .map(|(at, fault)| {
            if at == 0 {
                format!("bootstrap file: {fault}")
            } else {
                fault
            }
        });
    faults.extend(located);
    if let Some(part) = &checked.part {
        let wired = wire::offline_faults(part).await;
        let wired: Vec<String> = wired
            .into_iter()
            .filter(|fault| !repeats(fault, &faults, &checked.lost))
            .filter(|fault| !on_unread_connection(fault, part, &checked.lost))
            .flat_map(|fault| {
                let report = checked.written(&RunError::from(fault).report());
                lines_told(text, &report)
            })
            .collect();
        for line in wired {
            if !faults.contains(&line) {
                faults.push(line);
            }
        }
    }
    (faults, checked)
}

/// Is `fault` of an exporter whose connection the file declares and whose settings are not read?
fn on_unread_connection(fault: &wire::WireError, part: &Bootstrap, lost: &[String]) -> bool {
    let wire::WireError::Exporter(name, _) = fault else {
        return false;
    };
    let exporter = part.exporters.get(name);
    let connection = exporter.and_then(|one| one.connection.as_deref());
    connection.is_some_and(|connection| unread_connection(lost, connection))
}

/// Is a refusal of the wiring already told by a rule of the file, or of a value that does not decode? Only the field it
/// is about counts: another fault of the same connection is no reason to leave it out. A refused name stands in
/// `fault`, `told` and `lost` alike as it may be told.
fn repeats(fault: &wire::WireError, told: &[String], lost: &[String]) -> bool {
    let named = |place: String| told.iter().any(|line| line.contains(&place));
    let of = |name: &str, field: &str| {
        let path = format!("connections.{name}.{field}");
        lost.iter().any(|at| at.starts_with(&path)) || named(path)
    };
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
            let path = format!("exporters.{name}.{field}");
            lost.iter().any(|at| at.starts_with(&path)) || named(path)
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

/// The folder each `--connection-folder` gives, by its connection. An argument that is wrong whatever the file
/// declares is told by what is wrong with it.
fn given_folders(
    arguments: &Arguments,
    checked: Option<&Checked>,
) -> Result<BTreeMap<String, PathBuf>, String> {
    let mut given = BTreeMap::new();
    for (at, argument) in arguments.connection_folders.iter().enumerate() {
        let Some((name, folder)) = resolved(argument, checked) else {
            continue;
        };
        if folder.as_os_str().is_empty() {
            return Err(format!("{}: expected NAME=FOLDER", folder_argument(at)));
        }
        if given.insert(name, folder).is_some() {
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
    lost: &[String],
    checked: Option<&Checked>,
) -> Result<BTreeMap<String, PathBuf>, (Severity, String)> {
    let flag_connections: Vec<&String> = bootstrap
        .connections
        .iter()
        .filter(|(_, connection)| connection.serves().is_some_and(|serves| serves.flags))
        .map(|(name, _)| name)
        .collect();
    if let Some(folder) = &arguments.folder {
        // a connection that does not read is missing here, so the one that is left is not known to be the only one
        if unread_entry(lost, bootstrap) {
            return Err((
                Severity::Warning,
                "not checked: the files of the folder: not every entry of connections is read; give each flag \
                 connection its folder with --connection-folder NAME=FOLDER"
                    .to_owned(),
            ));
        }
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
    let mut given = given_folders(arguments, checked).map_err(|text| (Severity::Problem, text))?;
    // a folder of a connection that is declared and not read is told with the connection
    given.retain(|name, _| !unread_connection(lost, name));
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
        resolved(argument, checked).is_some_and(|(name, _)| {
            given.contains_key(&name) && !flag_connections.contains(&&name)
        })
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
    told: BTreeMap<String, String>,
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
    // the refused names as told: one of an entry that does not decode is in no list of `bootstrap`
    let refused: Vec<String> = told
        .values()
        .filter(|name| name.starts_with(UNTOLD))
        .map(|name| format!("connection {name:?}"))
        .collect();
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
    .with_told_connections(told)
    .with_declared_connections(
        // those that are not read are declared all the same
        bootstrap
            .connections
            .keys()
            .map(String::as_str)
            .chain(bootstrap.declared_names())
            .map(str::to_owned),
    );
    let mut found = loader.check().await;
    // a connection of the bootstrap file that holds no files is told by its line there, in a line of a set file too
    for finding in &mut found {
        let names_one = refused.iter().any(|name| finding.text.contains(name));
        // a line with such a path is given the file with the others
        if names_one && finding.file != file && !through(finding) {
            name_the_file(finding, file);
        }
    }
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
