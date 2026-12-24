//! SIGHUP: the bootstrap file is read again (semaphore `relay.reload`, `Core.Reload`).
//!
//! semaphore applies `flagSets.sources`, the `flags` block and `auth.adminKeys` in place. This relay has no admin API;
//! the places are handed to the lanes of the poll loop, everything else that differs waits for a restart.

use semaffore_core::secret::Lookup;
use std::path::Path;

use semaffore_config::{Bootstrap, ConfigError, FlagSets, IgnoredKey, Overrides};
use semaffore_core::loader::ReloadedPlaces;

use crate::app::RunError;
use crate::wire::{bootstrap_reads_flags_from, places};

/// What a file that could be read and checked changes.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum Outcome {
    /// Nothing differs from what runs.
    Unchanged,
    /// These settings differ and take effect at a restart only (names, never values), sorted.
    NeedsRestart(Vec<&'static str>),
}

/// A file read again.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Reread {
    /// What it changes.
    pub outcome: Outcome,
    /// The flag set sources and the `flags` block of the file; they are applied in place.
    pub places: ReloadedPlaces,
    /// The keys of it that this relay ignores.
    pub ignored: Vec<IgnoredKey>,
    /// The admin keys of the file that was read.
    pub admin_keys: Vec<semaffore_config::ApiKey>,
}

/// Read the file again with the same variables as the start, and check it against what runs.
///
/// ```no_run
/// use semaffore::reload::{Outcome, read_again};
/// use semaffore_config::{Bootstrap, Overrides};
///
/// # async fn check(running: &Bootstrap) {
/// let outcome = read_again(std::path::Path::new("bootstrap.yaml"), &Overrides::default(), running, &|_| None).await;
/// if let Ok(Outcome::NeedsRestart(settings)) = outcome.map(|read| read.outcome) {
///     assert!(!settings.is_empty());
/// }
/// # }
/// ```
///
/// # Errors
/// [`RunError`] when the file cannot be read, does not load, or names a connection that does not run: the relay keeps
/// its settings.
pub async fn read_again(
    config: &Path,
    overrides: &Overrides,
    running: &Bootstrap,
    var: &Lookup,
) -> Result<Reread, RunError> {
    let text = tokio::fs::read_to_string(config).await?;
    // the parse is CPU bound: off the runtime, so requests are served while it runs
    let overrides = overrides.clone();
    let parse =
        tokio::task::spawn_blocking(move || Bootstrap::from_yaml_with(&text, &overrides)).await;
    let next = match parse {
        Ok(next) => next?,
        Err(error) => match error.try_into_panic() {
            Ok(panic) => std::panic::resume_unwind(panic),
            // cancelled: only a runtime that shuts down does that, and it drops the caller too
            Err(_) => std::future::pending().await,
        },
    };
    for name in connections_named(&next) {
        // no source was built at the start for a kind that serves no flags, nor for a type with no adapter
        let reason = match running.connections.get(name) {
            None => "unknown connection: a reload cannot add a connection",
            Some(running)
                if running.serves().is_none_or(|serves| !serves.flags)
                    && bootstrap_reads_flags_from(&next, name) =>
            {
                "a connection that runs without a flag source"
            }
            Some(_) => continue,
        };
        return Err(RunError::Config(ConfigError::Invalid {
            path: naming_setting(&next, name).to_owned(),
            reason: reason.to_owned(),
        }));
    }
    let pending = pending_restart(running, &next);
    let outcome = if pending.is_empty() {
        Outcome::Unchanged
    } else {
        Outcome::NeedsRestart(pending)
    };
    Ok(Reread {
        places: places(&next),
        admin_keys: crate::wire::admin_keys(&next, var).await?,
        outcome,
        ignored: next.ignored,
    })
}

/// The setting of `next` that names the connection `name`, one of [`connections_named`].
fn naming_setting(next: &Bootstrap, name: &str) -> &'static str {
    let mut flag_sets = next.flag_sets.iter().flat_map(|f| &f.sources);
    let mut sources = next.flags.iter().flat_map(|f| &f.sources);
    if flag_sets.any(|source| source.connection == name) {
        "flagSets.sources"
    } else if sources.any(|entry| entry.connection == name) {
        "flags.sources"
    } else {
        "flags.segments"
    }
}

/// The settings of `next` that differ from the ones the process started with (semaphore `pendingRestart`), sorted.
fn pending_restart(base: &Bootstrap, next: &Bootstrap) -> Vec<&'static str> {
    let (b, n) = (&base.server, &next.server);
    // semaphore compares a flag set setting only when both files have the section
    let both = |get: fn(&FlagSets, &FlagSets) -> bool| match (&base.flag_sets, &next.flag_sets) {
        (Some(x), Some(y)) => get(x, y),
        _ => false,
    };
    let on = |value: Option<bool>| value.unwrap_or(true);
    let rows: [(&'static str, bool); 25] = [
        ("version", base.version != next.version),
        ("server.listeners", b.listeners != n.listeners),
        (
            "server.unixSocketPath",
            b.unix_socket_path != n.unix_socket_path,
        ),
        (
            "server.unixSocketMode",
            b.unix_socket_mode != n.unix_socket_mode,
        ),
        ("server.shutdown", b.shutdown != n.shutdown),
        ("server.ops", b.ops != n.ops),
        ("server.evaluation", b.evaluation != n.evaluation),
        ("server.hideBanner", b.hide_banner != n.hide_banner),
        (
            "server.versionHeader",
            on(b.version_header) != on(n.version_header),
        ),
        (
            "server.allowContextDateTime",
            on(b.allow_context_date_time) != on(n.allow_context_date_time),
        ),
        ("server.configSync", b.config_sync != n.config_sync),
        ("server.streams", !b.streams.same_settings(&n.streams)),
        (
            "server.ofrepEventStream",
            b.ofrep_event_stream != n.ofrep_event_stream,
        ),
        (
            "server.inProcessEvaluation",
            b.in_process_evaluation != n.in_process_evaluation,
        ),
        ("server.collector", b.collector != n.collector),
        ("connections", base.connections != next.connections),
        (
            "cacheDir",
            base.cache_dir.clone().unwrap_or_default()
                != next.cache_dir.clone().unwrap_or_default(),
        ),
        ("startTimeout", base.start_timeout != next.start_timeout),
        (
            "flagSets.pollInterval",
            both(|x, y| x.poll_interval != y.poll_interval),
        ),
        ("flagSets.jitter", both(|x, y| x.jitter != y.jitter)),
        (
            "flagSets.maxObjects",
            both(|x, y| x.max_objects != y.max_objects),
        ),
        ("exporters", base.exporters != next.exporters),
        ("observability", base.observability != next.observability),
        ("evaluation", base.evaluation != next.evaluation),
        ("segments", base.segments != next.segments),
    ];
    let mut out: Vec<&'static str> = rows
        .into_iter()
        .filter_map(|(name, changed)| changed.then_some(name))
        .collect();
    out.sort_unstable();
    out
}

fn connections_named(boot: &Bootstrap) -> Vec<&str> {
    let mut names: Vec<&str> = boot
        .flag_sets
        .iter()
        .flat_map(|f| f.sources.iter())
        .map(|s| s.connection.as_str())
        .collect();
    names.extend(
        boot.flags
            .iter()
            .flat_map(|f| f.sources.iter().chain(f.segments.iter()))
            .map(|s| s.connection.as_str()),
    );
    names
}
