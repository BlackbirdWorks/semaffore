//! SIGHUP: the bootstrap file is read again (semaphore `relay.reload`, `Core.Reload`).
//!
//! semaphore applies `flagSets.sources`, the `flags` block and `auth.adminKeys` in place. This relay has no admin API;
//! the places are handed to the lanes of the poll loop, everything else that differs waits for a restart.

use semaffore_core::Lookup;
use std::path::Path;
use std::sync::Arc;

use jiff::Timestamp;
use semaffore_config::{Bootstrap, ConfigError, FlagSets, IgnoredKey, Overrides};
use semaffore_core::{Registry, ReloadedPlaces, Status, guarded, guarded_call};
use semaffore_eval::Clock;
use tokio::sync::watch;
use tokio::task::JoinSet;

use crate::{
    app::RunError,
    wire::{WireError, bootstrap_reads_flags_from, check_roots, offline_rules, places},
};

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

/// The file a reload reads, and what it is checked against.
pub struct ReloadFile {
    /// The bootstrap file.
    pub config: Arc<Path>,
    /// The variables of the start.
    pub overrides: Arc<Overrides>,
    /// What the process started with.
    pub running: Arc<Bootstrap>,
    /// Where the secrets of the file are looked up.
    pub var: Arc<Lookup>,
}

/// What a reload changes.
pub struct ReloadTarget {
    /// The places the lanes follow.
    pub sources: watch::Sender<ReloadedPlaces>,
    /// Holds the admin keys.
    pub registry: Arc<Registry>,
    /// Counts the reloads and names what waits for a restart.
    pub status: Arc<Status>,
    /// The time of a counted reload.
    pub clock: Arc<dyn Clock + Send + Sync>,
}

/// One SIGHUP after the other.
pub struct Reloader {
    file: ReloadFile,
    target: ReloadTarget,
    told: Vec<&'static str>,
    told_ignored: Vec<IgnoredKey>,
}

impl Reloader {
    /// A reloader of `file` that changes `target`.
    ///
    /// ```no_run
    /// use std::path::Path;
    /// use std::sync::Arc;
    ///
    /// use semaffore::app::WallClock;
    /// use semaffore::reload::{ReloadFile, ReloadTarget, Reloader};
    /// use semaffore_config::{Bootstrap, Overrides};
    /// use semaffore_core::ReloadedPlaces;
    /// use semaffore_core::{Registry, Status};
    /// use tokio::sync::watch;
    ///
    /// # async fn run(running: Bootstrap, started: ReloadedPlaces) {
    /// let (sources, _places) = watch::channel(started);
    /// let mut reloader = Reloader::new(
    ///     ReloadFile {
    ///         config: Arc::from(Path::new("bootstrap.yaml")),
    ///         overrides: Arc::new(Overrides::default()),
    ///         running: Arc::new(running),
    ///         var: Arc::new(|_: &str| None),
    ///     },
    ///     ReloadTarget {
    ///         sources,
    ///         registry: Arc::new(Registry::new()),
    ///         status: Arc::new(Status::new()),
    ///         clock: Arc::new(WallClock),
    ///     },
    /// );
    /// reloader.reload().await;
    /// # }
    /// ```
    #[must_use]
    pub fn new(file: ReloadFile, target: ReloadTarget) -> Self {
        // the start has logged these already
        let told_ignored = file.running.ignored.clone();
        Self {
            file,
            target,
            told: Vec::new(),
            told_ignored,
        }
    }

    /// Read the file again and apply it. A refusal or a panic is logged and the relay keeps its settings.
    pub async fn reload(&mut self) {
        if guarded("reload", self.read_and_apply()).await.is_none() {
            let target = &self.target;
            // the rejection is counted also when the clock is what fails
            let now =
                guarded_call("reload", || target.clock.now()).unwrap_or(Timestamp::UNIX_EPOCH);
            target.status.count_rejected_reload(now);
        }
    }

    async fn read_and_apply(&mut self) {
        // the read runs as a task of its own; the set owns it, so dropping this future aborts it
        let mut job = JoinSet::new();
        job.spawn({
            let (config, overrides, running, var) = (
                Arc::clone(&self.file.config),
                Arc::clone(&self.file.overrides),
                Arc::clone(&self.file.running),
                Arc::clone(&self.file.var),
            );
            async move { read_again(&config, &overrides, &running, var.as_ref()).await }
        });
        let read = match job.join_next().await {
            Some(Ok(read)) => read,
            Some(Err(ended)) if ended.is_panic() => std::panic::resume_unwind(ended.into_panic()),
            // cancelled: only a runtime that shuts down does that
            Some(Err(_)) | None => return,
        };
        self.apply(read);
    }

    fn apply(&mut self, read: Result<Reread, RunError>) {
        // read before anything changes: a panic of the clock leaves the reload refused whole
        let now = self.target.clock.now();
        let status = &self.target.status;
        match read {
            Ok(read) => {
                // the two swaps come first and nothing that can fail is between them: the settings change together
                self.target.registry.set_admin_keys(read.admin_keys);
                // the lanes follow the places; a file that leaves them as they are wakes nobody
                let applied = self.target.sources.send_if_modified(|running| {
                    let changed = *running != read.places;
                    *running = read.places;
                    changed
                });
                // the reload is applied from here on: a panic in telling of it does not make it a rejected one
                let _ = guarded_call("reload", || {
                    if read.ignored != self.told_ignored {
                        crate::unapplied::warn(&read.ignored);
                        self.told_ignored = read.ignored;
                    }
                    if applied {
                        tracing::info!("reload: the flag sources changed and are applied");
                    } else {
                        // semaphore: a round of the same input is stored as ignored
                        status.count_ignored_reload(now);
                    }
                    match read.outcome {
                        Outcome::Unchanged => {
                            status.set_pending_restart(Vec::new());
                            self.told.clear();
                            tracing::info!(
                                "reload: the bootstrap file was read again, nothing that needs a restart changed"
                            );
                        }
                        Outcome::NeedsRestart(settings) => {
                            status.set_pending_restart(settings.clone());
                            // once for each change of the list, as semaphore does
                            if settings != self.told {
                                tracing::warn!(
                                    settings = %settings.join(","),
                                    "bootstrap settings changed that need a restart; the relay keeps running with the ones it started with"
                                );
                                self.told = settings;
                            }
                        }
                    }
                });
            }
            Err(error) => {
                // semaphore rejects the round of a file whose admin keys cannot be read, and counts it
                if matches!(error, RunError::Wire(WireError::AdminKey(_))) {
                    status.count_rejected_reload(now);
                }
                // counted already: a panic of the line does not count it again
                let _ = guarded_call("reload", || {
                    tracing::error!(
                        error = %error.report(),
                        "the reload of the bootstrap file was refused, the relay keeps its settings"
                    );
                });
            }
        }
    }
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
/// [`RunError`] when the file cannot be read, does not load, names a connection that does not run, or breaks a rule of
/// [`offline_rules`], or has a `file` connection whose folder is not there ([`check_roots`]): the relay keeps its
/// settings.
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
    // the rest of what the start refuses in a file, so that what a reload takes starts again
    offline_rules(&next).await?;
    check_roots(&next).await?;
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
        (
            "server.streams",
            !b.streams.same_settings(&n.streams)
                || base.written.allowed_origins != next.written.allowed_origins,
        ),
        (
            "server.ofrepEventStream",
            b.ofrep_event_stream != n.ofrep_event_stream
                || base.written.base_url != next.written.base_url,
        ),
        (
            "server.inProcessEvaluation",
            b.in_process_evaluation != n.in_process_evaluation,
        ),
        ("server.collector", b.collector != n.collector),
        (
            "connections",
            base.written.connections != next.written.connections,
        ),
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
