//! The start-up check of a connection: what it came to, how often it is tried and what is told of it.

use std::ops::ControlFlow;
use std::sync::Arc;
use std::time::Duration;

use futures_util::StreamExt;
use futures_util::stream::FuturesUnordered;
use tokio::sync::watch;

use super::Waiter;
use crate::{source::BoxFuture, state::Status};

/// Why a TLS handshake failed, as far as the TLS library says. It holds nothing of the certificate.
///
/// ```
/// use semaffore_core::{Class, TlsFault};
///
/// let class = Class::Tls(TlsFault::CaAsServer);
/// assert_eq!(class.word(), "tls");
/// assert!(class.cause().ends_with("basicConstraints=critical,CA:FALSE"));
/// ```
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum TlsFault {
    /// No trusted authority signed the server certificate.
    UnknownIssuer,
    /// The certificate does not name the host that was dialled.
    NameMismatch,
    /// The certificate is expired or not valid yet.
    Expired,
    /// The server certificate carries the CA mark (`basicConstraints` `CA:TRUE`). The TLS library of the relay
    /// refuses it, whether the certificate is self-signed or signed by a CA.
    CaAsServer,
    /// Any other failed handshake.
    Other,
}

impl TlsFault {
    const fn cause(self) -> &'static str {
        match self {
            Self::UnknownIssuer => {
                "the TLS handshake failed: unknown issuer: give the CA that signed the server certificate in tls.caBundleFile"
            }
            Self::NameMismatch => {
                "the TLS handshake failed: name mismatch: the server certificate does not name the host of the address"
            }
            Self::Expired => {
                "the TLS handshake failed: the server certificate is expired or not valid yet: renew it and check the clock of the relay"
            }
            Self::CaAsServer => {
                "the TLS handshake failed: the server certificate is marked as a CA, which is refused for a server certificate, whether self-signed or signed by a CA: make it with basicConstraints=critical,CA:FALSE"
            }
            Self::Other => {
                "the TLS handshake failed: check tls.enable, the CA bundle and the server name"
            }
        }
    }
}

/// The class of a failed start-up check (semaphore `connectcheck.Class`).
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Class {
    /// Nothing listens at the address.
    Refused,
    /// No answer within the bound.
    Timeout,
    /// The name does not resolve.
    Dns,
    /// The TLS handshake failed, for the reason inside.
    Tls(TlsFault),
    /// The credentials were refused.
    Auth,
    /// The identity may not run a command of the check.
    Permission,
    /// What the check asks for does not exist: a bucket, or one of another region.
    NotFound,
    /// The check was not sent: the store asked for a wait that ends at this time.
    Waiting(jiff::Timestamp),
    /// Any other failure.
    Other,
    /// No segment uses the connection (yet): the check waits for a use, and ends as passed when its bound ends
    /// (`ErrNotUsed`: the result is skipped).
    NotUsed,
}

impl Class {
    /// The text that tells what to check (`connectcheck.Cause`); it holds no value of the connection.
    #[must_use]
    pub const fn cause(self) -> &'static str {
        match self {
            Self::Refused => {
                "nothing listens at the address: check the host, the port and the firewall"
            }
            Self::Timeout => {
                "no answer within the bound: check the route to the address, the firewall and the connect timeout"
            }
            Self::Dns => "the name does not resolve: check the host name and the DNS of the relay",
            Self::Tls(fault) => fault.cause(),
            Self::Auth => "the credentials were refused: check the user, the password or the key",
            Self::Permission => "the identity may not run the check: check the ACL or the policy",
            Self::NotFound => {
                "the bucket, table or database does not exist: check its name and the region"
            }
            Self::Waiting(_) => {
                "the service asked for a wait: the check was not sent, nothing is asked before the time it names"
            }
            Self::Other => "the check failed",
            Self::NotUsed => "nothing uses the connection",
        }
    }

    /// The word of the class in a log line (`error=`).
    #[must_use]
    pub const fn word(self) -> &'static str {
        match self {
            Self::Refused => "refused",
            Self::Timeout => "timeout",
            Self::Dns => "dns",
            Self::Tls(_) => "tls",
            Self::Auth => "auth",
            Self::Permission => "permission",
            Self::NotFound => "not_found",
            Self::Waiting(_) => "waiting",
            Self::Other => "other",
            Self::NotUsed => "not_used",
        }
    }

    /// `connectcheck.WaitCures`: the classes of a store that is not routeable yet (the rule of `startup: skip`).
    #[must_use]
    pub const fn cured_by_waiting(self) -> bool {
        matches!(
            self,
            Self::Refused | Self::Dns | Self::Timeout | Self::NotUsed
        )
    }

    /// `connectcheck.WaitCuresGated`: every class but a refused login, a failed TLS verification and a refused
    /// command (the rule of `startup: wait`).
    #[must_use]
    pub const fn cured_by_waiting_gated(self) -> bool {
        !matches!(self, Self::Auth | Self::Tls(_) | Self::Permission)
    }
}

/// The outcome of one try of the start-up check of a connection (semaphore `connectcheck`).
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Check {
    /// The store answers and the user may run what the lookups need.
    Passed,
    /// The try failed with a class; the second text names the command or the setting when there is one (never a value
    /// of the connection).
    Failed(Class, &'static str),
}

/// The pause before a new try of a check that failed with a class that waiting can cure (`DefaultRetryEvery`).
pub const CHECK_RETRY_EVERY: Duration = Duration::from_millis(250);

/// The longest a check of a connection that does not wait takes (`DefaultBound`).
pub const CHECK_BOUND: Duration = Duration::from_secs(5);

/// A connection with a start-up check (`startup: wait` holds the start for it, `startup: skip` only reports it).
pub trait Awaited: Send + Sync {
    /// One try of the check: the store is asked once, bounded by its own timeouts.
    fn check(&self) -> BoxFuture<'_, Check>;

    /// Dials and logs in, with no command of a segment: the check of a connection that only something else than
    /// segments uses (an exporter).
    ///
    /// # Examples
    ///
    /// ```
    /// use semaffore_core::{Awaited, BoxFuture, Check, Target};
    ///
    /// /// A store that only answers its check.
    /// struct Up;
    ///
    /// impl Awaited for Up {
    ///     fn check(&self) -> BoxFuture<'_, Check> {
    ///         Box::pin(async { Check::Passed })
    ///     }
    ///
    ///     fn target(&self) -> Target {
    ///         Target { kind: "valkey", endpoint: String::new(), dial_bound: std::time::Duration::ZERO }
    ///     }
    /// }
    ///
    /// # tokio::runtime::Builder::new_current_thread().build().unwrap().block_on(async {
    /// assert_eq!(Up.check_dial().await, Check::Passed);
    /// # });
    /// ```
    fn check_dial(&self) -> BoxFuture<'_, Check> {
        self.check()
    }

    /// Resolves once something uses the connection: a check beside the start asks it nothing before.
    ///
    /// # Examples
    ///
    /// ```
    /// use semaffore_core::{Awaited, BoxFuture, Check, Target};
    ///
    /// /// A store that only answers its check.
    /// struct Up;
    ///
    /// impl Awaited for Up {
    ///     fn check(&self) -> BoxFuture<'_, Check> {
    ///         Box::pin(async { Check::Passed })
    ///     }
    ///
    ///     fn target(&self) -> Target {
    ///         Target { kind: "valkey", endpoint: String::new(), dial_bound: std::time::Duration::ZERO }
    ///     }
    /// }
    ///
    /// # tokio::runtime::Builder::new_current_thread().build().unwrap().block_on(async {
    /// // by default a connection counts as used at once
    /// Up.used().await;
    /// # });
    /// ```
    fn used(&self) -> BoxFuture<'_, ()> {
        Box::pin(async {})
    }

    /// Resolves once segments use the connection, where [`Awaited::used`] also resolves for another user of it (an
    /// exporter).
    ///
    /// # Examples
    ///
    /// ```
    /// use semaffore_core::{Awaited, BoxFuture, Check, Target};
    ///
    /// /// A store that only answers its check.
    /// struct Up;
    ///
    /// impl Awaited for Up {
    ///     fn check(&self) -> BoxFuture<'_, Check> {
    ///         Box::pin(async { Check::Passed })
    ///     }
    ///
    ///     fn target(&self) -> Target {
    ///         Target { kind: "valkey", endpoint: String::new(), dial_bound: std::time::Duration::ZERO }
    ///     }
    /// }
    ///
    /// # tokio::runtime::Builder::new_current_thread().build().unwrap().block_on(async {
    /// // by default as `used`
    /// Up.used_by_segments().await;
    /// # });
    /// ```
    fn used_by_segments(&self) -> BoxFuture<'_, ()> {
        self.used()
    }

    /// What the connection is, for the text of a failed start (`connectcheck.Target`).
    fn target(&self) -> Target;

    /// Ends the tasks the connection owns and waits for them; the shutdown calls it once, within its bound.
    fn close(&self) -> BoxFuture<'_, ()> {
        Box::pin(async {})
    }
}

/// What a connection is (semaphore `connectcheck.Target`).
///
/// The kind, the addresses as the bootstrap file gives them (never a credential), and how long a dial may take (the dial
/// bound that `Bound` adds the default to).
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Target {
    /// The kind of the connection (`valkey`).
    pub kind: &'static str,
    /// The addresses, joined by a comma (`connectcheck.Join`).
    pub endpoint: String,
    /// The connect timeout of the connection (`dialBound`).
    pub dial_bound: Duration,
}

/// How a check ended (`connectcheck.retry` and `await`).
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct Verdict {
    /// What ended it: `Passed`, or the failure (when the bound ended it, the last failure; a bound with no class
    /// reads as a timeout).
    pub check: Check,
    /// The tries that started.
    pub attempts: u32,
    /// The bound ended it and nothing uses the connection (`connectcheck`: the check is skipped, not passed).
    pub skipped: bool,
}

/// Tries the check until it passes, fails for good, or `bound` ends.
///
/// Fails for good: a class that waiting does not cure (`gated` picks the rule). The bound is on `waiter`'s timer, the
/// tries are `CHECK_RETRY_EVERY` apart. Port of `connectcheck.retry` with `await`: the last failure tells more than
/// the bound (a refused address stays refused).
pub async fn run_bounded(
    store: &dyn Awaited,
    bound: Duration,
    gated: bool,
    waiter: &dyn Waiter,
) -> Verdict {
    let last = std::sync::Mutex::new(None::<(Class, &'static str)>);
    let tries = std::sync::atomic::AtomicU32::new(0);
    let retry = async {
        loop {
            tries.fetch_add(1, std::sync::atomic::Ordering::Relaxed);
            // this runs in the poller task: a panic that left it would stop flag loading
            let Some(check) = crate::guard::guarded("connection check", store.check()).await else {
                waiter.wait(CHECK_RETRY_EVERY).await;
                continue;
            };
            match check {
                Check::Passed => return Check::Passed,
                Check::Failed(class, detail) => {
                    let cures = if gated {
                        class.cured_by_waiting_gated()
                    } else {
                        class.cured_by_waiting()
                    };
                    if !cures {
                        return Check::Failed(class, detail);
                    }
                    *last
                        .lock()
                        .unwrap_or_else(std::sync::PoisonError::into_inner) = Some((class, detail));
                }
            }
            waiter.wait(CHECK_RETRY_EVERY).await;
        }
    };
    let mut skipped = false;
    let check = tokio::select! {
        done = retry => done,
        () = waiter.wait(bound) => match *last.lock().unwrap_or_else(std::sync::PoisonError::into_inner) {
            Some((Class::NotUsed, _)) => {
                skipped = true;
                Check::Passed
            }
            Some((class, detail)) => Check::Failed(class, detail),
            None => Check::Failed(Class::Timeout, ""),
        },
    };
    Verdict {
        check,
        attempts: tries.load(std::sync::atomic::Ordering::Relaxed).max(1),
        skipped,
    }
}

/// Why the start failed: a connection that the start waits for did not pass (`connectcheck.Gate.Record`).
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct StartFailed {
    /// The name of the connection.
    pub name: String,
    /// What the connection is.
    pub target: Target,
    /// How the last try failed (a bound with no failure is a timeout).
    pub class: Class,
}

impl StartFailed {
    /// The error of the start, as `Gate.Record` words it: `connection "x" (kind at endpoint) did not connect,
    /// error=<class>: the start-up check did not pass: <cause>`.
    #[must_use]
    pub fn text(&self) -> String {
        format!(
            "connection {:?} ({} at {}) did not connect, error={}: the start-up check did not pass: {}",
            self.name,
            self.target.kind,
            self.target.endpoint,
            self.class.word(),
            self.class.cause(),
        )
    }
}

/// What the start waits for: the connections, how long for each, and the status whose probes say so meanwhile.
pub struct StartGate {
    /// The connections that say `startup: wait`, by name.
    pub waits: Vec<(String, Arc<dyn Awaited>)>,
    /// The longest wait for one connection (`startTimeout`).
    pub limit: Duration,
    /// The status that tells `waiting-for-connections`.
    pub status: Arc<Status>,
    /// The count of every checked connection (the ones that wait and the ones that do not).
    pub tally: Arc<CheckTally>,
}

fn target_of(waits: &[(String, Arc<dyn Awaited>)], name: &str) -> Target {
    waits.iter().find(|(waited, _)| waited == name).map_or_else(
        || Target {
            kind: "",
            endpoint: String::new(),
            dial_bound: Duration::ZERO,
        },
        |(_, store)| store.target(),
    )
}

/// Wait for every connection at the same time, each at most `limit` (`connectcheck.Run`).
///
/// The first one that fails ends the start at once (`Gate.Record`), the ones still waiting are dropped. A stop ends the
/// wait at once.
///
/// # Errors
/// [`StartFailed`] for the first connection that fails.
///
/// # Examples
///
/// ```
/// use std::time::Duration;
///
/// use semaffore_core::{CheckTally, TimerWaiter, wait_for_connections};
///
/// # tokio::runtime::Builder::new_current_thread().enable_all().build().unwrap().block_on(async {
/// let (_stop, stopped) = tokio::sync::watch::channel(false);
/// let tally = CheckTally::new(0);
/// let waited =
///     wait_for_connections(&[], Duration::from_secs(1), &TimerWaiter, stopped, &tally).await;
/// assert!(waited.is_ok());
/// # });
/// ```
pub async fn wait_for_connections(
    waits: &[(String, Arc<dyn Awaited>)],
    limit: Duration,
    waiter: &dyn Waiter,
    mut stop: watch::Receiver<bool>,
    tally: &CheckTally,
) -> Result<(), StartFailed> {
    let mut running = FuturesUnordered::new();
    for (name, store) in waits {
        running.push(async move {
            let began = tokio::time::Instant::now();
            let verdict = run_bounded(store.as_ref(), limit, true, waiter).await;
            (name, verdict, began.elapsed())
        });
    }
    while !running.is_empty() {
        if *stop.borrow() {
            return Ok(());
        }
        tokio::select! {
            ended = running.next() => {
                let Some((name, verdict, elapsed)) = ended else { break };
                let target = target_of(waits, name);
                tally.record(log_verdict(name, &target, &verdict, elapsed));
                if let Check::Failed(class, _) = verdict.check {
                    return Err(StartFailed {
                        name: name.clone(),
                        target,
                        class,
                    });
                }
            }
            _ = stop.changed() => return Ok(()),
        }
    }
    Ok(())
}

/// How a checked connection ended, for the count of `connections checked`.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum CheckOutcome {
    /// The check passed.
    Passed,
    /// The check failed.
    Failed,
    /// Nothing uses the connection.
    Skipped,
}

/// The count of the checked connections (`connectcheck.Run`): when the last one is recorded, ONE line tells how many
/// passed, failed and were skipped.
#[derive(Debug)]
pub struct CheckTally {
    total: u32,
    /// Passed, failed and skipped.
    counts: std::sync::Mutex<(u32, u32, u32)>,
}

impl CheckTally {
    /// A count for `total` connections.
    #[must_use]
    pub const fn new(total: u32) -> Self {
        Self {
            total,
            counts: std::sync::Mutex::new((0, 0, 0)),
        }
    }

    /// Record one connection; the last one logs `connections checked`.
    pub fn record(&self, outcome: CheckOutcome) {
        let (passed, failed, skipped) = {
            let mut counts = self
                .counts
                .lock()
                .unwrap_or_else(std::sync::PoisonError::into_inner);
            match outcome {
                CheckOutcome::Passed => counts.0 = counts.0.saturating_add(1),
                CheckOutcome::Failed => counts.1 = counts.1.saturating_add(1),
                CheckOutcome::Skipped => counts.2 = counts.2.saturating_add(1),
            }
            *counts
        };
        let done = passed.saturating_add(failed).saturating_add(skipped);
        if done == self.total {
            tracing::info!(passed, failed, skipped, "connections checked");
        }
    }
}

/// Tell how a check ended, as `connectcheck.conclude` does.
///
/// `connection check passed` (info) or `connection check failed` (warn) with the connection, kind, endpoint, attempts and duration, and for a failure the class and its cause
/// (for the class `other` the cause carries the detail); a connection nothing uses is told at debug.
fn log_verdict(name: &str, target: &Target, verdict: &Verdict, elapsed: Duration) -> CheckOutcome {
    let (kind, endpoint, attempts) = (target.kind, target.endpoint.as_str(), verdict.attempts);
    let duration = format!("{}ms", elapsed.as_millis());
    match verdict.check {
        Check::Passed if verdict.skipped => {
            tracing::debug!(connection = %name, kind = %kind, endpoint = %endpoint, attempts, "connection check skipped: nothing uses the connection");
            CheckOutcome::Skipped
        }
        Check::Passed => {
            tracing::info!(connection = %name, kind = %kind, endpoint = %endpoint, attempts, duration = %duration, "connection check passed");
            CheckOutcome::Passed
        }
        Check::Failed(class, detail) => {
            let cause = match class {
                Class::Other if !detail.is_empty() => format!("{} ({detail})", class.cause()),
                Class::Waiting(until) => format!("{} (no request before {until})", class.cause()),
                _ => class.cause().to_owned(),
            };
            tracing::warn!(connection = %name, kind = %kind, endpoint = %endpoint, attempts, duration = %duration, error = %class.word(), cause, "connection check failed");
            CheckOutcome::Failed
        }
    }
}

/// The dial of a connection as a check of its own.
struct DialOnly<'a>(&'a dyn Awaited);

impl Awaited for DialOnly<'_> {
    fn check(&self) -> BoxFuture<'_, Check> {
        self.0.check_dial()
    }

    fn target(&self) -> Target {
        self.0.target()
    }
}

/// The connection one start check looks at.
///
/// # Examples
///
/// ```
/// use std::time::Duration;
///
/// use semaffore_core::{Awaited, Check, Checked, CheckTally, Target, TimerWaiter, run_check};
/// use semaffore_core::BoxFuture;
/// use tokio::sync::watch;
///
/// struct Up;
///
/// impl Awaited for Up {
///     fn check(&self) -> BoxFuture<'_, Check> {
///         Box::pin(async { Check::Passed })
///     }
///
///     fn target(&self) -> Target {
///         Target {
///             kind: "valkey",
///             endpoint: "127.0.0.1:6379".to_owned(),
///             dial_bound: Duration::from_secs(5),
///         }
///     }
/// }
///
/// # tokio::runtime::Builder::new_current_thread().enable_all().build().unwrap().block_on(async {
/// let checked = Checked {
///     used_elsewhere: false,
///     name: "segments",
///     store: &Up,
///     bound: Duration::from_secs(5),
/// };
/// let (_stopper, stop) = watch::channel(false);
/// run_check(checked, &TimerWaiter, stop, &CheckTally::new(1)).await;
/// # });
/// ```
pub struct Checked<'a> {
    /// The name of the connection.
    pub name: &'a str,
    /// Its store.
    pub store: &'a dyn Awaited,
    /// The bound of the check.
    pub bound: Duration,
    /// Something else than segments uses it (an exporter): with no segment on it by the bound it is only dialled.
    pub used_elsewhere: bool,
}

/// A connection nothing used within the bound of its check: count it for the start, then wait for its use. `Break`
/// when a stop came first.
async fn wait_for_late_use(
    checked: &Checked<'_>,
    waiter: &dyn Waiter,
    stop: &mut watch::Receiver<bool>,
    (tally, began): (&CheckTally, tokio::time::Instant),
) -> ControlFlow<()> {
    let Checked {
        name,
        store,
        bound,
        used_elsewhere,
    } = *checked;
    // the count of the start does not wait for a use that may never come
    let later = if used_elsewhere {
        let dial = DialOnly(store);
        let verdict = tokio::select! {
            verdict = run_bounded(&dial, bound, false, waiter) => verdict,
            _ = stop.changed() => return ControlFlow::Break(()),
        };
        tally.record(log_verdict(
            name,
            &store.target(),
            &verdict,
            began.elapsed(),
        ));
        store.used_by_segments()
    } else {
        let skipped = Verdict {
            check: Check::Passed,
            attempts: 1,
            skipped: true,
        };
        tally.record(log_verdict(
            name,
            &store.target(),
            &skipped,
            began.elapsed(),
        ));
        store.used()
    };
    // a use that comes after the bound is still checked and told
    tokio::select! {
        () = later => ControlFlow::Continue(()),
        _ = stop.changed() => ControlFlow::Break(()),
    }
}

/// The check of a `startup: skip` connection: it never holds the start, it only reports.
///
/// Port of `connectcheck.Run` for a target that is not gated: one bounded check (`bound`, tries `CHECK_RETRY_EVERY`
/// apart, retried only for the classes that waiting cures), then ONE line: `connection check passed`, or
/// `connection check failed` with the class and what to check. Nothing is told later, a recovery too. A stop ends
/// the check with no line. The outcome is recorded in `tally` (the count of every connection of the start).
///
/// A connection that nothing uses within `bound` is recorded as skipped at once; an exporter's is instead dialled
/// ([`Awaited::check_dial`]), told and recorded. This then waits for a use (by segments, for an exporter's), checks
/// and tells the line, and does not count the connection again.
pub async fn run_check(
    checked: Checked<'_>,
    waiter: &dyn Waiter,
    mut stop: watch::Receiver<bool>,
    tally: &CheckTally,
) {
    let Checked {
        name, store, bound, ..
    } = checked;
    let began = tokio::time::Instant::now();
    // nothing is asked of a connection before something uses it
    let used = tokio::select! {
        biased;
        () = store.used() => true,
        () = waiter.wait(bound) => false,
        _ = stop.changed() => return,
    };
    if !used
        && wait_for_late_use(&checked, waiter, &mut stop, (tally, began))
            .await
            .is_break()
    {
        return;
    }
    // its whole bound and its duration from here: the time nothing used the connection is not the store's
    let began = tokio::time::Instant::now();
    let verdict = tokio::select! {
        verdict = run_bounded(store, bound, false, waiter) => verdict,
        _ = stop.changed() => return,
    };
    let outcome = log_verdict(name, &store.target(), &verdict, began.elapsed());
    // counted above already when the use came after the bound
    if used {
        tally.record(outcome);
    }
}
