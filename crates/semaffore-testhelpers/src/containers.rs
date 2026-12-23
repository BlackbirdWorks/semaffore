//! The lifetime of the containers of the emulator tests.
//!
//! A test removes its container when it ends; one that is killed removes nothing, so every container names the
//! process that owns it and the next suite removes those whose owner is gone.

use std::process::Stdio;
use std::sync::OnceLock;
use std::time::Duration;

use rustix::process::{Pid, test_kill_process};
use tokio::io::AsyncReadExt;

use crate::scaled;

/// The label that names the owner of a test container.
pub const OWNER_LABEL: &str = "semaffore.test.owner";

/// How long the sweep waits for one `docker` command, before [`scaled`].
const SWEEP_BOUND: Duration = Duration::from_secs(30);

/// What can be told of a process by its pid.
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum Process {
    /// It runs, and started this long after the boot (the unit of `/proc/<pid>/stat`).
    Running(String),
    /// There is no such process, or only its zombie.
    Ended,
    /// It cannot be told: another user's process under `hidepid`, or no `/proc`.
    Unknown,
}

/// The `--label` value of `docker run` that names this process as the owner of the container. The first call of a
/// process removes the containers whose owner is gone.
///
/// That removal blocks the caller, for at most [`scaled`] 30 seconds per `docker` command; it is skipped when
/// `docker` fails or does not answer in time.
///
/// ```no_run
/// let status = std::process::Command::new("docker")
///     .args(["run", "--rm", "--label", &semaffore_testhelpers::containers::owned()])
///     .arg("hello-world")
///     .status()?;
/// # Ok::<(), std::io::Error>(())
/// ```
#[must_use]
pub fn owned() -> String {
    static OWNED: OnceLock<String> = OnceLock::new();
    OWNED
        .get_or_init(|| {
            sweep();
            let pid = std::process::id();
            let start = match process(pid) {
                Process::Running(start) => start,
                Process::Ended | Process::Unknown => String::new(),
            };
            format!("{OWNER_LABEL}={}|{pid}|{start}", pid_space())
        })
        .clone()
}

/// Whether the owner that `label` names (`pid space|pid|start time`) has ended.
///
/// It is seen from the pid space `here`, where `process_of` tells of a process ([`process`]).
/// An owner of another pid space (another machine or container on the same daemon), a label that cannot be
/// read, and a process that cannot be told of are never called gone.
///
/// ```
/// use semaffore_testhelpers::containers::{Process, owner_is_gone};
///
/// assert!(owner_is_gone("boot/ns|7|100", "boot/ns", |_| Process::Ended));
/// assert!(!owner_is_gone("boot/ns|7|100", "boot/ns", |_| Process::Unknown));
/// ```
#[must_use]
pub fn owner_is_gone(label: &str, here: &str, process_of: impl Fn(u32) -> Process) -> bool {
    let mut parts = label.split('|');
    let (Some(space), Some(pid), Some(start)) = (parts.next(), parts.next(), parts.next()) else {
        return false;
    };
    let Ok(pid) = pid.parse::<u32>() else {
        return false;
    };
    if here.is_empty() || space != here || start.is_empty() {
        return false;
    }
    match process_of(pid) {
        // a start time tells a reused pid from the owner
        Process::Running(now) => now != start,
        Process::Ended => true,
        Process::Unknown => false,
    }
}

/// The boot and the pid namespace; empty where there is no `/proc`.
fn pid_space() -> String {
    let boot = std::fs::read_to_string("/proc/sys/kernel/random/boot_id").unwrap_or_default();
    let space = std::fs::read_link("/proc/self/ns/pid");
    match space {
        Ok(space) if !boot.is_empty() => format!("{}/{}", boot.trim(), space.display()),
        _ => String::new(),
    }
}

/// What this process can tell of the process `pid`.
///
/// ```
/// use semaffore_testhelpers::containers::{Process, process};
///
/// assert_ne!(process(std::process::id()), Process::Ended);
/// ```
#[must_use]
pub fn process(pid: u32) -> Process {
    let Ok(stat) = std::fs::read_to_string(format!("/proc/{pid}/stat")) else {
        // `hidepid` hides a live process of another user like one that is not there; only the kernel's
        // "no such process" tells them apart
        let pid = i32::try_from(pid).ok().and_then(Pid::from_raw);
        return match pid.map(test_kill_process) {
            Some(Err(rustix::io::Errno::SRCH)) => Process::Ended,
            _ => Process::Unknown,
        };
    };
    // the name before the last `)` may hold spaces
    let fields = stat.rsplit_once(')').map(|(_, rest)| rest);
    let mut fields = fields.unwrap_or_default().split_whitespace();
    match (fields.next(), fields.nth(18)) {
        (Some("Z"), _) => Process::Ended,
        (Some(_), Some(since_boot)) => Process::Running(since_boot.to_owned()),
        _ => Process::Unknown,
    }
}

/// The standard output of `program` with `args`, when it succeeds within `bound`.
///
/// `None` otherwise; a command that is still running then is killed and reaped. Blocks the calling thread, inside
/// an async runtime too.
///
/// ```
/// use std::time::Duration;
///
/// use semaffore_testhelpers::containers::output_within;
///
/// let said = output_within("echo", &["ready"], Duration::from_secs(60));
/// assert_eq!(said.as_deref(), Some(&b"ready\n"[..]));
/// ```
#[must_use]
pub fn output_within(program: &str, args: &[&str], bound: Duration) -> Option<Vec<u8>> {
    // a thread of its own: a runtime cannot be entered from inside the runtime of the test that calls
    std::thread::scope(|scope| {
        scope
            .spawn(|| {
                tokio::runtime::Builder::new_current_thread()
                    .enable_all()
                    .build()
                    .ok()?
                    .block_on(run(program, args, bound))
            })
            .join()
            .ok()
            .flatten()
    })
}

async fn run(program: &str, args: &[&str], bound: Duration) -> Option<Vec<u8>> {
    let mut child = tokio::process::Command::new(program)
        .args(args)
        .stdin(Stdio::null())
        .stdout(Stdio::piped())
        .stderr(Stdio::null())
        .kill_on_drop(true)
        .spawn()
        .ok()?;
    let mut pipe = child.stdout.take()?;
    let mut said = Vec::new();
    let ended = tokio::time::timeout(bound, async {
        pipe.read_to_end(&mut said).await?;
        child.wait().await
    })
    .await;
    let Ok(status) = ended else {
        // reaps too; an error means it ended meanwhile
        let _ended = child.kill().await;
        return None;
    };
    status.ok()?.success().then_some(said)
}

/// Remove the containers whose owner process is gone. A Docker that fails or does not answer is logged and left to
/// the test that needs it.
fn sweep() {
    let format = format!("{{{{.ID}}}} {{{{.Label \"{OWNER_LABEL}\"}}}}");
    let filter = format!("label={OWNER_LABEL}");
    let list = ["ps", "-a", "--filter", &filter, "--format", &format];
    let Some(listed) = output_within("docker", &list, scaled(SWEEP_BOUND)) else {
        tracing::warn!(
            "did not look for test containers of a killed run: docker did not list them"
        );
        return;
    };
    let here = pid_space();
    let listed = String::from_utf8_lossy(&listed);
    let gone: Vec<&str> = listed
        .lines()
        .filter_map(|line| line.split_once(' '))
        .filter(|(_, label)| owner_is_gone(label, &here, process))
        .map(|(id, _)| id)
        .collect();
    if gone.is_empty() {
        return;
    }
    // another suite may remove the same ones at the same time
    let remove = [&["rm", "-f", "-v"], gone.as_slice()].concat();
    let count = gone.len();
    if output_within("docker", &remove, scaled(SWEEP_BOUND)).is_some() {
        tracing::warn!(count, "removed test containers of a killed run");
    } else {
        tracing::warn!(count, "did not remove test containers of a killed run");
    }
}
