//! The lifetime of the containers of the emulator tests.
//!
//! A test removes its container when it ends; one that is killed removes nothing, so every container names the
//! process that owns it and the next suite removes those whose owner is gone.

use std::process::Command;
use std::sync::OnceLock;

/// The label that names the owner of a test container.
pub const OWNER_LABEL: &str = "semaffore.test.owner";

/// The `--label` value of `docker run` that names this process as the owner of the container. The first call of a
/// process removes the containers whose owner is gone.
#[must_use]
pub fn owned() -> String {
    static OWNED: OnceLock<String> = OnceLock::new();
    OWNED
        .get_or_init(|| {
            sweep();
            let pid = std::process::id();
            let start = started(pid).unwrap_or_default();
            format!("{OWNER_LABEL}={}|{pid}|{start}", pid_space())
        })
        .clone()
}

/// Whether the owner that `label` names (`pid space|pid|start time`) has ended.
///
/// It is seen from the pid space `here`, where `start_of` gives the start time of a running process.
/// An owner of another pid space (another machine or container on the same daemon), and a label that cannot be
/// read, are never called gone.
#[must_use]
pub fn owner_is_gone(label: &str, here: &str, start_of: impl Fn(u32) -> Option<String>) -> bool {
    let mut parts = label.split('|');
    let (Some(space), Some(pid), Some(start)) = (parts.next(), parts.next(), parts.next()) else {
        return false;
    };
    let Ok(pid) = pid.parse::<u32>() else {
        return false;
    };
    // a start time tells a reused pid from the owner
    !here.is_empty()
        && space == here
        && !start.is_empty()
        && start_of(pid).as_deref() != Some(start)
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

/// The start time of a process that still runs (not a zombie).
fn started(pid: u32) -> Option<String> {
    let stat = std::fs::read_to_string(format!("/proc/{pid}/stat")).ok()?;
    // the name before the last `)` may hold spaces
    let mut fields = stat.rsplit_once(')')?.1.split_whitespace();
    let state = fields.next()?;
    let since_boot = fields.nth(18)?;
    (state != "Z").then(|| since_boot.to_owned())
}

/// Remove the containers whose owner process is gone. A Docker that does not answer is left to the test that needs it.
fn sweep() {
    let format = format!("{{{{.ID}}}} {{{{.Label \"{OWNER_LABEL}\"}}}}");
    let filter = format!("label={OWNER_LABEL}");
    let Ok(listed) = Command::new("docker")
        .args(["ps", "-a", "--filter", &filter, "--format", &format])
        .output()
    else {
        return;
    };
    let here = pid_space();
    let listed = String::from_utf8_lossy(&listed.stdout);
    let gone: Vec<&str> = listed
        .lines()
        .filter_map(|line| line.split_once(' '))
        .filter(|(_, label)| owner_is_gone(label, &here, started))
        .map(|(id, _)| id)
        .collect();
    if gone.is_empty() {
        return;
    }
    // another suite may remove the same ones at the same time
    let removed = Command::new("docker")
        .args(["rm", "-f", "-v"])
        .args(&gone)
        .output();
    if removed.is_ok_and(|out| out.status.success()) {
        tracing::warn!(
            count = gone.len(),
            "removed test containers of a killed run"
        );
    }
}
