//! A panic in a reload: that reload is refused whole and counted as rejected, and the next one is applied. The panic is
//! injected through the clock, which the apply step reads, and through the secret lookup, which the read step asks.
#![cfg(test)]

use std::sync::Arc;
use std::sync::atomic::{AtomicBool, AtomicU64, Ordering};

use base64::Engine as _;
use jiff::Timestamp;
use semaffore::reload::{ReloadFile, ReloadTarget, Reloader};
use semaffore_config::{Bootstrap, Overrides};
use semaffore_core::loader::ReloadedPlaces;
use semaffore_core::state::{Registry, Status};
use semaffore_eval::Clock;
use semaffore_testhelpers::capture_logs;
use tokio::sync::watch;

/// Panics in its first readings, as many as it is armed with.
#[derive(Default)]
struct PanickingClock {
    armed: AtomicU64,
}

impl Clock for PanickingClock {
    fn now(&self) -> Timestamp {
        let left = self
            .armed
            .try_update(Ordering::SeqCst, Ordering::SeqCst, |n| n.checked_sub(1));
        assert!(left.is_err(), "the clock double panics");
        Timestamp::UNIX_EPOCH
    }
}

/// `reload-admin-key`
const ADMIN_KEY_B64: &str = "cmVsb2FkLWFkbWluLWtleQ==";

const FILE: &str = "version: 2\nauth:\n  adminKeys:\n    - {fromEnv: ADMIN}\nconnections:\n  control: {type: file, path: /flags}\nflagSets:\n  sources:\n    - {connection: control, prefix: flagsets/}\n";

struct Case {
    name: &'static str,
    /// How often the clock panics: the first time in the apply step, then where the rejection is dated.
    clock: u64,
    /// The read step panics, in the secret lookup.
    lookup: bool,
}

#[tokio::test]
async fn a_panic_in_a_reload_refuses_it_whole_and_the_next_one_applies() {
    let cases = [
        Case {
            name: "in the apply step",
            clock: 1,
            lookup: false,
        },
        Case {
            name: "in the read step",
            clock: 0,
            lookup: true,
        },
        Case {
            name: "in the apply step and in the date of the rejection",
            clock: 2,
            lookup: false,
        },
    ];
    for case in cases {
        let log = capture_logs();
        let dir = tempfile::tempdir().unwrap();
        let config = dir.path().join("bootstrap.yaml");
        std::fs::write(&config, FILE).unwrap();
        let running = Bootstrap::from_yaml_with(FILE, &Overrides::default()).unwrap();
        let started = ReloadedPlaces {
            set_sources: Vec::new(),
            default_set: None,
        };
        let (sources, mut places) = watch::channel(started.clone());
        let status = Arc::new(Status::new());
        let clock = Arc::new(PanickingClock::default());
        clock.armed.store(case.clock, Ordering::SeqCst);
        let lookup = Arc::new(AtomicBool::new(case.lookup));
        let mut reloader = Reloader::new(
            ReloadFile {
                config: Arc::from(config.as_path()),
                overrides: Arc::new(Overrides::default()),
                running: Arc::new(running),
                var: Arc::new(move |_: &str| {
                    assert!(
                        !lookup.swap(false, Ordering::SeqCst),
                        "the lookup double panics"
                    );
                    let key = base64::engine::general_purpose::STANDARD
                        .decode(ADMIN_KEY_B64)
                        .unwrap();
                    Some(String::from_utf8(key).unwrap())
                }),
            },
            ReloadTarget {
                sources,
                registry: Arc::new(Registry::new()),
                status: Arc::clone(&status),
                clock: Arc::<PanickingClock>::clone(&clock),
            },
        );

        reloader.reload().await;
        assert_eq!(
            (
                *places.borrow_and_update() == started,
                status.rejected_reloads().count,
                u64::try_from(log.lines_with("background task panicked")).unwrap(),
            ),
            (true, 1, case.clock.max(1)),
            "{}: the reload with the panic",
            case.name
        );

        reloader.reload().await;
        assert_eq!(
            (
                places.borrow_and_update().set_sources.len(),
                status.rejected_reloads().count,
            ),
            (1, 1),
            "{}: the next reload",
            case.name
        );
    }
}

/// Panics once, when the line that tells the applied sources is written. Once: the subscriber keeps the buffer of the
/// line it could not write.
#[derive(Clone)]
struct PanicsAtApplied(Arc<AtomicBool>);

impl std::io::Write for PanicsAtApplied {
    fn write(&mut self, line: &[u8]) -> std::io::Result<usize> {
        assert!(
            !(String::from_utf8_lossy(line).contains("the flag sources changed")
                && self.0.swap(false, Ordering::SeqCst)),
            "the log double panics"
        );
        Ok(line.len())
    }

    fn flush(&mut self) -> std::io::Result<()> {
        Ok(())
    }
}

#[tokio::test]
async fn a_panic_after_the_settings_changed_leaves_them_applied_and_not_rejected() {
    let writer = PanicsAtApplied(Arc::new(AtomicBool::new(true)));
    let logs = tracing_subscriber::fmt()
        .with_writer(move || writer.clone())
        .finish();
    let _logs = tracing::subscriber::set_default(logs);
    let dir = tempfile::tempdir().unwrap();
    let config = dir.path().join("bootstrap.yaml");
    std::fs::write(&config, FILE).unwrap();
    let running = Bootstrap::from_yaml_with(FILE, &Overrides::default()).unwrap();
    let (sources, places) = watch::channel(ReloadedPlaces::default());
    let status = Arc::new(Status::new());
    let registry = Arc::new(Registry::new());
    let mut reloader = Reloader::new(
        ReloadFile {
            config: Arc::from(config.as_path()),
            overrides: Arc::new(Overrides::default()),
            running: Arc::new(running),
            var: Arc::new(|_: &str| {
                let key = base64::engine::general_purpose::STANDARD
                    .decode(ADMIN_KEY_B64)
                    .unwrap();
                Some(String::from_utf8(key).unwrap())
            }),
        },
        ReloadTarget {
            sources,
            registry: Arc::clone(&registry),
            status: Arc::clone(&status),
            clock: Arc::<PanickingClock>::default(),
        },
    );
    reloader.reload().await;
    assert_eq!(
        (
            places.borrow().set_sources.len(),
            status.rejected_reloads().count
        ),
        (1, 0)
    );
}
