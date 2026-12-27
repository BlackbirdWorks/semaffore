//! A CPU bound parse of a fetched document, run on the blocking threads so that the runtime keeps serving (in Go the
//! scheduler preempts the parsing goroutine).

use std::panic::{AssertUnwindSafe, catch_unwind, resume_unwind};

use tokio::task::JoinHandle;
use tracing::dispatcher;

/// The one parse of a kind that a loader has running.
///
/// A blocking task cannot be stopped. A pass that is dropped (its bound, or a stop) leaves the task here: the next pass
/// waits for it and takes its result if it reads the same content, so a lane never has a second parse of a kind beside
/// it, and a parse longer than the bound of a pass still ends up served.
#[derive(Debug)]
pub(super) struct Offload<K, T> {
    running: Option<(K, JoinHandle<T>)>,
    started: usize,
}

impl<K: PartialEq, T: Send + 'static> Offload<K, T> {
    pub(super) const fn new() -> Self {
        Self {
            running: None,
            started: 0,
        }
    }

    /// How many tasks were started: a result that is taken again starts none.
    pub(super) const fn started(&self) -> usize {
        self.started
    }

    /// The result of `job`, or of the task that already runs for `key`. A panic of the task goes on in the caller.
    pub(super) async fn run(&mut self, key: K, job: impl FnOnce() -> T + Send + 'static) -> T {
        if let Some((running, task)) = self.running.as_mut() {
            let same = *running == key;
            let ended = task.await;
            self.running = None;
            if same {
                return resume(ended).await;
            }
        }
        self.started = self.started.saturating_add(1);
        let (_, task) = self.running.insert((key, spawn_logged(job)));
        let ended = task.await;
        self.running = None;
        resume(ended).await
    }
}

/// Run `job` on a blocking thread and wait for it. A panic of the job goes on in the caller.
pub(super) async fn run_blocking<T: Send + 'static>(job: impl FnOnce() -> T + Send + 'static) -> T {
    resume(spawn_logged(job).await).await
}

/// Run `job` on a blocking thread. Its panic is logged there, as nothing may wait for the task any more. The message
/// is not logged: the job parses a document whose secrets are not registered yet, and may quote it.
fn spawn_logged<T: Send + 'static>(job: impl FnOnce() -> T + Send + 'static) -> JoinHandle<T> {
    let logs = dispatcher::get_default(Clone::clone);
    tokio::task::spawn_blocking(move || {
        dispatcher::with_default(&logs, || {
            catch_unwind(AssertUnwindSafe(job)).unwrap_or_else(|payload| {
                tracing::error!("the parse of a fetched document panicked");
                resume_unwind(payload)
            })
        })
    })
}

async fn resume<T>(ended: Result<T, tokio::task::JoinError>) -> T {
    match ended {
        Ok(done) => done,
        Err(error) => match error.try_into_panic() {
            Ok(panic) => resume_unwind(panic),
            // cancelled: only a runtime that shuts down does that, and it drops the caller too
            Err(_) => std::future::pending().await,
        },
    }
}

#[cfg(test)]
mod tests {
    use std::io::Write;
    use std::sync::{Arc, Mutex, PoisonError};

    use super::Offload;

    #[derive(Clone, Default)]
    struct Logs(Arc<Mutex<Vec<u8>>>);

    impl Write for Logs {
        fn write(&mut self, buf: &[u8]) -> std::io::Result<usize> {
            self.0
                .lock()
                .unwrap_or_else(PoisonError::into_inner)
                .extend_from_slice(buf);
            Ok(buf.len())
        }

        fn flush(&mut self) -> std::io::Result<()> {
            Ok(())
        }
    }

    /// `zq-flagset-key-07`, a key that is published, and `zq-new-unseen-key-44`, the one of the content being parsed
    const PUBLISHED_B64: &str = "enEtZmxhZ3NldC1rZXktMDc=";
    const UNSEEN_B64: &str = "enEtbmV3LXVuc2Vlbi1rZXktNDQ=";

    /// A pass is dropped while its parse runs, the parse panics, and the next pass reads other content. The keys of the
    /// document that is parsed are not registered yet, so no text of the panic is logged.
    #[tokio::test]
    async fn the_panic_of_a_parse_that_nothing_waits_for_is_logged_without_its_text() {
        let logs = Logs::default();
        let writer = logs.clone();
        let subscriber = tracing_subscriber::fmt()
            .with_writer(move || writer.clone())
            .with_ansi(false)
            .finish();
        let _logging = tracing::subscriber::set_default(subscriber);
        let keys =
            [PUBLISHED_B64, UNSEEN_B64].map(|key| crate::secret::decode_base64(key).unwrap());
        let said = format!("apiKeys: {}", keys.join(" "));
        let mut offload: Offload<u8, u8> = Offload::new();
        tokio::select! {
            biased;
            _ = offload.run(1, move || panic!("{said}")) => unreachable!("dropped first"),
            () = std::future::ready(()) => {}
        }
        assert_eq!(offload.run(2, || 7).await, 7);
        let told = String::from_utf8_lossy(&logs.0.lock().unwrap_or_else(PoisonError::into_inner))
            .into_owned();
        assert_eq!(
            (
                told.matches("the parse of a fetched document panicked")
                    .count(),
                told.contains("apiKeys"),
                keys.map(|key| told.contains(&key)),
            ),
            (1, false, [false, false]),
            "{told}"
        );
    }
}
