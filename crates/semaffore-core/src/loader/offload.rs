//! A CPU bound parse of a fetched document, run on the blocking threads so that the runtime keeps serving (in Go the
//! scheduler preempts the parsing goroutine).

use tokio::task::JoinHandle;

/// The one parse of a kind that a loader has running.
///
/// A blocking task cannot be stopped. A pass that is dropped (its bound, or a stop) leaves the task here: the next pass
/// waits for it and takes its result if it reads the same content, so a lane never has a second parse of a kind beside
/// it, and a parse longer than the bound of a pass still ends up served.
#[derive(Debug)]
pub(super) struct Offload<K, T> {
    running: Option<(K, JoinHandle<T>)>,
}

impl<K: PartialEq, T: Send + 'static> Offload<K, T> {
    pub(super) const fn new() -> Self {
        Self { running: None }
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
        let (_, task) = self.running.insert((key, tokio::task::spawn_blocking(job)));
        let ended = task.await;
        self.running = None;
        resume(ended).await
    }
}

async fn resume<T>(ended: Result<T, tokio::task::JoinError>) -> T {
    match ended {
        Ok(done) => done,
        Err(error) => match error.try_into_panic() {
            Ok(panic) => std::panic::resume_unwind(panic),
            // cancelled: only a runtime that shuts down does that, and it drops the caller too
            Err(_) => std::future::pending().await,
        },
    }
}
