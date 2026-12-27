//! A panic of the certificate reload is told and the listener goes on: the last good certificate is served and the
//! loop looks again.

#[cfg(test)]
mod rows {
    use std::sync::Arc;
    use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering};
    use std::time::Duration;

    use axum::Router;
    use jiff::Timestamp;
    use semaffore_core::{BoxFuture, Waiter};
    use semaffore_eval::Clock;
    use semaffore_http::{
        CertSource, DEFAULT_DRAIN, Identity, ListenLimits, SelfSignedSpec, TlsListener,
        TlsSettings, serve_tls,
    };
    use semaffore_testhelpers::{ManualWaiter, capture_logs, wait_until};
    use tokio::net::TcpListener;

    const BOUND: Duration = Duration::from_secs(20);
    /// Past the time between two looks.
    const AN_INTERVAL: Duration = Duration::from_secs(31);
    const TOLD: &str = "a background task panicked; it goes on";

    /// Counts its calls; the one asked for while `armed` panics.
    #[derive(Default)]
    struct Fails {
        armed: AtomicBool,
        calls: AtomicUsize,
    }

    impl Fails {
        fn call(&self) {
            self.calls.fetch_add(1, Ordering::SeqCst);
            assert!(!self.armed.swap(false, Ordering::SeqCst), "asked to panic");
        }

        fn calls(&self) -> usize {
            self.calls.load(Ordering::SeqCst)
        }
    }

    impl Clock for Fails {
        fn now(&self) -> Timestamp {
            self.call();
            Timestamp::now()
        }
    }

    struct FailingWaiter {
        fails: Arc<Fails>,
        inner: Arc<ManualWaiter>,
    }

    impl Waiter for FailingWaiter {
        fn wait(&self, delay: Duration) -> BoxFuture<'_, ()> {
            self.fails.call();
            self.inner.wait(delay)
        }
    }

    async fn until(what: &str, done: impl Fn() -> bool + Send + Sync) {
        let done = wait_until(Duration::from_millis(5), BOUND, async || done()).await;
        assert!(done, "{what}");
    }

    #[tokio::test]
    async fn a_panic_of_a_look_or_a_wait_is_told_once_and_the_listener_goes_on() {
        for panics_in_the_wait in [false, true] {
            let log = capture_logs();
            let (clock, asked) = (Arc::new(Fails::default()), Arc::new(Fails::default()));
            let waiter = Arc::new(ManualWaiter::new());
            asked.armed.store(panics_in_the_wait, Ordering::SeqCst);
            let settings = TlsSettings {
                name: "api".to_owned(),
                source: CertSource::SelfSigned(SelfSignedSpec {
                    bind_host: "127.0.0.1".to_owned(),
                    hosts: Vec::new(),
                    hostname: None,
                }),
                min_tls13: false,
                http2: false,
            };
            let registry = Arc::default();
            let identity =
                Identity::load(settings, Arc::clone(&registry), Arc::<Fails>::clone(&clock))
                    .await
                    .expect("identity");
            let tls = TlsListener::new(
                identity,
                Arc::new(FailingWaiter {
                    fails: Arc::clone(&asked),
                    inner: Arc::clone(&waiter),
                }),
            );
            let listener = TcpListener::bind("127.0.0.1:0").await.expect("bind");
            let address = listener.local_addr().expect("address");
            let task = tokio::spawn(serve_tls(
                listener,
                Router::new(),
                tls,
                ListenLimits::api(false, DEFAULT_DRAIN),
                std::future::pending(),
            ));
            until("the loop waits", || asked.calls() == 1).await;
            if panics_in_the_wait {
                // the pause after a failed waiter is the runtime's timer
                tokio::time::pause();
                tokio::time::sleep(AN_INTERVAL).await;
                tokio::time::resume();
            } else {
                clock.armed.store(true, Ordering::SeqCst);
                waiter.tick();
            }
            until("the loop waits again", || asked.calls() == 2).await;
            let looked = clock.calls();
            waiter.tick();
            until("the loop looks again", || clock.calls() > looked).await;

            assert_eq!(log.lines_with(TOLD), 1, "wait {panics_in_the_wait}");
            assert!(!task.is_finished(), "wait {panics_in_the_wait}");
            let client = reqwest::Client::builder()
                .danger_accept_invalid_certs(true)
                .build()
                .expect("client");
            let answer = client
                .get(format!("https://{address}/"))
                .send()
                .await
                .expect("answer");
            assert_eq!(answer.status(), 404, "wait {panics_in_the_wait}");
            task.abort();
        }
    }
}
