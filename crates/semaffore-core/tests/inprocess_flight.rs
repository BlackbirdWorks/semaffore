//! The builds of the in-process answers that requests wait for.

use std::sync::atomic::{AtomicUsize, Ordering};
use std::sync::{Arc, mpsc};

use semaffore_core::inprocess::{Builds, EncodeError, InProcess};
use semaffore_core::rulefail::RuleFailureLog;
use semaffore_core::state::FlagSetState;

#[derive(Debug, Clone, Copy)]
enum Route {
    Change,
    Configuration,
}

/// Ask for one answer; `before` runs on the blocking thread that builds it, ahead of the build.
async fn ask(
    builds: Builds,
    set: Arc<FlagSetState>,
    route: Route,
    before: impl FnOnce() + Send + 'static,
) -> Result<(), EncodeError> {
    let own = Arc::clone(&set);
    match route {
        Route::Change => set
            .flag_change_once(&builds, None, || {
                move || {
                    before();
                    own.flag_change(None)
                }
            })
            .await
            .map(drop),
        Route::Configuration => set
            .flag_configuration_once(&builds, &InProcess::default(), || {
                move || {
                    before();
                    own.flag_configuration(&InProcess::default())
                }
            })
            .await
            .map(drop),
    }
}

fn flag_set() -> Arc<FlagSetState> {
    Arc::new(FlagSetState::shared(
        "a".to_owned(),
        Vec::new(),
        Default::default(),
        "1".to_owned(),
        Arc::new(RuleFailureLog::new(Arc::default())),
    ))
}

#[tokio::test]
async fn a_build_outlives_the_request_that_started_it() {
    for route in [Route::Change, Route::Configuration] {
        let (set, owner) = (flag_set(), Builds::default());
        let builds = Arc::new(AtomicUsize::new(0));
        let (started, mut has_started) = tokio::sync::mpsc::channel(1);
        let (release, held) = mpsc::channel::<()>();

        let count = Arc::clone(&builds);
        let mut first = Box::pin(ask(owner.clone(), Arc::clone(&set), route, move || {
            count.fetch_add(1, Ordering::SeqCst);
            started.blocking_send(()).expect("the test listens");
            held.recv().expect("released");
        }));
        tokio::select! {
            biased;
            _ = &mut first => panic!("{route:?}: the build is held"),
            _ = has_started.recv() => {}
        }
        let count = Arc::clone(&builds);
        let mut second = Box::pin(ask(owner.clone(), Arc::clone(&set), route, move || {
            count.fetch_add(1, Ordering::SeqCst);
        }));
        tokio::select! {
            biased;
            _ = &mut second => panic!("{route:?}: the second request waits"),
            () = std::future::ready(()) => {}
        }
        // the client of the first request goes away
        drop(first);
        tokio::select! {
            biased;
            _ = &mut second => panic!("{route:?}: the second request still waits"),
            () = std::future::ready(()) => {}
        }
        release.send(()).expect("the build listens");
        assert_eq!(second.await, Ok(()), "{route:?}: answer");
        assert_eq!(builds.load(Ordering::SeqCst), 1, "{route:?}: builds");
    }
}

#[tokio::test]
async fn a_build_that_panics_fails_its_requests_and_not_the_next_one() {
    for route in [Route::Change, Route::Configuration] {
        let (set, owner) = (flag_set(), Builds::default());
        let failed = ask(owner.clone(), Arc::clone(&set), route, || {
            panic!("the build fails")
        })
        .await;
        assert_eq!(failed, Err(EncodeError), "{route:?}: the failed build");
        assert_eq!(
            ask(owner, set, route, || {}).await,
            Ok(()),
            "{route:?}: the next"
        );
    }
}

/// A build whose requests are gone still has an owner, which a stop waits for.
#[tokio::test]
async fn a_stop_waits_for_a_build_that_nothing_else_waits_for() {
    for route in [Route::Change, Route::Configuration] {
        let (set, owner) = (flag_set(), Builds::default());
        let done = Arc::new(AtomicUsize::new(0));
        let (started, mut has_started) = tokio::sync::mpsc::channel(1);
        let (release, held) = mpsc::channel::<()>();
        let count = Arc::clone(&done);
        let mut request = Box::pin(ask(owner.clone(), set, route, move || {
            started.blocking_send(()).expect("the test listens");
            held.recv().expect("released");
            count.fetch_add(1, Ordering::SeqCst);
        }));
        tokio::select! {
            biased;
            _ = &mut request => panic!("{route:?}: the build is held"),
            _ = has_started.recv() => {}
        }
        drop(request);
        let mut stop = Box::pin(owner.ended());
        tokio::select! {
            biased;
            () = &mut stop => panic!("{route:?}: the stop does not wait"),
            () = std::future::ready(()) => {}
        }
        release.send(()).expect("the build listens");
        stop.await;
        assert_eq!(done.load(Ordering::SeqCst), 1, "{route:?}: the build ended");
    }
}
