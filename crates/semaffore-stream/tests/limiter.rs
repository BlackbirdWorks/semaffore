//! The limiter of the change streams: the rows of semaphore `limiter_test.go`, `limiter_share_test.go` and
//! `limiter_wall_step_test.go`. Where Go counts the calls of a cancel function, these rows look at the slot itself.

#[cfg(test)]
mod rows {
    use std::sync::atomic::{AtomicU64, AtomicUsize, Ordering};
    use std::sync::{Arc, Barrier, Mutex, PoisonError};
    use std::time::Duration;

    use base64::Engine;
    use base64::prelude::BASE64_STANDARD;
    use futures_util::FutureExt;
    use semaffore_config::Streams;
    use semaffore_core::poll::Waiter;
    use semaffore_core::source::BoxFuture;
    use semaffore_stream::limiter::{
        Caller, Caps, Jitter, Limiter, PerReason, PerTransport, Reason, Slot, Stats, Transport,
        random_jitter,
    };
    use semaffore_testhelpers::{ManualTicker, capture_logs};

    const KEY_A: &str = "a2V5LWE=";
    const KEY_B: &str = "a2V5LWI=";

    fn decoded(key: &str) -> Vec<u8> {
        BASE64_STANDARD.decode(key).expect("base64")
    }

    fn fixed(value: f64) -> Jitter {
        Box::new(move || value)
    }

    fn limiter_with(caps: Caps, jitter: Jitter) -> Arc<Limiter> {
        Arc::new(Limiter::new(
            caps,
            Arc::new(ManualTicker::default()),
            jitter,
        ))
    }

    /// The limits of a `server.streams` block.
    fn caps(yaml: &str) -> Caps {
        Caps::from(&yaml_serde::from_str::<Streams>(yaml).expect("a streams block"))
    }

    fn limiter(yaml: &str) -> Arc<Limiter> {
        limiter_with(caps(yaml), random_jitter())
    }

    /// `count` threads that ask for a stream at the same moment: the slots given and the refusals.
    fn acquire_together(
        limiter: &Arc<Limiter>,
        transport: Transport,
        count: usize,
    ) -> (Vec<Slot>, Vec<Reason>) {
        let start = Barrier::new(count);
        let answers: Vec<Result<Slot, Reason>> = std::thread::scope(|scope| {
            let asks: Vec<_> = (0..count)
                .map(|_| {
                    scope.spawn(|| {
                        start.wait();
                        limiter.acquire(transport, Caller::Unscoped)
                    })
                })
                .collect();
            asks.into_iter()
                .map(|ask| ask.join().expect("no panic"))
                .collect()
        });
        let (mut slots, mut refused) = (Vec::new(), Vec::new());
        for answer in answers {
            match answer {
                Ok(slot) => slots.push(slot),
                Err(reason) => refused.push(reason),
            }
        }
        (slots, refused)
    }

    /// `TestLimiter_Acquire`.
    #[test]
    fn a_stream_takes_a_slot_under_the_cap() {
        struct Case {
            name: &'static str,
            max: u64,
            before: usize,
            asks: (Transport, usize),
            drain: bool,
            want: (usize, Vec<Reason>),
        }
        let cases = [
            Case {
                name: "under the cap takes a slot",
                max: 2,
                before: 1,
                asks: (Transport::Sse, 1),
                drain: false,
                want: (1, vec![]),
            },
            Case {
                name: "at the cap is refused for the cap",
                max: 2,
                before: 2,
                asks: (Transport::Sse, 1),
                drain: false,
                want: (0, vec![Reason::Cap]),
            },
            Case {
                name: "no cap never refuses",
                max: 0,
                before: 50,
                asks: (Transport::Sse, 1),
                drain: false,
                want: (1, vec![]),
            },
            Case {
                name: "websocket and SSE share the cap",
                max: 2,
                before: 2,
                asks: (Transport::WebSocket, 1),
                drain: false,
                want: (0, vec![Reason::Cap]),
            },
            Case {
                name: "a relay that drains refuses for draining",
                max: 5,
                before: 0,
                asks: (Transport::Sse, 1),
                drain: true,
                want: (0, vec![Reason::Draining]),
            },
            Case {
                name: "N+1 simultaneous connects never get N+1 streams",
                max: 8,
                before: 0,
                asks: (Transport::Sse, 9),
                drain: false,
                want: (8, vec![Reason::Cap]),
            },
            Case {
                name: "64 simultaneous connects on a cap of 10 take exactly 10",
                max: 10,
                before: 0,
                asks: (Transport::Sse, 64),
                drain: false,
                want: (10, vec![Reason::Cap; 54]),
            },
        ];
        for case in cases {
            let limiter = limiter(&format!("maxConnections: {}", case.max));
            let held: Vec<Slot> = (0..case.before)
                .map(|_| {
                    limiter
                        .acquire(Transport::Sse, Caller::Unscoped)
                        .expect("open")
                })
                .collect();
            if case.drain {
                limiter.end_all();
            }
            let (slots, refused) = acquire_together(&limiter, case.asks.0, case.asks.1);
            assert_eq!((slots.len(), refused), case.want, "{}", case.name);
            let open = u64::try_from(case.before + slots.len()).expect("small");
            assert_eq!(limiter.open(), open, "{}", case.name);
            assert_eq!(limiter.stats().peak, open, "{}", case.name);
            drop(held);
        }
    }

    /// Streams that come and go from many threads: never more than the cap were open, whatever the interleaving.
    #[test]
    fn many_connects_over_the_cap_never_pass_it() {
        const CAP: u64 = 5;
        const THREADS: usize = 16;
        const EACH: usize = 200;
        let limiter = limiter(&format!("maxConnections: {CAP}"));
        let (opened, refused) = (AtomicUsize::new(0), AtomicUsize::new(0));
        let start = Barrier::new(THREADS);
        std::thread::scope(|scope| {
            for thread in 0..THREADS {
                let (limiter, start, opened, refused) = (&limiter, &start, &opened, &refused);
                scope.spawn(move || {
                    start.wait();
                    for _ in 0..EACH {
                        let transport = Transport::ALL[thread % 2];
                        match limiter.acquire(transport, Caller::Unscoped) {
                            Ok(_slot) => opened.fetch_add(1, Ordering::Relaxed),
                            Err(reason) => {
                                assert_eq!(reason, Reason::Cap);
                                refused.fetch_add(1, Ordering::Relaxed)
                            }
                        };
                    }
                });
            }
        });
        // the cap is reached for certain at the end, so the peak is the cap and not one more
        let (held, over) = acquire_together(&limiter, Transport::Sse, THREADS);
        assert_eq!(held.len(), 5);
        let stats = limiter.stats();
        assert_eq!(stats.peak, CAP);
        assert_eq!(
            opened.into_inner() + refused.load(Ordering::Relaxed),
            THREADS * EACH
        );
        let counted = stats.refused.sse.cap + stats.refused.websocket.cap;
        assert_eq!(
            counted,
            u64::try_from(refused.into_inner() + over.len()).expect("small")
        );
    }

    /// `TestLimiter_AcquireFor`. An ask with the key `-` is the caller with no share of its own.
    #[test]
    #[expect(clippy::too_many_lines, reason = "one table of rows")]
    fn one_caller_holds_its_share_and_no_more() {
        struct Ask {
            key: &'static str,
            count: u64,
            granted: u64,
            refused: Option<Reason>,
        }
        struct Case {
            name: &'static str,
            yaml: &'static str,
            asks: Vec<Ask>,
            want_refused: PerReason<u64>,
            want_held: (u64, u64),
        }
        let ask = |key, count, granted, refused| Ask {
            key,
            count,
            granted,
            refused,
        };
        let cases = [
            Case {
                name: "one key and the anonymous callers leave a stream for another key",
                yaml: "maxConnections: 4",
                asks: vec![
                    ask(KEY_A, 4, 2, Some(Reason::KeyCap)),
                    ask("", 4, 1, Some(Reason::AnonymousCap)),
                    ask(KEY_B, 1, 1, None),
                ],
                want_refused: PerReason {
                    key_cap: 2,
                    anonymous_cap: 3,
                    ..PerReason::default()
                },
                want_held: (2, 1),
            },
            Case {
                name: "the cap of the relay is the reason when it is reached first",
                yaml: "{maxConnections: 2, maxConnectionsPerKey: 2}",
                asks: vec![ask(KEY_A, 3, 2, Some(Reason::Cap))],
                want_refused: PerReason {
                    cap: 1,
                    ..PerReason::default()
                },
                want_held: (1, 0),
            },
            Case {
                name: "a limit of zero turns the share off",
                yaml: "{maxConnections: 6, maxConnectionsPerKey: 0, maxAnonymousConnections: 0}",
                asks: vec![ask(KEY_A, 3, 3, None), ask("", 3, 3, None)],
                want_refused: PerReason::default(),
                want_held: (1, 3),
            },
            Case {
                name: "a caller with no share of its own is held by the cap only",
                yaml: "maxConnections: 4",
                asks: vec![ask("-", 4, 4, None)],
                want_refused: PerReason::default(),
                want_held: (0, 0),
            },
            Case {
                name: "explicit limits replace the derived ones",
                yaml: "{maxConnections: 100, maxConnectionsPerKey: 1, maxAnonymousConnections: 3}",
                asks: vec![
                    ask(KEY_A, 2, 1, Some(Reason::KeyCap)),
                    ask("", 4, 3, Some(Reason::AnonymousCap)),
                ],
                want_refused: PerReason {
                    key_cap: 1,
                    anonymous_cap: 1,
                    ..PerReason::default()
                },
                want_held: (1, 3),
            },
        ];
        for case in cases {
            let limiter = limiter(case.yaml);
            let mut held = Vec::new();
            for step in case.asks {
                let key = decoded(if step.key == "-" { "" } else { step.key });
                let caller = match step.key {
                    "-" => Caller::Unscoped,
                    "" => Caller::Anonymous,
                    _ => Caller::Keyed(&key),
                };
                let mut granted = 0;
                for _ in 0..step.count {
                    match limiter.acquire(Transport::Sse, caller) {
                        Ok(slot) => {
                            granted += 1;
                            held.push(slot);
                        }
                        Err(reason) => assert_eq!(Some(reason), step.refused, "{}", case.name),
                    }
                }
                assert_eq!(granted, step.granted, "{}: {}", case.name, step.key);
            }
            let stats = limiter.stats();
            assert_eq!(stats.refused.sse, case.want_refused, "{}", case.name);
            assert_eq!(
                (stats.keys, stats.anonymous),
                case.want_held,
                "{}",
                case.name
            );
            drop(held);
        }
    }

    /// `TestLimiter_DerivedShares`.
    #[test]
    fn the_shares_come_from_the_cap() {
        struct Case {
            name: &'static str,
            yaml: &'static str,
            want: (Option<u64>, Option<u64>),
        }
        let case = |name, yaml, want| Case { name, yaml, want };
        let cases = [
            case("the default cap", "{}", (Some(5000), Some(2500))),
            case(
                "a small cap keeps one stream for each",
                "maxConnections: 3",
                (Some(1), Some(1)),
            ),
            case(
                "a cap of one gives one stream to each",
                "maxConnections: 1",
                (Some(1), Some(1)),
            ),
            case(
                "a cap of two: one for a key, one for the anonymous",
                "maxConnections: 2",
                (Some(1), Some(1)),
            ),
            case("no cap, no share", "maxConnections: 0", (None, None)),
            case(
                "a set limit is kept",
                "{maxConnections: 10, maxConnectionsPerKey: 9}",
                (Some(9), Some(2)),
            ),
        ];
        for case in cases {
            let caps = limiter(case.yaml).caps();
            assert_eq!((caps.per_key, caps.anonymous), case.want, "{}", case.name);
        }
    }

    /// `TestLimiter_SharesAreReleased`: after a thousand streams of several callers nothing is held.
    #[test]
    fn every_stream_gives_its_share_back() {
        let limiter = limiter("maxConnections: 8");
        let (a, b) = (decoded(KEY_A), decoded(KEY_B));
        let callers = [
            Caller::Keyed(&a),
            Caller::Keyed(&b),
            Caller::Anonymous,
            Caller::Unscoped,
        ];
        for round in 0..1000 {
            let slot = limiter
                .acquire(Transport::WebSocket, callers[round % callers.len()])
                .expect("a free slot");
            if round % 3 == 0 {
                slot.release();
            }
        }
        let want = Stats {
            peak: 1,
            ..Stats::default()
        };
        assert_eq!(limiter.stats(), want);
        assert_eq!(limiter.open(), 0);
        assert!(limiter.acquire(Transport::Sse, Caller::Keyed(&a)).is_ok());
    }

    /// `TestSlot_Release`; the end of the scope of a Rust slot is a release too.
    /// Streams of one key that come and go from many threads: the share is never passed, and a key with no stream
    /// leaves no count behind.
    #[test]
    fn the_share_of_a_key_holds_while_its_streams_come_and_go() {
        const THREADS: usize = 8;
        const EACH: usize = 2_000;
        let caps = Caps {
            per_key: Some(1),
            ..Caps::default()
        };
        let limiter = Arc::new(Limiter::new(
            caps,
            Arc::new(ManualTicker::default()),
            fixed(0.0),
        ));
        let key = decoded(KEY_A);
        let (held, start) = (AtomicUsize::new(0), Barrier::new(THREADS));
        std::thread::scope(|scope| {
            for _ in 0..THREADS {
                scope.spawn(|| {
                    start.wait();
                    for _ in 0..EACH {
                        match limiter.acquire(Transport::Sse, Caller::Keyed(&key)) {
                            Ok(slot) => {
                                assert_eq!(held.fetch_add(1, Ordering::SeqCst), 0, "one share");
                                held.fetch_sub(1, Ordering::SeqCst);
                                drop(slot);
                            }
                            Err(reason) => assert_eq!(reason, Reason::KeyCap),
                        }
                    }
                });
            }
        });
        let stats = limiter.stats();
        assert_eq!(
            (stats.keys, stats.open, stats.peak >= 1),
            (0, PerTransport::default(), true)
        );
        assert!(limiter.acquire(Transport::Sse, Caller::Keyed(&key)).is_ok());
    }

    #[test]
    fn a_released_slot_is_free_once() {
        struct Case {
            name: &'static str,
            releases: usize,
            dropped: bool,
            want: (u64, bool, Option<Reason>),
        }
        let cases = [
            Case {
                name: "the slot is free for the next stream",
                releases: 1,
                dropped: false,
                want: (0, true, None),
            },
            Case {
                name: "a second release counts once",
                releases: 3,
                dropped: false,
                want: (0, true, None),
            },
            Case {
                name: "a release and the drop count once",
                releases: 1,
                dropped: true,
                want: (0, true, None),
            },
            Case {
                name: "the drop alone gives it back",
                releases: 0,
                dropped: true,
                want: (0, true, None),
            },
            Case {
                name: "no release keeps the slot",
                releases: 0,
                dropped: false,
                want: (1, false, Some(Reason::Cap)),
            },
        ];
        for case in cases {
            let limiter = limiter("maxConnections: 1");
            let slot = limiter
                .acquire(Transport::Sse, Caller::Unscoped)
                .expect("open");
            for _ in 0..case.releases {
                slot.release();
            }
            let ending = slot.is_ending();
            let kept = (!case.dropped).then_some(slot);
            let open = limiter.open();
            let next = limiter.acquire(Transport::WebSocket, Caller::Unscoped);
            let ended = ending || case.dropped;
            assert_eq!((open, ended, next.err()), case.want, "{}", case.name);
            drop(kept);
            assert_eq!(limiter.open(), 0, "{}", case.name);
        }
    }

    /// `TestSlot_Bind`: a stream that waits for its end before the drain, and one that asks after it.
    #[tokio::test]
    async fn the_drain_ends_a_stream_that_waits_and_one_that_asks_later() {
        let limiter = limiter_with(Caps::default(), fixed(0.0));
        let slot = limiter
            .acquire(Transport::Sse, Caller::Unscoped)
            .expect("open");
        let mut waits = Box::pin(slot.ended());
        assert_eq!(waits.as_mut().now_or_never(), None, "open before the drain");
        limiter
            .drain(Duration::from_secs(1), &Script::default())
            .await;
        assert_eq!(waits.now_or_never(), Some(()), "told by the drain");
        assert_eq!(
            slot.ended().now_or_never(),
            Some(()),
            "asked after the drain"
        );
    }

    /// A waiter that never holds the drain back. It notes each delay with the number of streams told to end by then,
    /// gives a slot back at a wait, and stops resolving at another.
    #[derive(Default)]
    struct Script {
        slots: Vec<Arc<Slot>>,
        release_on: usize,
        hang_on: usize,
        seen: Mutex<Vec<(Duration, usize)>>,
    }

    impl Waiter for Script {
        fn wait(&self, delay: Duration) -> BoxFuture<'_, ()> {
            let ending = self.slots.iter().filter(|slot| slot.is_ending()).count();
            let mut seen = self.seen.lock().unwrap_or_else(PoisonError::into_inner);
            seen.push((delay, ending));
            let waits = seen.len();
            drop(seen);
            if waits == self.release_on {
                self.slots[0].release();
            }
            if waits == self.hang_on {
                return Box::pin(std::future::pending());
            }
            Box::pin(std::future::ready(()))
        }
    }

    /// `TestLimiter_Drain`. The wait that fails in Go is a wait that does not end here: the caller drops the drain.
    #[test]
    #[expect(clippy::too_many_lines, reason = "one table of rows")]
    fn the_drain_spreads_the_ends_over_the_window() {
        struct Case {
            name: &'static str,
            window: u64,
            jitters: Vec<f64>,
            streams: usize,
            release_on: usize,
            hang_on: usize,
            want: Vec<(u64, usize)>,
            want_open: u64,
        }
        let row = |name, window, jitters: &[f64], streams, want: &[(u64, usize)]| Case {
            name,
            window,
            jitters: jitters.to_vec(),
            streams,
            release_on: 0,
            hang_on: 0,
            want: want.to_vec(),
            want_open: u64::try_from(streams).expect("small"),
        };
        let cases = [
            row(
                "one stream closes at its moment and the rest of the window is waited",
                8,
                &[0.25],
                1,
                &[(2, 0), (6, 1)],
            ),
            Case {
                release_on: 1,
                want_open: 0,
                ..row(
                    "a stream that ends by itself during the drain is not closed twice",
                    8,
                    &[0.5],
                    1,
                    &[(4, 0), (4, 1)],
                )
            },
            row(
                "the streams close one by one, and the waits add up to the window",
                8,
                &[0.5, 0.25, 0.75],
                3,
                &[(2, 0), (2, 1), (2, 2), (2, 3)],
            ),
            row(
                "streams with the same moment close together",
                10,
                &[0.5],
                2,
                &[(5, 0), (0, 1), (5, 2)],
            ),
            row(
                "no stream: the one wait is the window",
                4,
                &[0.0],
                0,
                &[(4, 0)],
            ),
            row(
                "a window of zero closes nothing and waits for nothing",
                0,
                &[0.0],
                2,
                &[],
            ),
            Case {
                hang_on: 2,
                ..row(
                    "a drain that is given up stops its schedule",
                    8,
                    &[0.5, 0.25],
                    2,
                    &[(2, 0), (2, 1)],
                )
            },
            row(
                "a source outside [0, 1] stays inside the window",
                4,
                &[7.0, -3.0],
                2,
                &[(0, 0), (4, 1), (0, 2)],
            ),
        ];
        for case in cases {
            let next = AtomicUsize::new(0);
            let jitters = case.jitters;
            let limiter = limiter_with(
                Caps::default(),
                Box::new(move || jitters[next.fetch_add(1, Ordering::Relaxed) % jitters.len()]),
            );
            let script = Script {
                slots: (0..case.streams)
                    .map(|_| {
                        Arc::new(
                            limiter
                                .acquire(Transport::Sse, Caller::Unscoped)
                                .expect("open"),
                        )
                    })
                    .collect(),
                release_on: case.release_on,
                hang_on: case.hang_on,
                seen: Mutex::default(),
            };
            let ended = limiter
                .drain(Duration::from_secs(case.window), &script)
                .now_or_never();
            assert_eq!(ended.is_none(), case.hang_on > 0, "{}", case.name);
            let seen: Vec<(u64, usize)> = script
                .seen
                .lock()
                .expect("no panic")
                .iter()
                .map(|(delay, ending)| (delay.as_secs(), *ending))
                .collect();
            assert_eq!(seen, case.want, "{}", case.name);
            assert_eq!(limiter.open(), case.want_open, "{}", case.name);
            let late = limiter.acquire(Transport::Sse, Caller::Unscoped);
            assert_eq!(late.err(), Some(Reason::Draining), "{}", case.name);
        }
    }

    /// Without a delay the streams end together.
    #[test]
    fn end_all_ends_every_stream_at_once_and_refuses_new_ones() {
        let limiter = limiter("maxConnections: 9");
        let slots: Vec<Slot> = (0..3)
            .map(|_| {
                limiter
                    .acquire(Transport::Sse, Caller::Unscoped)
                    .expect("open")
            })
            .collect();
        limiter.end_all();
        assert!(slots.iter().all(Slot::is_ending));
        assert_eq!(
            limiter.open(),
            3,
            "the slots stay until the streams have ended"
        );
        let late = limiter.acquire(Transport::Sse, Caller::Unscoped);
        assert_eq!(late.err(), Some(Reason::Draining));
    }

    /// The concurrent row of `TestLimiter_Drain`: a stream that asks while the drain starts is refused or told to end.
    #[test]
    fn streams_that_ask_while_the_drain_starts_are_refused_or_told_to_end() {
        const ASKS: usize = 64;
        let limiter = limiter_with(Caps::default(), fixed(0.0));
        let start = Barrier::new(ASKS + 1);
        let answers: Vec<Result<Slot, Reason>> = std::thread::scope(|scope| {
            let asks: Vec<_> = (0..ASKS)
                .map(|_| {
                    scope.spawn(|| {
                        start.wait();
                        limiter.acquire(Transport::Sse, Caller::Unscoped)
                    })
                })
                .collect();
            start.wait();
            let script = Script::default();
            let drained = limiter
                .drain(Duration::from_secs(4), &script)
                .now_or_never();
            assert_eq!(drained, Some(()));
            asks.into_iter()
                .map(|ask| ask.join().expect("no panic"))
                .collect()
        });
        assert_eq!(answers.len(), ASKS);
        for answer in &answers {
            match answer {
                Ok(slot) => assert!(slot.is_ending(), "an open stream is in the schedule"),
                Err(reason) => assert_eq!(*reason, Reason::Draining),
            }
        }
        drop(answers);
        assert_eq!(limiter.open(), 0);
    }

    /// `TestLimiter_RetryAfter`.
    #[test]
    fn a_refused_client_is_told_a_delay_of_the_window() {
        struct Case {
            name: &'static str,
            window: (u64, u64),
            jitter: f64,
            want: u64,
        }
        let case = |name, window, jitter, want| Case {
            name,
            window,
            jitter,
            want,
        };
        let cases = [
            case("the start of the window", (1000, 15_000), 0.0, 1),
            case("the middle of the window", (1000, 15_000), 0.5, 8),
            case("the end of the window", (1000, 15_000), 0.999_999, 15),
            case("whole seconds round up", (1000, 2500), 0.9, 3),
            case(
                "a window without a whole second rounds up, past its upper bound",
                (1500, 1500),
                0.5,
                2,
            ),
            case("a window that is off says one second", (0, 0), 0.9, 1),
            case(
                "a source above one stays in the window",
                (1000, 5000),
                9.0,
                5,
            ),
        ];
        for case in cases {
            let caps = Caps {
                reconnect_min: Duration::from_millis(case.window.0),
                reconnect_max: Duration::from_millis(case.window.1),
                ..Caps::default()
            };
            let got = limiter_with(caps, fixed(case.jitter)).retry_after();
            assert_eq!(got, case.want, "{}", case.name);
        }
    }

    /// The line comes once a minute at most, stands for all the refusals since the last one, and names no caller.
    #[test]
    fn the_refusal_line_comes_once_a_minute() {
        struct Millis(AtomicU64);
        impl semaffore_core::ratelimit::Elapsed for Millis {
            fn elapsed(&self) -> Duration {
                Duration::from_millis(self.0.load(Ordering::Relaxed))
            }
        }
        let log = capture_logs();
        let clock = Arc::new(Millis(AtomicU64::new(0)));
        let limiter = Arc::new(Limiter::new(
            caps("{maxConnections: 10, maxConnectionsPerKey: 1}"),
            Arc::<Millis>::clone(&clock),
            random_jitter(),
        ));
        let key = decoded(KEY_A);
        let _held = limiter
            .acquire(Transport::Sse, Caller::Keyed(&key))
            .expect("open");
        let steps = [
            ("the first refusal", 0, 1),
            ("the same moment", 0, 1),
            ("just under a minute", 59_999, 1),
            ("a minute", 60_000, 2),
        ];
        for (name, at, want) in steps {
            clock.0.store(at, Ordering::Relaxed);
            let refused = limiter.acquire(Transport::Sse, Caller::Keyed(&key));
            assert_eq!(refused.err(), Some(Reason::KeyCap), "{name}");
            assert_eq!(log.lines_with("change streams refused"), want, "{name}");
        }
        let text = log.text();
        assert_eq!(log.lines_with("refused=3"), 1, "the refusals since: {text}");
        assert!(text.contains("key_cap"), "{text}");
        let secret = String::from_utf8(key.clone()).expect("text");
        assert!(!text.contains(&secret), "no key in the log");
        let shown = format!("{:?} {limiter:?}", Caller::Keyed(&key));
        assert!(!shown.contains(&secret), "no key in the debug output");
    }

    #[test]
    fn each_transport_and_reason_has_its_own_count() {
        let limiter = limiter("{maxConnections: 2, maxConnectionsPerKey: 0}");
        let _open = [
            limiter
                .acquire(Transport::Sse, Caller::Unscoped)
                .expect("open"),
            limiter
                .acquire(Transport::WebSocket, Caller::Unscoped)
                .expect("open"),
        ];
        let full = limiter.acquire(Transport::WebSocket, Caller::Unscoped);
        assert_eq!(full.err(), Some(Reason::Cap));
        limiter.end_all();
        let draining = limiter.acquire(Transport::Sse, Caller::Unscoped);
        assert_eq!(draining.err(), Some(Reason::Draining));
        let want = Stats {
            open: PerTransport {
                sse: 1,
                websocket: 1,
            },
            refused: PerTransport {
                sse: PerReason {
                    draining: 1,
                    ..PerReason::default()
                },
                websocket: PerReason {
                    cap: 1,
                    ..PerReason::default()
                },
            },
            keys: 0,
            anonymous: 0,
            peak: 2,
        };
        assert_eq!(limiter.stats(), want);
    }
}
