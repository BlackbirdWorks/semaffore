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
    use rstest::rstest;
    use semaffore_config::Streams;
    use semaffore_core::BoxFuture;
    use semaffore_core::Waiter;
    use semaffore_stream::limiter::{
        Caller, Caps, Jitter, Limiter, PerReason, PerTransport, Reason, Slot, Stats, Transport,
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
    fn caps_of(yaml: &str) -> Caps {
        Caps::from(&yaml_serde::from_str::<Streams>(yaml).expect("a streams block"))
    }

    fn limiter(yaml: &str) -> Arc<Limiter> {
        limiter_with(caps_of(yaml), semaffore_stream::limiter::random_jitter())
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

    #[derive(Clone, Copy)]
    enum Relay {
        Serving,
        Drains,
    }

    struct Ask {
        key: &'static str,
        count: u64,
        granted: u64,
        refused: Option<Reason>,
    }

    fn ask(key: &'static str, count: u64, granted: u64, refused: Option<Reason>) -> Ask {
        Ask {
            key,
            count,
            granted,
            refused,
        }
    }

    /// `TestLimiter_Acquire`: a cap of `max` with `before` streams open, then `asks` at the same moment.
    fn takes_a_slot_under_the_cap(
        max: u64,
        before: usize,
        asks: (Transport, usize),
        relay: Relay,
        want: &(usize, Vec<Reason>),
    ) {
        let limiter = limiter(&format!("maxConnections: {max}"));
        let held: Vec<Slot> = (0..before)
            .map(|_| {
                limiter
                    .acquire(Transport::Sse, Caller::Unscoped)
                    .expect("open")
            })
            .collect();
        if matches!(relay, Relay::Drains) {
            limiter.end_all();
        }
        let (slots, refused) = acquire_together(&limiter, asks.0, asks.1);
        assert_eq!((slots.len(), refused), *want);
        let open = u64::try_from(before.saturating_add(slots.len())).expect("small");
        assert_eq!(limiter.open(), open);
        assert_eq!(limiter.stats().peak, open);
        drop(held);
    }

    fn one_caller_holds_its_share(
        yaml: &str,
        asks: &[Ask],
        want_refused: PerReason<u64>,
        want_held: (u64, u64),
    ) {
        let limiter = limiter(yaml);
        let mut held = Vec::new();
        for step in asks {
            let key = decoded(if step.key == "-" { "" } else { step.key });
            let caller = match step.key {
                "-" => Caller::Unscoped,
                "" => Caller::Anonymous,
                _ => Caller::Keyed(&key),
            };
            let mut granted = 0_u64;
            for _ in 0..step.count {
                match limiter.acquire(Transport::Sse, caller) {
                    Ok(slot) => {
                        granted = granted.saturating_add(1);
                        held.push(slot);
                    }
                    Err(reason) => assert_eq!(Some(reason), step.refused),
                }
            }
            assert_eq!(granted, step.granted, "{}", step.key);
        }
        let stats = limiter.stats();
        assert_eq!(stats.refused.sse, want_refused);
        assert_eq!((stats.keys, stats.anonymous), want_held);
        drop(held);
    }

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
            opened
                .into_inner()
                .saturating_add(refused.load(Ordering::Relaxed)),
            THREADS * EACH
        );
        let counted = stats
            .refused
            .sse
            .cap
            .saturating_add(stats.refused.websocket.cap);
        assert_eq!(
            counted,
            u64::try_from(refused.into_inner().saturating_add(over.len())).expect("small")
        );
    }

    /// Streams of one key that come and go from many threads: the share is never passed, and a key with no stream
    /// leaves no count behind.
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

    fn the_refusal_line_comes_once_a_minute() {
        struct Millis(AtomicU64);
        impl semaffore_core::Elapsed for Millis {
            fn elapsed(&self) -> Duration {
                Duration::from_millis(self.0.load(Ordering::Relaxed))
            }
        }
        let log = capture_logs();
        let clock = Arc::new(Millis(AtomicU64::new(0)));
        let limiter = Arc::new(Limiter::new(
            caps_of("{maxConnections: 10, maxConnectionsPerKey: 1}"),
            Arc::<Millis>::clone(&clock),
            semaffore_stream::limiter::random_jitter(),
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

    /// The ways a row asks for streams.
    enum Acquire<'a> {
        Cap(u64, usize, (Transport, usize), Relay, (usize, Vec<Reason>)),
        Shares(&'a str, &'a [Ask], PerReason<u64>, (u64, u64)),
        ManyConnects,
        OneKeyComesAndGoes,
        RefusalLine,
    }

    /// `TestLimiter_AcquireFor`. An ask with the key `-` is the caller with no share of its own.
    #[rstest]
    #[case::under_the_cap_takes_a_slot(Acquire::Cap(2, 1, (Transport::Sse, 1), Relay::Serving, (1, vec![])))]
    #[case::at_the_cap_is_refused_for_the_cap(Acquire::Cap(2, 2, (Transport::Sse, 1), Relay::Serving, (0, vec![Reason::Cap])))]
    #[case::no_cap_never_refuses(Acquire::Cap(0, 50, (Transport::Sse, 1), Relay::Serving, (1, vec![])))]
    #[case::websocket_and_sse_share_the_cap(Acquire::Cap(2, 2, (Transport::WebSocket, 1), Relay::Serving, (0, vec![Reason::Cap])))]
    #[case::a_relay_that_drains_refuses_for_draining(Acquire::Cap(5, 0, (Transport::Sse, 1), Relay::Drains, (0, vec![Reason::Draining])))]
    #[case::n_plus_1_simultaneous_connects_never_get_n_plus_1_streams(Acquire::Cap(8, 0, (Transport::Sse, 9), Relay::Serving, (8, vec![Reason::Cap])))]
    #[case::simultaneous_64_connects_on_a_cap_of_10_take_exactly_10(Acquire::Cap(10, 0, (Transport::Sse, 64), Relay::Serving, (10, vec![Reason::Cap; 54])))]
    #[case::one_key_and_the_anonymous_callers_leave_a_stream_for_another_key(Acquire::Shares("maxConnections: 4",
        &[
                    ask(KEY_A, 4, 2, Some(Reason::KeyCap)),
                    ask("", 4, 1, Some(Reason::AnonymousCap)),
                    ask(KEY_B, 1, 1, None),
                ],
        PerReason {
                    key_cap: 2,
                    anonymous_cap: 3,
                    ..PerReason::default()
                },
        (2, 1)))]
    #[case::the_cap_of_the_relay_is_the_reason_when_it_is_reached_first(Acquire::Shares("{maxConnections: 2, maxConnectionsPerKey: 2}",
        &[ask(KEY_A, 3, 2, Some(Reason::Cap))],
        PerReason {
                    cap: 1,
                    ..PerReason::default()
                },
        (1, 0)))]
    #[case::a_limit_of_zero_turns_the_share_off(Acquire::Shares("{maxConnections: 6, maxConnectionsPerKey: 0, maxAnonymousConnections: 0}",
        &[ask(KEY_A, 3, 3, None), ask("", 3, 3, None)],
        PerReason::default(),
        (1, 3)))]
    #[case::a_caller_with_no_share_of_its_own_is_held_by_the_cap_only(Acquire::Shares("maxConnections: 4",
        &[ask("-", 4, 4, None)],
        PerReason::default(),
        (0, 0)))]
    #[case::explicit_limits_replace_the_derived_ones(Acquire::Shares("{maxConnections: 100, maxConnectionsPerKey: 1, maxAnonymousConnections: 3}",
        &[
                    ask(KEY_A, 2, 1, Some(Reason::KeyCap)),
                    ask("", 4, 3, Some(Reason::AnonymousCap)),
                ],
        PerReason {
                    key_cap: 1,
                    anonymous_cap: 1,
                    ..PerReason::default()
                },
        (1, 3)))]
    #[case::many_connects_over_the_cap_never_pass_it(Acquire::ManyConnects)]
    #[case::the_share_of_a_key_holds_while_its_streams_come_and_go(Acquire::OneKeyComesAndGoes)]
    #[case::the_refusal_line_comes_once_a_minute(Acquire::RefusalLine)]
    fn acquire(#[case] row: Acquire<'_>) {
        match row {
            Acquire::Cap(max, before, asks, relay, want) => {
                takes_a_slot_under_the_cap(max, before, asks, relay, &want);
            }
            Acquire::Shares(yaml, asks, refused, held) => {
                one_caller_holds_its_share(yaml, asks, refused, held);
            }
            Acquire::ManyConnects => many_connects_over_the_cap_never_pass_it(),
            Acquire::OneKeyComesAndGoes => the_share_of_a_key_holds_while_its_streams_come_and_go(),
            Acquire::RefusalLine => the_refusal_line_comes_once_a_minute(),
        }
    }

    /// `TestLimiter_DerivedShares`.
    #[rstest]
    #[case::the_default_cap("{}", (Some(5000), Some(2500)))]
    #[case::a_small_cap_keeps_one_stream_for_each("maxConnections: 3", (Some(1), Some(1)))]
    #[case::a_cap_of_one_gives_one_stream_to_each("maxConnections: 1", (Some(1), Some(1)))]
    #[case::a_cap_of_two_one_for_a_key_one_for_the_anonymous("maxConnections: 2", (Some(1), Some(1)))]
    #[case::no_cap_no_share("maxConnections: 0", (None, None))]
    #[case::a_set_limit_is_kept("{maxConnections: 10, maxConnectionsPerKey: 9}", (Some(9), Some(2)))]
    fn caps(#[case] yaml: &str, #[case] want: (Option<u64>, Option<u64>)) {
        let caps = limiter(yaml).caps();
        assert_eq!((caps.per_key, caps.anonymous), want);
    }

    #[rstest]
    #[case::the_defaults("{}", (Some(10_000), Some(5000), Some(2500)))]
    #[case::no_limit_at_all("maxConnections: 0", (None, None, None))]
    #[case::each_limit_as_set(
        "{maxConnections: 7, maxConnectionsPerKey: 3, maxAnonymousConnections: 4}",
        (Some(7), Some(3), Some(4))
    )]
    #[case::a_share_turned_off(
        "{maxConnections: 7, maxConnectionsPerKey: 0, maxAnonymousConnections: 0}",
        (Some(7), None, None)
    )]
    fn from(#[case] yaml: &str, #[case] want: (Option<u64>, Option<u64>, Option<u64>)) {
        let got = caps_of(yaml);
        assert_eq!((got.max, got.per_key, got.anonymous), want);
    }

    #[rstest]
    #[case::sse(Transport::Sse, "sse")]
    #[case::websocket(Transport::WebSocket, "websocket")]
    fn transport_label(#[case] transport: Transport, #[case] want: &str) {
        assert_eq!(transport.label(), want);
    }

    #[rstest]
    #[case::cap(Reason::Cap, "cap")]
    #[case::draining(Reason::Draining, "draining")]
    #[case::key_cap(Reason::KeyCap, "key_cap")]
    #[case::anonymous_cap(Reason::AnonymousCap, "anonymous_cap")]
    fn reason_label(#[case] reason: Reason, #[case] want: &str) {
        assert_eq!(reason.label(), want);
    }

    #[rstest]
    #[case::sse(Transport::Sse, 1)]
    #[case::websocket(Transport::WebSocket, 2)]
    fn per_transport_of(#[case] transport: Transport, #[case] want: u8) {
        let values = PerTransport {
            sse: 1,
            websocket: 2,
        };
        assert_eq!(values.of(transport), &want);
    }

    #[rstest]
    #[case::cap(Reason::Cap, 1)]
    #[case::draining(Reason::Draining, 2)]
    #[case::key_cap(Reason::KeyCap, 3)]
    #[case::anonymous_cap(Reason::AnonymousCap, 4)]
    fn per_reason_of(#[case] reason: Reason, #[case] want: u8) {
        let values = PerReason {
            cap: 1,
            draining: 2,
            key_cap: 3,
            anonymous_cap: 4,
        };
        assert_eq!(values.of(reason), &want);
    }

    #[rstest]
    #[case::one_value_is_in_the_range(1, false)]
    #[case::many_values_are_in_the_range_and_differ(1000, true)]
    fn random_jitter(#[case] calls: usize, #[case] differ: bool) {
        let next = semaffore_stream::limiter::random_jitter();
        let values: Vec<f64> = std::iter::repeat_with(next).take(calls).collect();
        assert!(values.iter().all(|value| (0.0..=1.0).contains(value)));
        let varied = values
            .windows(2)
            .any(|pair| pair[0].total_cmp(&pair[1]).is_ne());
        assert_eq!(varied, differ);
    }

    #[rstest]
    #[case::no_limit(Caps::default())]
    #[case::every_limit(Caps {
        max: Some(3),
        per_key: Some(2),
        anonymous: Some(1),
        reconnect_min: Duration::from_secs(1),
        reconnect_max: Duration::from_secs(2),
    })]
    fn new(#[case] want: Caps) {
        let limiter = limiter_with(want, fixed(0.0));
        assert_eq!(
            (limiter.caps(), limiter.open(), limiter.stats()),
            (want, 0, Stats::default())
        );
    }

    /// The window in milliseconds, the jitter and the delay in microseconds.
    #[rstest]
    #[case::no_window((0, 0), 0.9, 0)]
    #[case::the_start((1000, 15_000), 0.0, 1_000_000)]
    #[case::the_middle((1000, 15_000), 0.5, 8_000_000)]
    #[case::the_end((1000, 15_000), 1.0, 15_000_000)]
    #[case::cut_to_the_millisecond((0, 1), 0.9, 0)]
    #[case::a_shortest_delay_over_the_longest((5000, 1000), 0.0, 1_000_000)]
    #[case::a_source_below_zero((1000, 5000), -3.0, 1_000_000)]
    #[case::a_source_above_one((1000, 5000), 9.0, 5_000_000)]
    #[case::a_source_that_gives_no_number((1000, 5000), f64::NAN, 1_000_000)]
    fn reconnect_delay(#[case] window: (u64, u64), #[case] jitter: f64, #[case] want: u128) {
        let limiter = windowed(window, jitter);
        assert_eq!(limiter.reconnect_delay().as_micros(), want);
    }

    fn windowed(window: (u64, u64), jitter: f64) -> Arc<Limiter> {
        let caps = Caps {
            reconnect_min: Duration::from_millis(window.0),
            reconnect_max: Duration::from_millis(window.1),
            ..Caps::default()
        };
        limiter_with(caps, fixed(jitter))
    }

    /// `TestLimiter_RetryAfter`: the window in milliseconds, the jitter and the seconds told.
    #[rstest]
    #[case::the_start_of_the_window((1000, 15_000), 0.0, 1)]
    #[case::the_middle_of_the_window((1000, 15_000), 0.5, 8)]
    #[case::the_end_of_the_window((1000, 15_000), 0.999_999, 15)]
    #[case::whole_seconds_round_up((1000, 2500), 0.9, 3)]
    #[case::a_window_without_a_whole_second_rounds_up_past_its_upper_bound((1500, 1500), 0.5, 2)]
    #[case::a_window_that_is_off_says_one_second((0, 0), 0.9, 1)]
    #[case::a_source_above_one_stays_in_the_window((1000, 5000), 9.0, 5)]
    fn retry_after(#[case] window: (u64, u64), #[case] jitter: f64, #[case] want: u64) {
        assert_eq!(windowed(window, jitter).retry_after(), want);
    }

    /// `count` streams with no share of their own.
    fn streams(limiter: &Arc<Limiter>, count: usize) -> Vec<Slot> {
        (0..count)
            .map(|_| {
                limiter
                    .acquire(Transport::Sse, Caller::Unscoped)
                    .expect("open")
            })
            .collect()
    }

    #[rstest]
    #[case::none(0, 0, 0)]
    #[case::each_stream_counts(3, 0, 3)]
    #[case::a_released_stream_does_not(3, 2, 1)]
    fn open(#[case] taken: usize, #[case] released: usize, #[case] want: u64) {
        let limiter = limiter("{}");
        let slots = streams(&limiter, taken);
        slots.iter().take(released).for_each(Slot::release);
        assert_eq!(limiter.open(), want);
    }

    /// What a row does before it looks at the first stream of two.
    #[derive(Clone, Copy)]
    enum Told {
        Nothing,
        ReleaseIt,
        ReleaseTheOther,
        EndAll,
    }

    fn tell(limiter: &Limiter, slots: &[Slot], told: Told) {
        match told {
            Told::Nothing => {}
            Told::ReleaseIt => slots[0].release(),
            Told::ReleaseTheOther => slots[1].release(),
            Told::EndAll => limiter.end_all(),
        }
    }

    #[rstest]
    #[case::an_open_stream(Told::Nothing, false)]
    #[case::a_released_stream(Told::ReleaseIt, true)]
    #[case::another_stream_is_released(Told::ReleaseTheOther, false)]
    #[case::every_stream_is_ended(Told::EndAll, true)]
    fn is_ending(#[case] told: Told, #[case] want: bool) {
        let limiter = limiter("{}");
        let slots = streams(&limiter, 2);
        tell(&limiter, &slots, told);
        assert_eq!(slots[0].is_ending(), want);
    }

    /// The end of a stream as a task that waits for it sees it, and as one that asks later does.
    fn waits_and_asks(told: Told) -> (Option<()>, Option<()>, Option<()>) {
        let limiter = limiter("{}");
        let slots = streams(&limiter, 2);
        let mut waits = Box::pin(slots[0].ended());
        let before = waits.as_mut().now_or_never();
        tell(&limiter, &slots, told);
        (
            before,
            waits.now_or_never(),
            slots[0].ended().now_or_never(),
        )
    }

    enum Ended {
        By(Told, bool),
        ByTheDrain,
    }

    #[rstest]
    #[case::an_open_stream_waits_on(Ended::By(Told::Nothing, false))]
    #[case::its_release_ends_it(Ended::By(Told::ReleaseIt, true))]
    #[case::the_release_of_another_does_not(Ended::By(Told::ReleaseTheOther, false))]
    #[case::end_all_ends_it(Ended::By(Told::EndAll, true))]
    #[case::the_drain_ends_a_stream_that_waits_and_one_that_asks_later(Ended::ByTheDrain)]
    #[tokio::test]
    async fn ended(#[case] row: Ended) {
        match row {
            Ended::By(told, over) => {
                let after = over.then_some(());
                assert_eq!(waits_and_asks(told), (None, after, after));
            }
            Ended::ByTheDrain => the_drain_ends_a_stream_that_waits_and_one_that_asks_later().await,
        }
    }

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

    /// What happens at a wait of the drain, and the streams left open after it.
    #[derive(Clone, Copy)]
    struct During {
        release_on: usize,
        hang_on: usize,
        open: u64,
    }

    /// Nothing happens: every stream stays open until its holder ends it.
    const fn untouched(open: u64) -> During {
        During {
            release_on: 0,
            hang_on: 0,
            open,
        }
    }

    fn the_drain_spreads_the_ends(
        window: u64,
        jitters: &[f64],
        streams: usize,
        want: &[(u64, usize)],
        during: During,
    ) {
        let During {
            release_on,
            hang_on,
            open: want_open,
        } = during;
        let next = AtomicUsize::new(0);
        let jitters = jitters.to_vec();
        let limiter = limiter_with(
            Caps::default(),
            Box::new(move || {
                let at = next
                    .fetch_add(1, Ordering::Relaxed)
                    .checked_rem(jitters.len());
                jitters[at.expect("a jitter")]
            }),
        );
        let script = Script {
            slots: (0..streams)
                .map(|_| {
                    Arc::new(
                        limiter
                            .acquire(Transport::Sse, Caller::Unscoped)
                            .expect("open"),
                    )
                })
                .collect(),
            release_on,
            hang_on,
            seen: Mutex::default(),
        };
        let ended = limiter
            .drain(Duration::from_secs(window), &script)
            .now_or_never();
        assert_eq!(ended.is_none(), hang_on > 0);
        let seen: Vec<(u64, usize)> = script
            .seen
            .lock()
            .expect("no panic")
            .iter()
            .map(|(delay, ending)| (delay.as_secs(), *ending))
            .collect();
        assert_eq!(seen, want);
        assert_eq!(limiter.open(), want_open);
        let late = limiter.acquire(Transport::Sse, Caller::Unscoped);
        assert_eq!(late.err(), Some(Reason::Draining));
    }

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

    enum Drain<'a> {
        Spread(u64, &'a [f64], usize, &'a [(u64, usize)], During),
        AsksWhileStarting,
    }

    /// `TestLimiter_Drain`. The wait that fails in Go is a wait that does not end here: the caller drops the drain.
    #[rstest]
    #[case::one_stream_closes_at_its_moment_and_the_rest_of_the_window_is_waited(Drain::Spread(8, &[0.25], 1, &[(2, 0), (6, 1)], untouched(1)))]
    #[case::a_stream_that_ends_by_itself_during_the_drain_is_not_closed_twice(Drain::Spread(8, &[0.5], 1, &[(4, 0), (4, 1)], During { release_on: 1, ..untouched(0) }))]
    #[case::the_streams_close_one_by_one_and_the_waits_add_up_to_the_window(Drain::Spread(8, &[0.5, 0.25, 0.75], 3, &[(2, 0), (2, 1), (2, 2), (2, 3)], untouched(3)))]
    #[case::streams_with_the_same_moment_close_together(Drain::Spread(10, &[0.5], 2, &[(5, 0), (0, 1), (5, 2)], untouched(2)))]
    #[case::no_stream_the_one_wait_is_the_window(Drain::Spread(4, &[0.0], 0, &[(4, 0)], untouched(0)))]
    #[case::a_window_of_zero_closes_nothing_and_waits_for_nothing(Drain::Spread(0, &[0.0], 2, &[], untouched(2)))]
    #[case::a_drain_that_is_given_up_stops_its_schedule(Drain::Spread(8, &[0.5, 0.25], 2, &[(2, 0), (2, 1)], During { hang_on: 2, ..untouched(2) }))]
    #[case::a_source_outside_0_1_stays_inside_the_window(Drain::Spread(4, &[7.0, -3.0], 2, &[(0, 0), (4, 1), (0, 2)], untouched(2)))]
    #[case::streams_that_ask_while_the_drain_starts_are_refused_or_told_to_end(
        Drain::AsksWhileStarting
    )]
    fn drain(#[case] row: Drain<'_>) {
        match row {
            Drain::Spread(window, jitters, streams, want, during) => {
                the_drain_spreads_the_ends(window, jitters, streams, want, during);
            }
            Drain::AsksWhileStarting => {
                streams_that_ask_while_the_drain_starts_are_refused_or_told_to_end();
            }
        }
    }

    /// Without a delay the streams end together.
    #[rstest]
    #[case::end_all_ends_every_stream_at_once_and_refuses_new_ones(3)]
    #[case::no_stream_is_open(0)]
    fn end_all(#[case] count: usize) {
        let limiter = limiter("maxConnections: 9");
        let slots = streams(&limiter, count);
        limiter.end_all();
        assert!(slots.iter().all(Slot::is_ending));
        assert_eq!(
            limiter.open(),
            u64::try_from(count).expect("small"),
            "the slots stay until the streams have ended"
        );
        let late = limiter.acquire(Transport::Sse, Caller::Unscoped);
        assert_eq!(late.err(), Some(Reason::Draining));
    }

    fn every_stream_gives_its_share_back() {
        let limiter = limiter("maxConnections: 8");
        let (a, b) = (decoded(KEY_A), decoded(KEY_B));
        let callers = [
            Caller::Keyed(&a),
            Caller::Keyed(&b),
            Caller::Anonymous,
            Caller::Unscoped,
        ];
        for round in 0_usize..1000 {
            let slot = limiter
                .acquire(
                    Transport::WebSocket,
                    callers[round.checked_rem(callers.len()).unwrap()],
                )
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

    fn a_released_slot_is_free_once(
        releases: usize,
        slotted: Slotted,
        want: (u64, bool, Option<Reason>),
    ) {
        let limiter = limiter("maxConnections: 1");
        let slot = limiter
            .acquire(Transport::Sse, Caller::Unscoped)
            .expect("open");
        for _ in 0..releases {
            slot.release();
        }
        let ending = slot.is_ending();
        let dropped = matches!(slotted, Slotted::Dropped);
        let kept = (!dropped).then_some(slot);
        let open = limiter.open();
        let next = limiter.acquire(Transport::WebSocket, Caller::Unscoped);
        let ended = ending || dropped;
        assert_eq!((open, ended, next.err()), want);
        drop(kept);
        assert_eq!(limiter.open(), 0);
    }

    /// What becomes of the slot after its releases.
    #[derive(Clone, Copy)]
    enum Slotted {
        Kept,
        Dropped,
    }

    enum Release {
        Slot(usize, Slotted, (u64, bool, Option<Reason>)),
        EveryStream,
    }

    #[rstest]
    #[case::the_slot_is_free_for_the_next_stream(Release::Slot(1, Slotted::Kept, (0, true, None)))]
    #[case::a_second_release_counts_once(Release::Slot(3, Slotted::Kept, (0, true, None)))]
    #[case::a_release_and_the_drop_count_once(Release::Slot(1, Slotted::Dropped, (0, true, None)))]
    #[case::the_drop_alone_gives_it_back(Release::Slot(0, Slotted::Dropped, (0, true, None)))]
    #[case::no_release_keeps_the_slot(Release::Slot(0, Slotted::Kept, (1, false, Some(Reason::Cap))))]
    #[case::every_stream_gives_its_share_back(Release::EveryStream)]
    fn release(#[case] row: Release) {
        match row {
            Release::Slot(releases, slotted, want) => {
                a_released_slot_is_free_once(releases, slotted, want);
            }
            Release::EveryStream => every_stream_gives_its_share_back(),
        }
    }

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

    #[rstest]
    #[case::each_transport_and_reason_has_its_own_count(true)]
    #[case::nothing_was_asked(false)]
    fn stats(#[case] asked: bool) {
        if asked {
            each_transport_and_reason_has_its_own_count();
        } else {
            assert_eq!(limiter("{}").stats(), Stats::default());
        }
    }
}
