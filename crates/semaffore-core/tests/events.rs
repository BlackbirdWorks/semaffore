//! The events of clients on their way to the exporters. `EventSink` is a port the caller implements and has no table.

use std::sync::Arc;

use rstest::rstest;
use semaffore_core::{
    ClientEvent, EventCounts, EventIntake, EventKind, EventSink, FeatureEvent, Handed,
    MAX_STRING_BYTES, TrackingEvent,
};

/// An exporter of the kinds given, with room or without.
struct Sink {
    takes: EventKind,
    room: bool,
}

impl EventSink for Sink {
    fn takes(&self, kind: EventKind) -> bool {
        kind == self.takes
    }

    fn accept(&self, _: ClientEvent) -> bool {
        self.room
    }
}

fn intake(room: bool) -> EventIntake {
    EventIntake::new(Arc::new(Sink {
        takes: EventKind::Tracking,
        room,
    }))
}

fn tracking(length: usize) -> ClientEvent {
    ClientEvent::Tracking(Box::new(TrackingEvent {
        key: "k".repeat(length),
        ..TrackingEvent::default()
    }))
}

fn feature(length: usize) -> ClientEvent {
    ClientEvent::Feature(Box::new(FeatureEvent {
        key: "k".repeat(length),
        ..FeatureEvent::default()
    }))
}

#[rstest]
#[case::a_feature(feature(1), EventKind::Feature)]
#[case::a_tracking(tracking(1), EventKind::Tracking)]
fn kind(#[case] event: ClientEvent, #[case] want: EventKind) {
    assert_eq!(event.kind(), want);
}

#[rstest]
#[case::a_feature_at_the_bound(feature(MAX_STRING_BYTES), true)]
#[case::a_feature_over_it(feature(MAX_STRING_BYTES + 1), false)]
#[case::a_tracking_at_the_bound(tracking(MAX_STRING_BYTES), true)]
#[case::a_tracking_over_it(tracking(MAX_STRING_BYTES + 1), false)]
fn within_bounds(#[case] event: ClientEvent, #[case] want: bool) {
    assert_eq!(event.within_bounds(), want);
}

#[rstest]
#[case::its_kind(EventKind::Tracking, true)]
#[case::another_kind(EventKind::Feature, false)]
fn new(#[case] kind: EventKind, #[case] want: bool) {
    assert_eq!(intake(true).takes(kind), want);
}

#[rstest]
#[case::no_exporter(EventIntake::default(), false)]
#[case::an_exporter_of_the_kind(intake(true), true)]
fn takes(#[case] intake: EventIntake, #[case] want: bool) {
    assert_eq!(intake.takes(EventKind::Tracking), want);
}

#[rstest]
#[case::taken(intake(true), tracking(1), Handed::Taken, (1, 0))]
#[case::no_room(intake(false), tracking(1), Handed::Refused, (0, 0))]
#[case::no_exporter(EventIntake::default(), tracking(1), Handed::Refused, (0, 0))]
#[case::of_another_kind(intake(true), feature(1), Handed::Refused, (0, 0))]
#[case::over_a_bound(intake(true), tracking(MAX_STRING_BYTES + 1), Handed::Oversized, (0, 1))]
fn hand(
    #[case] intake: EventIntake,
    #[case] event: ClientEvent,
    #[case] want: Handed,
    #[case] counted: (u64, u64),
) {
    assert_eq!(intake.hand(event), want);
    let counts = intake.counts();
    assert_eq!((counts.ingested, counts.oversized), counted);
}

#[rstest]
#[case::once(1, (5, 2, 1))]
#[case::counts_add_up(2, (10, 4, 2))]
fn count(#[case] requests: usize, #[case] want: (u64, u64, u64)) {
    let intake = EventIntake::default();
    for _ in 0..requests {
        intake.count(5, 2, 1);
    }
    let counts = intake.counts();
    assert_eq!((counts.received, counts.invalid, counts.not_public), want);
}

#[rstest]
#[case::none(0)]
#[case::some(3)]
fn count_oversized(#[case] events: u64) {
    let intake = EventIntake::default();
    intake.count_oversized(events);
    assert_eq!(intake.counts().oversized, events);
}

#[rstest]
#[case::since_the_start(false, EventCounts::default())]
#[case::every_count_is_told(
    true,
    EventCounts { received: 5, ingested: 1, invalid: 2, oversized: 3, not_public: 1, ..EventCounts::default() }
)]
fn counts(#[case] used: bool, #[case] want: EventCounts) {
    let intake = intake(true);
    if used {
        assert_eq!(intake.hand(tracking(1)), Handed::Taken);
        intake.count(5, 2, 1);
        intake.count_oversized(3);
    }
    assert_eq!(intake.counts(), want);
}
