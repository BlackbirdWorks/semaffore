//! A request that counts beside the takes of the drain.

use std::sync::Arc;

use loom::thread;
use semaffore_claims::UsageSlot;

/// No use is lost or taken twice, and the take that has a use has its time.
#[test]
fn a_use_is_taken_once_with_its_time() {
    loom::model(|| {
        let slot = Arc::new(UsageSlot::default());
        let request = {
            let slot = Arc::clone(&slot);
            thread::spawn(move || slot.add(1, 5))
        };
        let first = slot.take(0);
        let second = slot.take(first.1);
        request.join().unwrap();
        let third = slot.take(second.1);
        let takes = [first, second, third];
        assert_eq!(takes.iter().map(|take| take.0).sum::<i64>(), 1);
        assert!(
            takes
                .iter()
                .filter(|take| take.0 > 0)
                .all(|take| take.1 == 5)
        );
    });
}

/// Of the uses of two requests none is lost.
#[test]
fn uses_of_two_requests_are_all_taken() {
    loom::model(|| {
        let slot = Arc::new(UsageSlot::default());
        let requests = [1, 2].map(|now| {
            let slot = Arc::clone(&slot);
            thread::spawn(move || slot.add(1, now))
        });
        let first = slot.take(0);
        for request in requests {
            request.join().unwrap();
        }
        let second = slot.take(first.1);
        assert_eq!(first.0 + second.0, 2);
    });
}

/// A request that is slower than a later one does not make the takes lose the later time, also when the take between
/// them had nothing to report.
#[test]
fn the_latest_use_is_in_a_take_that_reports() {
    loom::model(|| {
        let slot = Arc::new(UsageSlot::default());
        let requests = [2, 1].map(|now| {
            let slot = Arc::clone(&slot);
            thread::spawn(move || slot.add(1, now))
        });
        let first = slot.take(0);
        let second = slot.take(first.1);
        for request in requests {
            request.join().unwrap();
        }
        let third = slot.take(second.1);
        let latest = [first, second, third]
            .into_iter()
            .filter(|take| take.0 > 0)
            .map(|take| take.1)
            .max();
        assert_eq!(latest, Some(2));
    });
}
