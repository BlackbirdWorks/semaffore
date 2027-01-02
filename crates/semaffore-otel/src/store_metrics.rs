//! What the segment stores and the usage export count, as metrics. As the rest of the state of the relay, each value is
//! read when the metrics are exported.

use std::sync::Arc;

use opentelemetry::KeyValue;
use opentelemetry::metrics::Meter;
use semaffore_core::{
    Bindings, ConnStates, ConnectionCounts, ExporterStatus, Registry, Segments, Status, Store,
    Stores,
};

use crate::relay_metrics::{CONNECTION, segment_counts};

const COMMAND: &str = "semaphore.segment.command";
const KIND: &str = "semaphore.segment.kind";

type StoreValue = fn(&dyn Store) -> u64;
type GaugeValue = fn(&dyn Store) -> Option<u64>;
type ConnectionValue = fn(&ConnectionCounts) -> u64;
type FlusherValue = fn(&dyn ExporterStatus) -> u64;

/// Name, unit and description of an instrument.
type Named = (&'static str, &'static str, &'static str);

fn wide(count: usize) -> u64 {
    u64::try_from(count).unwrap_or(u64::MAX)
}

fn of_connection(connection: String) -> [KeyValue; 1] {
    [KeyValue::new(CONNECTION, connection)]
}

/// One series for each store, by the name of its connection.
pub(crate) fn observe(meter: &Meter, stores: &Stores) {
    let counters: [(Named, StoreValue); 3] = [
        (
            (
                "semaffore.segment.lookup.sends",
                "{send}",
                "Sends of lookup calls to the store; on a cluster one call makes several",
            ),
            |store| store.lookup_sends(),
        ),
        (
            (
                "semaffore.segment.lookup.retries",
                "{send}",
                "Sends of lookup calls made again after a failed one",
            ),
            |store| store.lookup_retries(),
        ),
        (
            (
                "semaffore.segment.transaction.tries",
                "{try}",
                "Ended tries of a transaction that the store had refused",
            ),
            |store| store.transaction_tries(),
        ),
    ];
    for ((name, unit, description), value) in counters {
        let stores = stores.clone();
        meter
            .u64_observable_counter(name)
            .with_unit(unit)
            .with_description(description)
            .with_callback(move |observer| {
                for (connection, store) in &stores.0 {
                    observer.observe(value(store.as_ref()), &of_connection(connection.clone()));
                }
            })
            .build();
    }
    let gauges: [(Named, GaugeValue); 2] = [
        (
            (
                "semaffore.segment.transaction.enabled",
                "1",
                "1 while lookups run in a transaction, 0 after the store refused it; no series when configuration turned it off",
            ),
            |store| store.transaction_enabled().map(u64::from),
        ),
        (
            (
                "semaffore.segment.node_clients.remaking",
                "{client}",
                "Clients of cluster nodes that are being made again",
            ),
            |store| Some(wide(store.node_remakes_running())),
        ),
    ];
    for ((name, unit, description), value) in gauges {
        let stores = stores.clone();
        meter
            .u64_observable_gauge(name)
            .with_unit(unit)
            .with_description(description)
            .with_callback(move |observer| {
                // a store with no value has no series
                for (connection, store) in &stores.0 {
                    if let Some(value) = value(store.as_ref()) {
                        observer.observe(value, &of_connection(connection.clone()));
                    }
                }
            })
            .build();
    }
}

/// The store calls of each connection and what is held in memory.
pub(crate) fn segments(meter: &Meter, registry: &Arc<Registry>) {
    store_calls(meter, registry);
    commands(meter, registry);
    cache_entries(meter, registry);
    lookups_in_flight(meter, registry);
    held(meter, registry);
}

fn store_calls(meter: &Meter, registry: &Arc<Registry>) {
    let counters: [(Named, ConnectionValue); 3] = [
        (
            (
                "semaffore.segment.round_trips",
                "{call}",
                "Store calls made for lookups",
            ),
            |counts| counts.calls.round_trips,
        ),
        (
            (
                "semaffore.segment.snapshot.loads",
                "{load}",
                "Snapshot segment sets read from the store",
            ),
            |counts| counts.calls.snapshot_loads,
        ),
        (
            (
                "semaffore.segment.metadata.reads",
                "{read}",
                "Reads of the metadata of the segments of a connection",
            ),
            |counts| counts.calls.meta_reads,
        ),
    ];
    for ((name, unit, description), value) in counters {
        let registry = Arc::clone(registry);
        meter
            .u64_observable_counter(name)
            .with_unit(unit)
            .with_description(description)
            .with_callback(move |observer| {
                for (connection, counts) in segment_counts(&registry) {
                    observer.observe(value(&counts), &of_connection(connection));
                }
            })
            .build();
    }
}

fn commands(meter: &Meter, registry: &Arc<Registry>) {
    let registry = Arc::clone(registry);
    meter
        .u64_observable_counter("semaffore.segment.commands")
        .with_unit("{command}")
        .with_description("Commands of the lookup calls, by kind")
        .with_callback(move |observer| {
            for (connection, counts) in segment_counts(&registry) {
                for (command, count) in [
                    ("smismember", counts.calls.members_commands),
                    ("exists", counts.calls.exists_commands),
                ] {
                    observer.observe(
                        count,
                        &[
                            KeyValue::new(CONNECTION, connection.clone()),
                            KeyValue::new(COMMAND, command),
                        ],
                    );
                }
            }
        })
        .build();
}

/// What the flag sets that are served hold, a binding that several use counted once.
fn bindings(registry: &Registry) -> Bindings {
    let mut bindings = Bindings::default();
    let snapshot = registry.load();
    for set in snapshot.sets() {
        if let Some(handle) = &set.segments {
            bindings.add(&handle.0);
        }
    }
    bindings
}

/// What `read` makes of the segments of the flag sets that are served.
fn of_segments<T>(
    registry: &Registry,
    read: impl FnOnce(&mut dyn Iterator<Item = &Segments>) -> T,
) -> T {
    let snapshot = registry.load();
    let sets = snapshot.sets().filter_map(|set| set.segments.as_ref());
    read(&mut sets.map(|handle| handle.0.as_ref()))
}

fn cache_entries(meter: &Meter, registry: &Arc<Registry>) {
    let registry = Arc::clone(registry);
    meter
        .u64_observable_gauge("semaffore.segment.cache.entries")
        .with_unit("{entry}")
        .with_description("Lookup answers held in memory")
        .with_callback(move |observer| {
            let entries = of_segments(&registry, |sets| Bindings::cache_entries(sets));
            for (connection, count) in entries {
                observer.observe(wide(count), &of_connection(connection));
            }
        })
        .build();
}

fn lookups_in_flight(meter: &Meter, registry: &Arc<Registry>) {
    let registry = Arc::clone(registry);
    meter
        .u64_observable_gauge("semaffore.segment.lookups.in_flight")
        .with_unit("{lookup}")
        .with_description("Ids of lookup segments whose store call runs now")
        .with_callback(move |observer| {
            let running = of_segments(&registry, |sets| Bindings::lookups_in_flight(sets));
            for (connection, count) in running {
                observer.observe(wide(count), &of_connection(connection));
            }
        })
        .build();
}

/// The members and sets, which have no connection of their own.
fn held(meter: &Meter, registry: &Arc<Registry>) {
    let read = Arc::clone(registry);
    meter
        .u64_observable_gauge("semaffore.segment.members.held")
        .with_unit("{member}")
        .with_description("Segment members held in memory, by where they come from")
        .with_callback(move |observer| {
            let written = of_segments(&read, |sets| Bindings::static_members(sets));
            let stored = bindings(&read).held_members();
            for (kind, count) in [("static", written), ("dynamic", stored)] {
                observer.observe(wide(count), &[KeyValue::new(KIND, kind)]);
            }
        })
        .build();
    let read = Arc::clone(registry);
    meter
        .u64_observable_gauge("semaffore.segment.snapshot.sets")
        .with_unit("{set}")
        .with_description("Snapshot segment sets in memory, replaced ones that are still held too")
        .with_callback(move |observer| {
            let sets = of_segments(&read, |sets| Bindings::snapshot_sets(sets));
            observer.observe(wide(sets), &[]);
        })
        .build();
}

/// The member lists, counted by the states of the connections: a reload keeps them, whatever it leaves served.
pub(crate) fn member_lists(meter: &Meter, states: &ConnStates) {
    let states = states.clone();
    meter
        .u64_observable_counter("semaffore.segment.inline.lists")
        .with_unit("{list}")
        .with_description("Member lists written into rules that clients evaluate")
        .with_callback(move |observer| {
            observer.observe(states.member_lists(), &[]);
        })
        .build();
}

/// The counters of each usage exporter that no other metric tells.
pub(crate) fn usage(meter: &Meter, status: &Arc<Status>) {
    let counters: [(Named, FlusherValue); 3] = [
        (
            (
                "semaffore.usage.flushes",
                "{flush}",
                "Flush passes, also those with nothing to write",
            ),
            |flusher| flusher.counts().flushes,
        ),
        (
            ("semaffore.usage.chunks", "{chunk}", "Chunks the store took"),
            |flusher| flusher.counts().chunks,
        ),
        (
            (
                "semaffore.usage.refused_read_only",
                "{flush}",
                "Flushes that the store refused as read-only",
            ),
            |flusher| flusher.counts().read_only,
        ),
    ];
    for ((name, unit, description), value) in counters {
        let read = Arc::clone(status);
        meter
            .u64_observable_counter(name)
            .with_unit(unit)
            .with_description(description)
            .with_callback(move |observer| {
                for flusher in read.exporters() {
                    observer.observe(value(flusher.as_ref()), &of_exporter(flusher.as_ref()));
                }
            })
            .build();
    }
    let read = Arc::clone(status);
    meter
        .u64_observable_gauge("semaffore.usage.open_attempts")
        .with_unit("{write}")
        .with_description("Writes with a lost answer that are not yet settled")
        .with_callback(move |observer| {
            for flusher in read.exporters() {
                observer.observe(
                    wide(flusher.open_attempts()),
                    &of_exporter(flusher.as_ref()),
                );
            }
        })
        .build();
}

fn of_exporter(flusher: &dyn ExporterStatus) -> [KeyValue; 2] {
    let state = flusher.state();
    [
        KeyValue::new("semaphore.exporter.name", state.name),
        KeyValue::new("semaphore.exporter.kind", state.kind),
    ]
}
