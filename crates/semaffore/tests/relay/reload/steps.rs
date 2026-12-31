//! The rows of the reload tables: what is done to the bucket, when a pass runs, and what is seen then.

use std::collections::BTreeMap;
use std::sync::Arc;
use std::sync::atomic::Ordering;

use semaffore_core::{Readiness, Registry, SegmentSetup, SetSource, Source, Status, Store};
use semaffore_loader::{Loader, LoaderConfig};
use semaffore_testhelpers::{LogCapture, ManualTicker, MemoryStore, Steps, capture_logs};

use super::{KEY, Mem, NOT_FAILING, Rig, defines_beta, held, rig_over, segments_rig, value_in};
use crate::TOLD;

/// The loader of a row.
#[derive(Clone, Copy)]
pub(super) enum Start {
    /// Flag set files below `sets/`.
    Plain,
    /// As `Plain`, with segments and no store.
    Segments,
    /// As `Plain`, with the connection `other` of a type this relay cannot use.
    Unusable,
    /// As `Segments`, with the store `c` that denies the metadata read of the segment `sa`.
    Denied,
}

/// What a row does, or sees.
pub(super) enum Step {
    Put(&'static str, String),
    Delete(&'static str),
    Pass,
    /// Listings are stopped as the request limit does.
    Refuse(bool),
    /// The listing of one prefix fails, or none.
    FailList(Option<&'static str>),
    /// The read of a key fails.
    Down(&'static str),
    /// Every read that was failing works again.
    Up,
    /// The store denies the read of a key, or of none.
    Deny(Option<&'static str>),
    /// A key that the listing shows and whose read finds no object (`false`) or an empty one (`true`).
    Vanish(Option<(&'static str, bool)>),
    /// The request limit refuses the read of a key, or of none.
    Throttle(Option<&'static str>),
    /// Keep the object of a key as it is now.
    Save(&'static str),
    /// Put the kept object back, with its version.
    Restore,
    /// Each entry is observed, and what is observed is compared whole.
    See(Vec<Obs>),
}

/// One thing a row sees; the expected value is written in place.
#[derive(Clone, Debug, PartialEq)]
pub(super) enum Obs {
    /// The value of a flag under the key of the rows.
    Flag(&'static str, Option<i64>),
    /// The value of a flag under another key.
    Under(String, &'static str, Option<i64>),
    /// The number of flags a key serves.
    Flags(&'static str, Option<usize>),
    Served(bool),
    Ready(Readiness),
    /// Whether the segment `beta` is defined.
    Beta(bool),
    Defines(&'static str, bool),
    /// Lines that say a file is not usable.
    Told(usize),
    /// Lines that hold the text.
    Lines(&'static str, usize),
    Logged(&'static str, bool),
    Held(usize, usize, usize),
    /// Failures of the last pass.
    Failures(usize),
    /// `kept_previous` of each invalid flag set file of the report that is `sets/s.yaml`.
    KeptPrevious(Vec<bool>),
    MetaCalls(u64),
}

/// The word of `Readiness::Ready`.
pub(super) fn ready(word: &'static str) -> Step {
    Step::See(vec![Obs::Ready(Readiness::Ready(word))])
}

pub(super) fn put(key: &'static str, body: impl Into<String>) -> Step {
    Step::Put(key, body.into())
}

struct Run {
    mem: Arc<Mem>,
    rig: Rig,
    sink: LogCapture,
    store: Option<Arc<MemoryStore>>,
    failures: usize,
    saved: Option<(&'static str, (u64, Vec<u8>))>,
}

fn unusable_rig(mem: &Arc<Mem>) -> Rig {
    let source: Arc<dyn Source> = Arc::<Mem>::clone(mem);
    let cfg = LoaderConfig {
        unusable: BTreeMap::from([("other".to_owned(), "redis".to_owned())]),
        set_sources: vec![SetSource {
            connection: "mem".to_owned(),
            prefix: "sets/".to_owned(),
        }],
        default_set: None,
    };
    let registry = Arc::new(Registry::default());
    let status = Arc::new(Status::new());
    let loader = Steps::new(Loader::new(
        cfg,
        BTreeMap::from([("mem".to_owned(), source)]),
        Arc::clone(&registry),
        Arc::clone(&status),
    ));
    Rig {
        loader,
        registry,
        status,
    }
}

fn denied_rig(mem: &Arc<Mem>) -> (Rig, Arc<MemoryStore>) {
    let store = Arc::new(MemoryStore::new());
    store.put_meta(
        &semaffore_core::meta_key("", "sa"),
        semaffore_core::MetaRead::Denied,
    );
    let mut rig = rig_over(mem);
    let shared: Arc<dyn Store> = Arc::<MemoryStore>::clone(&store);
    rig.loader = rig.loader.with(|loader| {
        loader.with_segments(SegmentSetup {
            call: semaffore_core::CallBound::default(),
            states: semaffore_core::ConnStates::default(),
            stores: BTreeMap::from([("c".to_owned(), shared)]),
            prefixes: BTreeMap::new(),
            clock: Arc::new(ManualTicker::default()),
            lru: None,
            max_id: 0,
            normalize: semaffore_core::Normalize::None,
        })
    });
    (rig, store)
}

impl Run {
    async fn see(&self, want: &Obs) -> Obs {
        let rig = &self.rig;
        let resolve = |key: &str| rig.registry.load().resolve(key);
        match want {
            Obs::Flag(flag, _) => Obs::Flag(flag, value_in(rig, KEY, flag).await),
            Obs::Under(key, flag, _) => {
                Obs::Under(key.clone(), flag, value_in(rig, key, flag).await)
            }
            Obs::Flags(key, _) => Obs::Flags(key, resolve(key).map(|s| s.flags.len())),
            Obs::Served(_) => Obs::Served(resolve(KEY).is_some()),
            Obs::Ready(_) => Obs::Ready(rig.status.readiness()),
            Obs::Beta(_) => Obs::Beta(defines_beta(rig)),
            Obs::Defines(name, _) => Obs::Defines(
                name,
                resolve(KEY)
                    .and_then(|s| s.segments.clone())
                    .is_some_and(|h| h.0.defines(name)),
            ),
            Obs::Told(_) => Obs::Told(self.sink.lines_with(TOLD)),
            Obs::Lines(needle, _) => Obs::Lines(needle, self.sink.lines_with(needle)),
            Obs::Logged(needle, _) => Obs::Logged(
                needle,
                self.sink.text().replace("\\\"", "\"").contains(needle),
            ),
            Obs::Held(..) => {
                let (files, providers, lists) = held(rig);
                Obs::Held(files, providers, lists)
            }
            Obs::Failures(_) => Obs::Failures(self.failures),
            Obs::KeptPrevious(_) => Obs::KeptPrevious(
                rig.status
                    .report()
                    .place
                    .invalid
                    .iter()
                    .filter(|file| file.file.ends_with("sets/s.yaml"))
                    .map(|file| file.kept_previous)
                    .collect(),
            ),
            Obs::MetaCalls(_) => Obs::MetaCalls(self.store.as_ref().unwrap().meta_calls()),
        }
    }

    async fn step(&mut self, step: Step, at: usize) {
        let mem = &self.mem;
        match step {
            Step::Put(key, body) => mem.put(key, &body),
            Step::Delete(key) => mem.delete(key),
            Step::Pass => self.failures = self.rig.loader.pass().await.failures,
            Step::Refuse(on) => mem.refuse_list.store(on, Ordering::SeqCst),
            Step::FailList(prefix) => {
                *mem.fail_prefix.lock().unwrap() = prefix.map(str::to_owned);
            }
            Step::Down(key) => {
                mem.down.lock().unwrap().insert(key.to_owned());
            }
            Step::Up => mem.down.lock().unwrap().clear(),
            Step::Deny(key) => *mem.denied.lock().unwrap() = key,
            Step::Vanish(gone) => *mem.vanished.lock().unwrap() = gone,
            Step::Throttle(key) => *mem.throttled.lock().unwrap() = key.map(str::to_owned),
            Step::Save(key) => {
                let object = mem.files.lock().unwrap().get(key).cloned().unwrap();
                self.saved = Some((key, object));
            }
            Step::Restore => {
                let (key, object) = self.saved.take().unwrap();
                mem.files.lock().unwrap().insert(key.to_owned(), object);
            }
            Step::See(want) => {
                let mut got = Vec::with_capacity(want.len());
                for entry in &want {
                    got.push(self.see(entry).await);
                }
                assert_eq!(got, want, "step {at}: {}", self.sink.text());
            }
        }
    }
}

/// Put `files` in a bucket, build the loader of `start`, and take the steps in order. No pass runs that is not a step.
pub(super) async fn run(start: Start, files: Vec<(&'static str, String)>, steps: Vec<Step>) {
    let sink = capture_logs();
    let mem = Arc::new(Mem::default());
    for (key, body) in &files {
        mem.put(key, body);
    }
    let mut store = None;
    let rig = match start {
        Start::Plain => rig_over(&mem),
        Start::Segments => segments_rig(&mem),
        Start::Unusable => unusable_rig(&mem),
        Start::Denied => {
            let (rig, shared) = denied_rig(&mem);
            store = Some(shared);
            rig
        }
    };
    let mut run = Run {
        mem,
        rig,
        sink,
        store,
        failures: 0,
        saved: None,
    };
    for (at, step) in steps.into_iter().enumerate() {
        run.step(step, at).await;
    }
}

/// Lines that say a failing file is not failing any more.
pub(super) fn recovered(lines: usize) -> Obs {
    Obs::Lines(NOT_FAILING, lines)
}
