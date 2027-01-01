#![no_main]

//! Fuzz target for `semaffore_config::SegmentsDocument::from_yaml_noting` and what a segments file means (semaphore
//! `FuzzSegmentsDocument`): a document that validates is read the same from JSON, is built and answers, and its poll
//! interval is inside the documented bounds.

#[path = "../shared/aliases.rs"]
mod aliases;
#[path = "../shared/marker.rs"]
mod marker;

use std::collections::BTreeMap;
use std::collections::HashSet;
use std::sync::Arc;
use std::time::Duration;

use libfuzzer_sys::fuzz_target;
use semaffore_config::{
    Layout, MissingKey, Mode, SegmentDefinition, SegmentOnError, SegmentsDocument,
};
use semaffore_core::{
    CallBound, ConnStates, MAX_OBJECT_BYTES, Normalize, SegmentSetup, Store, SystemTicker, Trace,
};
use semaffore_rules::{SegmentLookup, SegmentState};
use semaffore_testhelpers::MemoryStore;
use serde_json::{Map, Value, json};

/// Work grows with the number of segments: a larger document is read and not built.
const MAX_BUILT: usize = 64;
/// The longest id a lookup takes by default is above this.
const MAX_ASKED_BYTES: usize = 256;

const fn mode(mode: Mode) -> &'static str {
    match mode {
        Mode::Snapshot => "snapshot",
        Mode::Lookup => "lookup",
    }
}

const fn layout(layout: Layout) -> &'static str {
    match layout {
        Layout::Set => "set",
        Layout::Keys => "keys",
    }
}

const fn missing(missing: MissingKey) -> &'static str {
    match missing {
        MissingKey::NotMember => "notMember",
        MissingKey::Unknown => "unknown",
    }
}

const fn on_error(on_error: SegmentOnError) -> &'static str {
    match on_error {
        SegmentOnError::NotMember => "notMember",
        SegmentOnError::Unknown => "unknown",
        SegmentOnError::Member => "member",
    }
}

fn written(def: &SegmentDefinition) -> Value {
    let span = |span: semaffore_config::Duration| format!("{}ns", span.get().as_nanos());
    let lru = def.lru.map(|lru| {
        object([
            ("maxEntries", lru.max_entries.map(Value::from)),
            ("shards", lru.shards.map(Value::from)),
            ("ttl", lru.ttl.map(|ttl| span(ttl).into())),
            ("negativeTtl", lru.negative_ttl.map(|ttl| span(ttl).into())),
            ("enabled", lru.enabled.map(Value::from)),
            ("hold", lru.hold.map(Value::from)),
        ])
    });
    let version = def.version.as_ref().map(|version| {
        object([
            ("value", version.value.clone().map(Value::from)),
            ("key", version.key.clone().map(Value::from)),
            ("interval", version.interval.clone().map(Value::from)),
        ])
    });
    object([
        ("name", Some(def.name.clone().into())),
        ("connection", def.connection.clone().map(Value::from)),
        ("members", def.members.clone().map(Value::from)),
        ("mode", def.mode.map(|v| mode(v).into())),
        ("key", def.key.clone().map(Value::from)),
        ("layout", def.layout.map(|v| layout(v).into())),
        ("missingKey", def.missing_key.map(|v| missing(v).into())),
        ("onError", def.on_error.map(|v| on_error(v).into())),
        ("version", version),
        ("lru", lru),
    ])
}

fn object<const N: usize>(fields: [(&str, Option<Value>); N]) -> Value {
    let fields = fields
        .into_iter()
        .filter_map(|(name, value)| Some((name.to_owned(), value?)));
    Value::Object(fields.collect::<Map<_, _>>())
}

/// A document that validates, written as JSON, reads back equal (and so validates again).
fn reads_from_json(document: &SegmentsDocument) {
    let json = json!({
        "apiVersion": document.api_version,
        "kind": document.kind,
        "segments": document.segments.iter().map(written).collect::<Vec<_>>(),
    })
    .to_string();
    // the JSON writer keeps DEL and the C1 controls as they are, which YAML does not take
    if json
        .chars()
        .any(|c| c != '\n' && (c.is_control() || matches!(c, '\u{fffe}' | '\u{ffff}')))
    {
        return;
    }
    match SegmentsDocument::from_yaml_noting(&json) {
        Ok((again, _)) => assert_eq!(&again, document, "{json}"),
        Err(error) => panic!("written as JSON it is refused: {error}: {json}"),
    }
}

/// Every definition that stands (the first of its name) is built and, asked, answers: a written member of a static
/// segment is one.
fn builds_and_answers(definitions: &[SegmentDefinition]) {
    for def in definitions {
        if let Some(interval) = def.version.as_ref().and_then(|v| v.interval.as_deref()) {
            let parsed: semaffore_config::Duration =
                interval.parse().expect("an interval that validates");
            assert!(
                (Duration::from_millis(100)..=Duration::from_hours(24)).contains(&parsed.get())
            );
        }
    }
    let store: Arc<dyn Store> = Arc::new(MemoryStore::new());
    let setup = SegmentSetup {
        stores: definitions
            .iter()
            .filter_map(|def| def.connection.clone())
            .map(|connection| (connection, Arc::clone(&store)))
            .collect(),
        prefixes: BTreeMap::default(),
        clock: Arc::new(SystemTicker::start()),
        lru: None,
        max_id: 0,
        normalize: Normalize::None,
        states: ConnStates::default(),
        call: CallBound::default(),
    };
    let segments = setup.build(definitions);
    let mut names = HashSet::new();
    let standing: Vec<&SegmentDefinition> = definitions
        .iter()
        .filter(|def| names.insert(def.name.as_str()))
        .collect();
    let dynamic = standing.iter().filter(|def| def.connection.is_some());
    assert_eq!(segments.connections().count(), dynamic.count());
    let asked: Vec<(&str, &str)> = standing
        .iter()
        .map(|def| {
            let member = def.members.iter().flatten().next();
            let id = member.filter(|id| id.len() <= MAX_ASKED_BYTES);
            (def.name.as_str(), id.map_or("user-1", String::as_str))
        })
        .collect();
    let runtime = tokio::runtime::Builder::new_current_thread()
        .enable_all()
        .build()
        .expect("a runtime");
    runtime.block_on(async {
        // as a load does: a snapshot that follows the writer's metadata is pulled once that was read
        assert_eq!(segments.follow_meta().await, 0, "no metadata read fails");
        assert_eq!(segments.refresh().await, 0, "a snapshot does not load");
        let answers = segments.prefetch_traced(&asked, &Trace::off()).await;
        for (def, (name, id)) in standing.iter().zip(&asked) {
            let written = def.members.iter().flatten().any(|member| member == id);
            if written {
                let state = answers.state(name, Some(&Value::from(*id)));
                assert_eq!(state, SegmentState::Member, "segment {name:?}");
            }
        }
    });
}

fuzz_target!(|data: &[u8]| {
    // the relay refuses a segments document over this size before it reads it
    if u64::try_from(data.len()).map_or(true, |len| len > MAX_OBJECT_BYTES) {
        return;
    }
    let Ok(text) = std::str::from_utf8(data) else {
        return;
    };
    if aliases::replay_much(text) {
        return;
    }
    // what `check` reads of the same text
    let _ = (
        SegmentsDocument::read_faults(text),
        SegmentsDocument::sound_definitions(text),
        SegmentsDocument::unknown_of(text),
    );
    let first = SegmentsDocument::from_yaml_noting(text);
    let second = SegmentsDocument::from_yaml_noting(text);
    assert_eq!(first.is_ok(), second.is_ok());
    if let Ok((document, _)) = &first
        && document.segments.len() <= MAX_BUILT
    {
        reads_from_json(document);
        builds_and_answers(&document.segments);
    }
    if let Some(marked) = marker::Marked::of(text) {
        marked.check("input", &SegmentsDocument::from_yaml_noting(&marked.text));
    }
});
