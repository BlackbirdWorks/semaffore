//! How documents are read: their encoding, the blocks of a flag, unknown keys, and what is read and told once.

use super::{
    BROKEN, BROKEN_OTHER, GATED, KEY, Mem, SEGMENT_SET, SET, SET_AB, SNAPSHOT, defines_beta,
    flag_file, named, rig_over, segments_bucket, segments_files, segments_rig, value,
};
use crate::capture;
use rstest::rstest;
use semaffore_core::{Readiness, SegmentSetup, Store};
use semaffore_testhelpers::{ManualTicker, MemoryStore};
use std::collections::BTreeMap;
use std::sync::Arc;
use std::sync::atomic::Ordering;

/// The encodings of one document of `a_pass_reads_utf_16`.
#[derive(Clone, Copy)]
enum Form {
    Little,
    Big,
    NoMark,
    CutInAUnit,
    TwoMarks,
}

fn encoded(form: Form, text: &str) -> Vec<u8> {
    let marked = match form {
        Form::Little | Form::Big | Form::CutInAUnit => format!("\u{feff}{text}"),
        Form::NoMark => text.to_owned(),
        Form::TwoMarks => format!("\u{feff}\u{feff}{text}"),
    };
    let mut bytes: Vec<u8> = marked
        .encode_utf16()
        .flat_map(|unit| match form {
            Form::Big => unit.to_be_bytes(),
            Form::Little | Form::NoMark | Form::CutInAUnit | Form::TwoMarks => unit.to_le_bytes(),
        })
        .collect();
    if matches!(form, Form::CutInAUnit) {
        bytes.push(b'x');
    }
    bytes
}

/// `yaml.v3` reads a document in UTF-16 behind its byte order mark, so the relay does too, for each of the three kinds of
/// document. Without the mark, cut in a unit, or with a second mark it is refused (each row run on semaphore).
#[rstest]
#[case::segments_little_endian("segs.yaml", Form::Little, true)]
#[case::segments_big_endian("segs.yaml", Form::Big, true)]
#[case::flag_file("f.yaml", Form::Little, true)]
#[case::flag_set_file("sets/s.yaml", Form::Big, true)]
#[case::no_byte_order_mark("segs.yaml", Form::NoMark, false)]
#[case::cut_in_a_unit("segs.yaml", Form::CutInAUnit, false)]
#[case::two_byte_order_marks("segs.yaml", Form::TwoMarks, false)]
#[tokio::test]
async fn a_pass_reads_utf_16(#[case] object: &'static str, #[case] form: Form, #[case] want: bool) {
    let mem = Arc::new(Mem::default());
    for (key, text) in segments_files() {
        if key == object {
            mem.put_bytes(key, encoded(form, &text));
        } else {
            mem.put(key, &text);
        }
    }
    let mut rig = segments_rig(&mem);
    rig.loader.pass().await;
    let got = (
        rig.registry.load().resolve(KEY).is_some(),
        defines_beta(&rig),
    );
    assert_eq!(got, (want, want), "served, segment");
}

const BOTH_FLAGS: (Option<i64>, Option<i64>) = (Some(1), Some(2));
const NO_FLAGS: (Option<i64>, Option<i64>) = (None, None);

/// The `spanAttributes` block of a flag (`InternalFlag.IsValid`): a bad one refuses the flag file, as a scheduled step
/// that has one does; a header the operator refuses leaves out that flag only (each row run on semaphore).
#[rstest]
#[case::allowed_names(
    "  spanAttributes: {requestHeaders: [x-tenant], flagMetadata: [owner]}\n",
    BOTH_FLAGS
)]
#[case::an_empty_block("  spanAttributes: {}\n", BOTH_FLAGS)]
#[case::a_credential_header("  spanAttributes: {requestHeaders: [Cookie]}\n", NO_FLAGS)]
#[case::a_wildcard("  spanAttributes: {requestHeaders: ['x-*']}\n", NO_FLAGS)]
#[case::an_empty_header_name("  spanAttributes: {requestHeaders: ['']}\n", NO_FLAGS)]
#[case::an_empty_metadata_key("  spanAttributes: {flagMetadata: ['']}\n", NO_FLAGS)]
#[case::a_header_the_operator_refuses(
    "  spanAttributes: {requestHeaders: [X-Internal]}\n",
    (None, Some(2))
)]
#[case::a_step_with_a_null_block(
    "  scheduledRollout: [{date: 2020-01-01T00:00:00Z, spanAttributes: null}]\n",
    BOTH_FLAGS
)]
#[case::a_step_with_a_block(
    "  scheduledRollout: [{date: 2020-01-01T00:00:00Z, spanAttributes: {}}]\n",
    NO_FLAGS
)]
#[tokio::test]
async fn a_pass_checks_the_span_attributes_block(
    #[case] block: &'static str,
    #[case] want: (Option<i64>, Option<i64>),
) {
    let mem = Arc::new(Mem::default());
    mem.put("sets/s.yaml", SET);
    mem.put(
        "f.yaml",
        &format!(
            "{}{block}g:\n  variations: {{a: 2}}\n  defaultRule: {{variation: a}}\n",
            flag_file(1)
        ),
    );
    let mut rig = rig_over(&mem);
    rig.loader = rig
        .loader
        .with(|loader| loader.with_refused_span_headers(&["x-internal".to_owned()]));
    rig.loader.pass().await;
    let got = (value(&rig, "f").await, value(&rig, "g").await);
    assert_eq!(got, want);
}

const MIB: usize = 1 << 20;

fn padded(size: usize) -> String {
    let head = format!("{SET}# ");
    let tail = size.saturating_sub(head.len()).saturating_sub(1);
    format!("{head}{}\n", "x".repeat(tail))
}

/// A flag set file is read up to 1 MiB (`polling.DefaultMaxSetFileBytes`): at exactly the limit it is served, one byte
/// over and at 1.5 MiB it is refused like an unusable file. A refused file is ready and `degraded` at the first load,
/// and at a reload the last good set stays and the relay says `degraded` (semaphore `Readiness.state`).
#[rstest]
#[case::exactly_the_limit(MIB, Some(1), "serving")]
#[case::one_byte_over(MIB + 1, None, "degraded")]
#[case::one_and_a_half_mib(MIB + MIB / 2, None, "degraded")]
#[tokio::test]
async fn a_pass_reads_a_flag_set_file_up_to_one_mib(
    #[case] size: usize,
    #[case] first: Option<i64>,
    #[case] word: &'static str,
) {
    let set = padded(size);
    assert_eq!(set.len(), size, "the file has its size");
    let mem = Arc::new(Mem::default());
    mem.put("sets/s.yaml", &set);
    mem.put("f.yaml", &flag_file(1));
    let mut rig = rig_over(&mem);
    rig.loader.pass().await;
    let got = (value(&rig, "f").await, rig.status.readiness());
    assert_eq!(got, (first, Readiness::Ready(word)), "first load");

    let mem = Arc::new(Mem::default());
    mem.put("sets/s.yaml", SET);
    mem.put("f.yaml", &flag_file(1));
    let mut rig = rig_over(&mem);
    rig.loader.pass().await;
    mem.put("sets/s.yaml", &set);
    rig.loader.pass().await;
    // at a reload the last good set is served either way
    let got = (value(&rig, "f").await, rig.status.readiness());
    assert_eq!(got, (Some(1), Readiness::Ready(word)), "reload");
}

/// Refused content is judged once per version: a flag file or a segments file that never loaded and is invalid is not
/// read again while it stays the same (semaphore: `TestSource_Poll_UnchangedObjectsAreNotRead`; the source reads an object once per version and
/// the consumer judges the bytes, so three polls of unchanged bad content cost the three reads of the first).
#[rstest]
#[tokio::test]
async fn unchanged_bad_content_that_never_loaded_is_read_once() {
    let mem = Arc::new(Mem::default());
    mem.put("sets/s.yaml", SET_AB);
    mem.put("a.yaml", &named("fa", 1));
    mem.put("b.yaml", BROKEN);
    let mut rig = rig_over(&mem);
    for _ in 0..3 {
        rig.loader.pass().await;
    }
    assert_eq!(mem.gets.load(Ordering::SeqCst), 3, "set file, a, b: once");
    assert_eq!(value(&rig, "fa").await, Some(1));
    // a change of the bad content is read again
    mem.put("b.yaml", BROKEN_OTHER);
    rig.loader.pass().await;
    assert_eq!(mem.gets.load(Ordering::SeqCst), 4);
    // the same for a segments file
    let mem = Arc::new(Mem::default());
    mem.put("sets/s.yaml", SEGMENT_SET);
    mem.put("f.yaml", GATED);
    mem.put("segs.yaml", BROKEN);
    let store = Arc::new(MemoryStore::new());
    let mut stores: BTreeMap<String, Arc<dyn Store>> = BTreeMap::new();
    stores.insert("mem".to_owned(), store);
    let mut rig = rig_over(&mem);
    rig.loader = rig.loader.with(|loader| {
        loader.with_segments(SegmentSetup {
            call: semaffore_core::CallBound::default(),
            states: semaffore_core::ConnStates::default(),
            stores,
            prefixes: BTreeMap::new(),
            clock: Arc::new(ManualTicker::default()),
            lru: None,
            max_id: 0,
            normalize: semaffore_core::Normalize::None,
        })
    });
    for _ in 0..3 {
        rig.loader.pass().await;
    }
    assert_eq!(
        mem.gets.load(Ordering::SeqCst),
        3,
        "set file, flags, segments: once"
    );
}

/// `redact` keeps the class, the count and the first problem of a rule that is broken, and the line of a document that
/// does not decode: a segments file that moves from one broken rule to another is told again, as `problemKey` does
/// (`TestLogs_BadFlagSetFilesAreToldOnceAReadIsComplete`), and no value reaches the log.
#[rstest]
#[tokio::test]
async fn two_different_reasons_of_one_file_are_told_twice_and_no_value_is_logged() {
    const ENCODED_SAMPLE: &str = "c2VjcmV0LWxvb2tpbmc=";
    let sink = capture();
    let mem = Arc::new(Mem::default());
    mem.put("sets/s.yaml", SEGMENT_SET);
    mem.put("f.yaml", GATED);
    mem.put("segs.yaml", SNAPSHOT);
    let mut stores: BTreeMap<String, Arc<dyn Store>> = BTreeMap::new();
    stores.insert("mem".to_owned(), Arc::new(MemoryStore::new()));
    let mut rig = rig_over(&mem);
    rig.loader = rig.loader.with(|loader| {
        loader.with_segments(SegmentSetup {
            call: semaffore_core::CallBound::default(),
            states: semaffore_core::ConnStates::default(),
            stores,
            prefixes: BTreeMap::new(),
            clock: Arc::new(ManualTicker::default()),
            lru: None,
            max_id: 0,
            normalize: semaffore_core::Normalize::None,
        })
    });
    rig.loader.pass().await;
    let value_text = String::from_utf8(
        base64::Engine::decode(&base64::engine::general_purpose::STANDARD, ENCODED_SAMPLE).unwrap(),
    )
    .unwrap();
    let bodies = [
        format!(
            "apiVersion: semaphore/v1\nkind: Segments\nsegments:\n  - {{name: \"{value_text}!\", members: [x]}}\n"
        ),
        "kind: Wrong\nsegments: []\n".to_owned(),
        "segments: [not a list".to_owned(),
    ];
    for body in &bodies {
        mem.put("segs.yaml", body);
        // the first pass that sees a problem tells nothing, the second tells it
        rig.loader.pass().await;
        rig.loader.pass().await;
    }
    let all = String::from_utf8_lossy(&sink.0.lock().unwrap()).into_owned();
    assert_eq!(sink.told(), 3, "{all}");
    assert!(
        all.contains("1 problems, first problem: segments[0].name"),
        "{all}"
    );
    assert!(
        all.contains("first problem: kind: kind must be Segments"),
        "{all}"
    );
    assert!(all.contains("decode error"), "{all}");
    assert!(!all.contains(&value_text), "no value in the log: {all}");
}

/// `relaycore.unknownFields` for a segments file: the unknown keys are told once, with the kind `segments`, the count,
/// and the paths under the name of the object, the keys of each mapping sorted. The line and the name are what the Go
/// relay logged for this file; a pass that reads the same file again tells nothing.
#[rstest]
#[tokio::test]
async fn unknown_keys_of_a_segments_file_are_told_once() {
    let sink = capture();
    let mem = segments_bucket();
    mem.put(
        "segs.yaml",
        "apiVersion: semaphore/v1\nkind: Segments\nextra: 1\nsegments:\n  - {name: beta, members: [alice], onEror: member}\n  - {name: two, members: [b], zed: 1, aa: 2}\n",
    );
    let mut rig = segments_rig(&mem);
    rig.loader.pass().await;
    rig.loader.pass().await;
    let all = String::from_utf8_lossy(&sink.0.lock().unwrap()).into_owned();
    let lines: Vec<&str> = all
        .lines()
        .filter(|line| line.contains("unknown fields"))
        .collect();
    assert_eq!(lines.len(), 1, "{all}");
    for piece in [
        "kind=\"segments\"".to_owned(),
        "count=4".to_owned(),
        "files=mem/segs.yaml".to_owned(),
        format!(
            "fields={}",
            serde_json::to_string(
                &[
                    "<name on line 3 column 1>",
                    "segments[0].<name on line 5 column 36>",
                    "segments[1].<name on line 6 column 39>",
                    "segments[1].<name on line 6 column 31>"
                ]
                .map(|path| format!("mem/segs.yaml: {path}"))
            )
            .unwrap()
        ),
    ] {
        assert!(lines[0].contains(&piece), "{piece}: {}", lines[0]);
    }
}
