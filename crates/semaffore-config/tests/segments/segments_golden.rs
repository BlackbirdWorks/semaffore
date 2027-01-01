//! The segments reader replayed over the documents the Go relay's reader judged
//! (`tools/golden/segments_reader`): the same ones accepted, with the same definitions.

use rstest::rstest;
use semaffore_config::{ConfigError, Duration, SegmentDefinition, SegmentsDocument};
use serde_json::{Value, json};

fn definition(seg: &SegmentDefinition) -> Value {
    let version = seg
        .version
        .as_ref()
        .map(|v| json!({"value": v.value, "key": v.key, "interval": v.interval}));
    let nanos = |duration: Option<Duration>| duration.map(|d| d.get().as_nanos());
    let lru = seg.lru.map(|l| {
        json!({"maxEntries": l.max_entries, "shards": l.shards, "ttl": nanos(l.ttl),
               "negativeTtl": nanos(l.negative_ttl), "enabled": l.enabled, "hold": l.hold})
    });
    let word = |debug: String| {
        let mut chars = debug.chars();
        chars.next().map_or_else(String::new, |first| {
            format!("{}{}", first.to_ascii_lowercase(), chars.as_str())
        })
    };
    json!({
        "name": seg.name,
        "connection": seg.connection,
        "members": seg.members,
        "mode": seg.mode.map(|v| word(format!("{v:?}"))),
        "key": seg.key,
        "layout": seg.layout.map(|v| word(format!("{v:?}"))),
        "missingKey": seg.missing_key.map(|v| word(format!("{v:?}"))),
        "onError": seg.on_error.map(|v| word(format!("{v:?}"))),
        "version": version,
        "lru": lru,
    })
}

/// Rows where the typed YAML reader answers otherwise than Go, by class (`docs/dev/differences-from-semaphore.md`).
const READER_DIFFERENCES: &str = include_str!("fixtures/segments_reader_differences.txt");

/// Rows where this reader takes a file that Go refuses: a name defined twice in one file. The relay keeps the first
/// definition and warns of the later one (semaphore issue #854).
const DEFINED_TWICE: [&str; 2] = ["definitions aliased", "duplicate name"];

#[rstest]
#[case::segments_reader(include_str!("../fixtures/golden/segments_reader.jsonl"))]
fn the_segments_reader_answers_as_the_go_reader(#[case] text: &str) {
    let mut wrong = Vec::new();
    // Miri reads YAML thousands of times slower: a spread sample of the rows
    let lines = if cfg!(miri) {
        semaffore_testhelpers::spread_lines(text, 4)
    } else {
        text.lines().collect()
    };
    let rows = lines.len();
    for line in lines {
        let row: Value = serde_json::from_str(line).unwrap();
        let name = row["name"].as_str().unwrap();
        let doc = row["doc"].as_str().unwrap();
        let read = SegmentsDocument::from_yaml_noting(doc)
            .ok()
            .map(|(document, _)| document.segments.iter().map(definition).collect::<Vec<_>>());
        let want = row["accept"]
            .as_bool()
            .unwrap()
            .then(|| row["segments"].as_array().cloned().unwrap_or_default());
        let as_wanted = if DEFINED_TWICE.contains(&name) {
            want.is_none() && read.as_ref().is_some_and(|read| read.len() == 2)
        } else {
            read == want
        };
        let listed = READER_DIFFERENCES.lines().any(|line| line == name);
        if as_wanted == listed {
            wrong.push(format!("{name}: {doc:?} go {want:?} rust {read:?}"));
        }
    }
    assert!(cfg!(miri) || rows > 300, "{rows} rows");
    assert!(
        wrong.is_empty(),
        "{} rows\n{}",
        wrong.len(),
        wrong.join("\n")
    );
}

/// Merge keys expand like any alias: the number of merged keys alone refuses nothing (the Go relay refuses the
/// second by its alias ratio).
#[rstest]
#[case::merged_keys_900(900)]
#[case::merged_keys_2000(2000)]
fn a_root_merge_is_read(#[case] input: usize) {
    let keys = (0..input).fold(String::new(), |keys, n| format!("{keys}k{n}: 1, "));
    let text = format!(
        "apiVersion: semaphore/v1\nkind: Segments\nx: &a {{{keys}}}\n<<: *a\nsegments: []\n"
    );
    let got = SegmentsDocument::from_yaml_noting(&text).map(|(document, _)| document.segments);
    assert_eq!(got.map_err(|error| error.to_string()), Ok(Vec::new()));
}

/// The members of one static segment are bounded by their bytes too (`MaxSegmentMemberBytes`, 4 MiB); the document is
/// too large for the fixture.
#[rstest]
#[case::exactly_4_mib(1024, None)]
#[case::one_member_more(1025, Some("segments[0].members"))]
#[cfg_attr(miri, ignore = "over 2 minutes under Miri; runs in normal CI")]
fn members_of_more_than_four_mebibytes_are_refused(
    #[case] count: usize,
    #[case] want: Option<&str>,
) {
    let members = (0..count)
        .map(|n| format!("m{n:0>4095}"))
        .collect::<Vec<_>>()
        .join(",");
    let document = semaffore_testhelpers::segments_file(&format!(
        "segments: [{{name: a, members: [{members}]}}]"
    ));
    let got = semaffore_testhelpers::segments_document(&document);
    match want {
        None => assert!(matches!(got.map(|document| document.segments.len()), Ok(1))),
        Some(want) => assert!(
            matches!(&got, Err(ConfigError::Invalid { path, .. }) if path == want),
            "refused elsewhere"
        ),
    }
}

/// The segments rows of the recorded readings of a document with something behind it (`tools/golden/after_document`).
/// `differs` names the rows that this reader judges otherwise than the Go reader.
#[rstest]
#[case::after_document_rows(
    include_str!("../fixtures/golden/after_document_rows.jsonl"),
    &[]
)]
fn text_behind_the_first_segments_document_is_judged_as_listed(
    #[case] text: &str,
    #[case] differs: &[&str],
) {
    let mut count = 0_usize;
    let mut differing = Vec::new();
    for line in text.lines() {
        let row: Value = serde_json::from_str(line).unwrap();
        if row["reader"] != "seg" {
            continue;
        }
        count = count.saturating_add(1);
        let read = SegmentsDocument::from_yaml_noting(row["text"].as_str().unwrap());
        if read.is_ok() != row["accept"].as_bool().unwrap() {
            let taken = if read.is_ok() { "taken" } else { "refused" };
            differing.push(format!("{taken} {}", row["name"].as_str().unwrap()));
        }
    }
    assert_eq!(count, 41);
    assert_eq!(differing, differs);
}
