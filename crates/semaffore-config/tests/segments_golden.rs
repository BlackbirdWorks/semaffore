//! The segments reader replayed over the documents the Go relay's reader judged
//! (`tools/golden/segments_reader`): the same ones accepted, with the same definitions.

use std::collections::BTreeMap;

use semaffore_config::{ConfigError, Duration, SegmentDefinition, SegmentsDocument};
use serde_json::{Value, json};

/// Rows where the YAML event parser reads another text than `yaml.v3` does; open, only a parser can close them.
const PARSER_LEVEL: &[(&str, &str)] = &[
    ("bom before segments", "a byte order mark inside the text"),
    ("two boms", "a second byte order mark"),
    ("leading end", "a document end marker before the document"),
    ("nel", "U+0085 as a line break"),
    ("ls", "U+2028 as a line break"),
    ("ps", "U+2029 as a line break"),
    ("json escaped pair", "a JSON surrogate pair, read as YAML"),
    ("json lone surrogate", "a JSON lone surrogate, read as YAML"),
    (
        "json huge number",
        "a JSON number out of range, read as YAML",
    ),
];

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

#[test]
fn the_segments_reader_answers_as_the_go_reader() {
    let known: BTreeMap<&str, &str> = PARSER_LEVEL.iter().copied().collect();
    let mut wrong = Vec::new();
    let text = include_str!("golden/segments_reader.jsonl");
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
        // a listed row that starts to agree fails too
        if (read != want) != known.contains_key(name) {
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

/// The header is read by a walk of the nodes (`headerOf`), which the alias ratio of `yaml.v3` does not count, so it
/// refuses nothing that the decode took. Go accepts and refuses these sizes.
#[test]
#[cfg_attr(
    miri,
    ignore = "over 2 minutes under Miri; the workspace forbids unsafe code; runs in normal CI"
)]
fn an_aliased_root_merge_is_bounded_by_the_decode_only() {
    struct Case {
        name: &'static str,
        input: usize,
        want: bool,
    }
    let cases = [
        Case {
            name: "900 merged keys",
            input: 900,
            want: true,
        },
        Case {
            name: "2000 merged keys",
            input: 2000,
            want: false,
        },
    ];
    for case in cases {
        let keys = (0..case.input).fold(String::new(), |keys, n| format!("{keys}k{n}: 1, "));
        let text = format!(
            "apiVersion: semaphore/v1\nkind: Segments\nx: &a {{{keys}}}\n<<: *a\nsegments: []\n"
        );
        let got = SegmentsDocument::from_yaml_noting(&text);
        assert_eq!(got.is_ok(), case.want, "{}", case.name);
    }
}

/// The members of one static segment are bounded by their bytes too (`MaxSegmentMemberBytes`, 4 MiB); the document is
/// too large for the fixture.
#[test]
#[cfg_attr(
    miri,
    ignore = "over 2 minutes under Miri; the workspace forbids unsafe code; runs in normal CI"
)]
fn members_of_more_than_four_mebibytes_are_refused() {
    struct Case {
        name: &'static str,
        input: usize,
        want: Option<&'static str>,
    }
    let document = |count: usize| {
        let members = (0..count)
            .map(|n| format!("m{n:0>4095}"))
            .collect::<Vec<_>>()
            .join(",");
        format!("segments: [{{name: a, members: [{members}]}}]")
    };
    let cases = [
        Case {
            name: "exactly 4 MiB",
            input: 1024,
            want: None,
        },
        Case {
            name: "one member more",
            input: 1025,
            want: Some("segments[0].members"),
        },
    ];
    for case in cases {
        let got = SegmentsDocument::from_yaml(&document(case.input));
        match case.want {
            None => assert!(
                matches!(got.map(|document| document.segments.len()), Ok(1)),
                "{}",
                case.name
            ),
            Some(want) => assert!(
                matches!(&got, Err(ConfigError::Invalid { path, .. }) if path == want),
                "{}",
                case.name
            ),
        }
    }
}
