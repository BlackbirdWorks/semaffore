//! Every configuration example of the README and of `docs/` goes through `semaffore check`: a `yaml` block that does
//! not load, or that the check has a warning about, fails here.

#![cfg(test)]

use std::path::{Path, PathBuf};
use std::process::Command;

use pulldown_cmark::{CodeBlockKind, Event, Parser, Tag, TagEnd};
use semaffore_testhelpers::clear_environment;
use yaml_serde::Value;

/// The connections that the examples of flag set files and of segments name.
const BASE: &str = "version: 2\nconnections:\n  files: {type: file, path: .}\n  main: {type: valkey, addresses: [\"127.0.0.1:6379\"]}\n  audiences: {type: valkey, addresses: [\"127.0.0.1:6379\"]}\n";
const SOURCES: &str = "flagSets:\n  sources:\n    - {connection: files, prefix: flagsets/}\n";
const FLAG: &str = "stub-flag:\n  variations: {a: 1, b: 2}\n  defaultRule: {variation: a}\n";
const NO_SEGMENTS: &str = "apiVersion: semaphore/v1\nkind: Segments\nsegments: []\n";
const HEADER: &str = "apiVersion: semaphore/v1\nkind: Segments\n";

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum Kind {
    Bootstrap,
    /// The `server` section alone.
    Server,
    SetFile,
    Segments,
    /// The `segments` list alone.
    SegmentList,
    Flags,
}

struct Block {
    /// The document and the line of the fence.
    at: String,
    kind: Kind,
    text: String,
}

fn kind(at: &str, text: &str) -> Kind {
    let value: Value =
        yaml_serde::from_str(text).unwrap_or_else(|error| panic!("{at}: not YAML: {error}"));
    let map = value
        .as_mapping()
        .unwrap_or_else(|| panic!("{at}: an example is a mapping"));
    let has = |key: &str| map.iter().any(|(name, _)| name.as_str() == Some(key));
    if has("connections") {
        Kind::Bootstrap
    } else if has("server") && map.len() == 1 {
        Kind::Server
    } else if has("apiKeys") || has("public") {
        Kind::SetFile
    } else if has("apiVersion") {
        Kind::Segments
    } else if has("segments") && map.len() == 1 {
        Kind::SegmentList
    } else if map.iter().all(|(_, flag)| flag.get("variations").is_some()) {
        Kind::Flags
    } else {
        panic!("{at}: an example of no kind this test knows: add it here")
    }
}

fn yaml_blocks(root: &Path, file: &Path) -> Vec<Block> {
    let text = std::fs::read_to_string(file).unwrap();
    let name = file.strip_prefix(root).unwrap().display().to_string();
    let mut blocks = Vec::new();
    let mut open: Option<(String, String)> = None;
    for (event, range) in Parser::new(&text).into_offset_iter() {
        match event {
            Event::Start(Tag::CodeBlock(CodeBlockKind::Fenced(language)))
                if matches!(&*language, "yaml" | "yml") =>
            {
                let line = text
                    .get(..range.start)
                    .map_or(0, |before| before.lines().count())
                    .saturating_add(1);
                open = Some((format!("{name}:{line}"), String::new()));
            }
            Event::Text(part) => {
                if let Some((_, body)) = &mut open {
                    body.push_str(&part);
                }
            }
            Event::End(TagEnd::CodeBlock) => {
                if let Some((at, body)) = open.take() {
                    let kind = kind(&at, &body);
                    blocks.push(Block {
                        at,
                        kind,
                        text: body,
                    });
                }
            }
            _ => {}
        }
    }
    blocks
}

fn markdown(dir: &Path, found: &mut Vec<PathBuf>) {
    for entry in std::fs::read_dir(dir).unwrap() {
        let path = entry.unwrap().path();
        if path.is_dir() {
            markdown(&path, found);
        } else if path.extension().is_some_and(|extension| extension == "md") {
            found.push(path);
        }
    }
}

fn write(dir: &Path, name: &str, text: &str) {
    let path = dir.join(name);
    std::fs::create_dir_all(path.parent().unwrap()).unwrap();
    std::fs::write(path, text).unwrap();
}

/// The objects that the entries of `section` of a flag set file name.
fn keys<'a>(set: &'a Value, section: &str) -> impl Iterator<Item = &'a str> {
    set.get(section)
        .and_then(Value::as_sequence)
        .into_iter()
        .flatten()
        .filter_map(|entry| entry.get("key").and_then(Value::as_str))
}

/// The bootstrap file and the folder of flag files that hold `block`, with what it names made up. `segments` is the
/// segments example of the same document, which its flags may use.
fn world(dir: &Path, block: &Block, segments: Option<&str>) {
    let folder = dir.join("folder");
    std::fs::create_dir_all(&folder).unwrap();
    let mut bootstrap = format!("{BASE}{SOURCES}");
    let public = "name: stub\npublic: true\nflags:\n  - key: flags.yaml\n";
    let with_segments = format!("{public}segments:\n  - key: segments.yaml\n");
    match block.kind {
        Kind::Bootstrap => {
            bootstrap.clone_from(&block.text);
            write(&folder, "flags.yaml", FLAG);
            write(&folder, "flagsets/stub.yaml", public);
        }
        Kind::Server => {
            bootstrap.push_str(&block.text);
            write(&folder, "flags.yaml", FLAG);
            write(&folder, "flagsets/stub.yaml", public);
        }
        Kind::SetFile => {
            let set: Value = yaml_serde::from_str(&block.text).unwrap();
            write(&folder, "flagsets/example.yaml", &block.text);
            for key in keys(&set, "flags") {
                write(&folder, key, FLAG);
            }
            for key in keys(&set, "segments") {
                write(&folder, key, NO_SEGMENTS);
            }
        }
        Kind::Segments | Kind::SegmentList => {
            let header = if block.kind == Kind::SegmentList {
                HEADER
            } else {
                ""
            };
            write(&folder, "flags.yaml", FLAG);
            write(&folder, "segments.yaml", &format!("{header}{}", block.text));
            write(&folder, "flagsets/stub.yaml", &with_segments);
        }
        Kind::Flags => {
            write(&folder, "flags.yaml", &block.text);
            let set = segments.map_or(public, |text| {
                write(&folder, "segments.yaml", text);
                &with_segments
            });
            write(&folder, "flagsets/stub.yaml", set);
        }
    }
    // the examples of a whole bootstrap file keep their files under `./data`
    std::fs::create_dir_all(dir.join("data")).unwrap();
    write(dir, "bootstrap.yaml", &bootstrap);
}

/// A warning that is no fault of the example: what a check never does (dial, bind), and for a `server` fragment the
/// advice about its only listener.
fn excused(line: &str, kind: Kind) -> bool {
    (line.starts_with("warning:") && line.contains(": not checked: "))
        || (kind == Kind::Server && line.contains("is set on the only listener"))
}

/// What `check` says about the world of a block: its exit code and every line that names a problem.
fn check(dir: &Path, kind: Kind) -> (Option<i32>, Vec<String>) {
    let output = clear_environment(&mut Command::new(env!("CARGO_BIN_EXE_semaffore")))
        .current_dir(dir)
        .arg("check")
        .arg(dir.join("bootstrap.yaml"))
        .arg(dir.join("folder"))
        .output()
        .unwrap();
    let said = [output.stdout, output.stderr].concat();
    let problems = String::from_utf8_lossy(&said)
        .lines()
        .filter(|line| {
            ["error:", "warning:", "ignored:", "not checked:"]
                .iter()
                .any(|start| line.starts_with(start))
        })
        .filter(|line| !excused(line, kind))
        .map(str::to_owned)
        .collect();
    (output.status.code(), problems)
}

#[test]
fn every_configuration_example_loads() {
    let root = Path::new(env!("CARGO_MANIFEST_DIR"))
        .join("../..")
        .canonicalize()
        .unwrap();
    assert!(
        !root.join("examples").exists(),
        "there is an examples folder now: load its files in this test"
    );
    let mut files = vec![root.join("README.md")];
    markdown(&root.join("docs"), &mut files);
    let mut checked = 0_usize;
    let mut broken = Vec::new();
    for file in files {
        let blocks = yaml_blocks(&root, &file);
        let segments = blocks
            .iter()
            .find(|block| block.kind == Kind::Segments)
            .map(|block| block.text.as_str());
        for block in &blocks {
            let dir = tempfile::tempdir().unwrap();
            world(dir.path(), block, segments);
            let (code, problems) = check(dir.path(), block.kind);
            if code != Some(0) || !problems.is_empty() {
                broken.push(format!(
                    "{} ({:?}): exit {code:?} {problems:?}",
                    block.at, block.kind
                ));
            }
            checked = checked.saturating_add(1);
        }
    }
    assert!(checked > 0, "no example was found");
    assert_eq!(broken, Vec::<String>::new(), "of {checked} examples");
}
