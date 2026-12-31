//! Every configuration example of the README and of `docs/` goes through `semaffore check`: a `yaml` block that does
//! not load, or that the check has a warning about, fails here.

#![cfg(test)]

use std::path::{Path, PathBuf};
use std::process::Command;

use pulldown_cmark::{CodeBlockKind, Event, Parser, Tag, TagEnd};
use rstest::rstest;
use semaffore_testhelpers::{clear_environment, write_file};
use serde::Deserialize;
use yaml_serde::{Mapping, Value};

/// The connections that the examples of flag set files and of segments name.
const BASE: &str = "version: 2\nconnections:\n  files: {type: file, path: .}\n  main: {type: valkey, addresses: [\"127.0.0.1:6379\"]}\n  audiences: {type: valkey, addresses: [\"127.0.0.1:6379\"]}\n";
const SOURCES: &str = "flagSets:\n  sources:\n    - {connection: files, prefix: flagsets/}\n";
const FLAG: &str = "stub-flag:\n  variations: {a: 1, b: 2}\n  defaultRule: {variation: a}\n";
const NO_SEGMENTS: &str = semaffore_testhelpers::fixtures::SEGMENTS_EMPTY;
const HEADER: &str = "apiVersion: semaphore/v1\nkind: Segments\n";

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum Kind {
    Bootstrap,
    /// A `connections` section alone.
    Connections,
    /// The `server` section alone.
    Server,
    /// Another bootstrap section (`exporters`, `observability`, `auth`, `evaluation`, or mapping `segments`).
    Section,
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

fn has_key(map: &Mapping, key: &str) -> bool {
    map.iter().any(|(name, _)| name.as_str() == Some(key))
}

fn is_k8s_resource(value: &Value) -> bool {
    let api = value.get("apiVersion").and_then(Value::as_str);
    let kind = value.get("kind").and_then(Value::as_str);
    matches!(
        (api, kind),
        (
            Some("v1"),
            Some("ServiceAccount" | "ConfigMap" | "Service" | "Secret")
        ) | (Some("apps/v1"), Some("Deployment"))
            | (
                Some("networking.k8s.io/v1"),
                Some("Ingress" | "NetworkPolicy")
            )
            | (
                Some("rbac.authorization.k8s.io/v1"),
                Some("Role" | "RoleBinding" | "ClusterRole" | "ClusterRoleBinding")
            )
    )
}

/// The kind of a document with a `segments` key alone: a section of the bootstrap when its value is a mapping.
fn segments_kind(map: &Mapping) -> Kind {
    if map.get("segments").is_some_and(Value::is_mapping) {
        Kind::Section
    } else {
        Kind::SegmentList
    }
}

/// Whether the document holds sections of a bootstrap and nothing else.
fn is_section(map: &Mapping) -> bool {
    (has_key(map, "exporters")
        || has_key(map, "observability")
        || has_key(map, "auth")
        || has_key(map, "evaluation"))
        && map.iter().all(|(k, _)| {
            matches!(
                k.as_str(),
                Some("version" | "exporters" | "observability" | "auth" | "evaluation")
            )
        })
}

fn classify_section(at: &str, map: &Mapping) -> Kind {
    if has_key(map, "connections") && has_key(map, "version") {
        Kind::Bootstrap
    } else if has_key(map, "connections") && map.len() == 1 {
        Kind::Connections
    } else if has_key(map, "server") && map.len() == 1 {
        Kind::Server
    } else if has_key(map, "apiKeys") || has_key(map, "public") {
        Kind::SetFile
    } else if has_key(map, "apiVersion") {
        Kind::Segments
    } else if has_key(map, "segments") && map.len() == 1 {
        segments_kind(map)
    } else if !map.is_empty() && map.iter().all(|(_, flag)| flag.get("variations").is_some()) {
        // Check flag documents before section names so flags named `auth`, `evaluation`, etc. stay flags.
        Kind::Flags
    } else if is_section(map) {
        Kind::Section
    } else {
        panic!("{at}: an example of no kind this test knows: add it here")
    }
}

fn parse_blocks(at: String, text: String) -> Vec<Block> {
    let mut docs = Vec::new();
    for doc in yaml_serde::Deserializer::from_str(&text) {
        let value =
            Value::deserialize(doc).unwrap_or_else(|error| panic!("{at}: not YAML: {error}"));
        docs.push(value);
    }
    assert!(!docs.is_empty(), "{at}: empty YAML block");
    if docs.iter().all(is_k8s_resource) {
        return docs
            .into_iter()
            .filter_map(|doc| {
                if doc.get("kind").and_then(Value::as_str) == Some("ConfigMap") {
                    doc.get("data")
                        .and_then(|d| d.get("bootstrap.yaml"))
                        .and_then(Value::as_str)
                        .map(|boot| Block {
                            at: at.clone(),
                            kind: Kind::Bootstrap,
                            text: boot.to_owned(),
                        })
                } else {
                    None
                }
            })
            .collect();
    }
    assert!(
        docs.len() == 1,
        "{at}: multi-document YAML block must contain only known Kubernetes resources"
    );
    let value = docs.into_iter().next().unwrap();
    let map = value
        .as_mapping()
        .unwrap_or_else(|| panic!("{at}: an example is a mapping"));
    let kind = classify_section(&at, map);
    vec![Block { at, kind, text }]
}

fn strip_root_version(text: &str) -> String {
    let mut lines: Vec<&str> = Vec::new();
    let mut skipped = false;
    for line in text.lines() {
        // Only drop an unindented root `version:` entry; nested `version:` fields must be checked as written.
        if !skipped && line.starts_with("version:") {
            skipped = true;
            continue;
        }
        lines.push(line);
    }
    lines.join("\n")
}

fn shell_yaml_heredocs(name: &str, fence_line: usize, script: &str) -> Vec<(String, String)> {
    let mut found = Vec::new();
    let mut lines = script.lines().enumerate();
    while let Some((idx, line)) = lines.next() {
        let is_yaml_heredoc = line.contains("<<'YAML'")
            || line.contains("<<\"YAML\"")
            || line.ends_with("<<YAML")
            || line.contains("<<YAML ");
        if !is_yaml_heredoc {
            continue;
        }
        let start_line = fence_line.saturating_add(idx).saturating_add(1);
        let at = format!("{name}:{start_line}");
        let mut body = Vec::new();
        let mut closed = false;
        for (_, inner) in lines.by_ref() {
            if inner == "YAML" {
                closed = true;
                break;
            }
            body.push(inner);
        }
        assert!(closed, "{at}: unterminated YAML heredoc in shell block");
        found.push((at, body.join("\n")));
    }
    found
}

/// The documents of one closed fence: of the body itself, or of the YAML files that a shell script writes.
fn fenced_blocks(name: &str, is_shell: bool, line: usize, body: String) -> Vec<Block> {
    if !is_shell {
        return parse_blocks(format!("{name}:{line}"), body);
    }
    shell_yaml_heredocs(name, line, &body)
        .into_iter()
        .flat_map(|(at, doc)| parse_blocks(at, doc))
        .collect()
}

fn yaml_blocks(root: &Path, file: &Path) -> Vec<Block> {
    let text = std::fs::read_to_string(file).unwrap();
    let name = file.strip_prefix(root).unwrap().display().to_string();
    let mut blocks = Vec::new();
    let mut open: Option<(bool, usize, String)> = None;
    for (event, range) in Parser::new(&text).into_offset_iter() {
        match event {
            Event::Start(Tag::CodeBlock(CodeBlockKind::Fenced(language)))
                if matches!(&*language, "yaml" | "yml" | "shell" | "sh" | "bash") =>
            {
                let is_shell = matches!(&*language, "shell" | "sh" | "bash");
                let line = text
                    .get(..range.start)
                    .map_or(0, |before| before.lines().count())
                    .saturating_add(1);
                open = Some((is_shell, line, String::new()));
            }
            Event::Text(part) => {
                if let Some((_, _, body)) = &mut open {
                    body.push_str(&part);
                }
            }
            Event::End(TagEnd::CodeBlock) => {
                if let Some((is_shell, line, body)) = open.take() {
                    blocks.extend(fenced_blocks(&name, is_shell, line, body));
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
            let name = path.file_name().and_then(|n| n.to_str()).unwrap_or("");
            if name == "node_modules" || name.starts_with('.') {
                continue;
            }
            markdown(&path, found);
        } else if path.extension().is_some_and(|extension| extension == "md") {
            found.push(path);
        }
    }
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
            write_file(&folder, "flags.yaml", FLAG);
            write_file(&folder, "flags/stub.yaml", FLAG);
            write_file(&folder, "flagsets/stub.yaml", public);
        }
        Kind::Connections => {
            bootstrap = format!(
                "version: 2\n{}\n  stub-files: {{type: file, path: {}}}\nflagSets:\n  sources:\n    - {{connection: stub-files, prefix: flagsets/}}\n",
                block.text.trim_end(),
                folder.display(),
            );
            write_file(&folder, "flags.yaml", FLAG);
            write_file(&folder, "flagsets/stub.yaml", public);
        }
        Kind::Server => {
            bootstrap.push_str(&block.text);
            write_file(&folder, "flags.yaml", FLAG);
            write_file(&folder, "flagsets/stub.yaml", public);
        }
        Kind::Section => {
            bootstrap.push_str(&strip_root_version(&block.text));
            bootstrap.push('\n');
            write_file(&folder, "flags.yaml", FLAG);
            write_file(&folder, "flagsets/stub.yaml", public);
        }
        Kind::SetFile => {
            let set: Value = yaml_serde::from_str(&block.text).unwrap();
            write_file(&folder, "flagsets/example.yaml", &block.text);
            for key in keys(&set, "flags") {
                write_file(&folder, key, FLAG);
            }
            for key in keys(&set, "segments") {
                write_file(&folder, key, NO_SEGMENTS);
            }
        }
        Kind::Segments | Kind::SegmentList => {
            let header = if block.kind == Kind::SegmentList {
                HEADER
            } else {
                ""
            };
            write_file(&folder, "flags.yaml", FLAG);
            write_file(&folder, "segments.yaml", &format!("{header}{}", block.text));
            write_file(&folder, "flagsets/stub.yaml", &with_segments);
        }
        Kind::Flags => {
            write_file(&folder, "flags.yaml", &block.text);
            let set = segments.map_or(public, |text| {
                write_file(&folder, "segments.yaml", text);
                &with_segments
            });
            write_file(&folder, "flagsets/stub.yaml", set);
        }
    }
    // the examples of a whole bootstrap file keep their files under `./data` or `./store`
    std::fs::create_dir_all(dir.join("data")).unwrap();
    std::fs::create_dir_all(dir.join("store")).unwrap();
    write_file(dir, "bootstrap.yaml", &bootstrap);
}

/// A warning that is no fault of the example: what a check never does (dial, bind), the container-only `/data` mount
/// path in Docker bootstrap examples, and for a `server` fragment the advice about its only listener.
fn excused(line: &str, block: &Block) -> bool {
    (line.starts_with("warning:") && line.contains(": not checked: "))
        || (block.kind == Kind::Bootstrap
            && block.text.contains("path: /data")
            && line.starts_with("warning:")
            && line.contains("the root directory is missing or not a directory"))
        || (block.kind == Kind::Server && line.contains("is set on the only listener"))
}

/// What `check` says about the world of a block: its exit code and every line that names a problem.
fn check(dir: &Path, block: &Block) -> (Option<i32>, Vec<String>) {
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
        .filter(|line| !excused(line, block))
        .map(str::to_owned)
        .collect();
    (output.status.code(), problems)
}

#[rstest]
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
            let (code, problems) = check(dir.path(), block);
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
