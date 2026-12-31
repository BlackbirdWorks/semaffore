//! Walks the YAML documents of a semaphore checkout (`SEMAPHORE_SRC`) and loads every in-scope one.

use semaffore_testhelpers::set_file_from_yaml;
use std::path::{Path, PathBuf};

use rstest::rstest;
use semaffore_config::{ConfigError, FlagSetDocument};
use yaml_serde::Value;

fn walk(dir: &Path, out: &mut Vec<PathBuf>) {
    let Ok(entries) = std::fs::read_dir(dir) else {
        return;
    };
    for entry in entries.flatten() {
        let path = entry.path();
        let name = entry.file_name().to_string_lossy().into_owned();
        if path.is_dir() {
            if !matches!(
                name.as_str(),
                ".git" | "node_modules" | "vendor" | "out" | "bin"
            ) {
                walk(&path, out);
            }
        } else if path
            .extension()
            .is_some_and(|e| e.eq_ignore_ascii_case("yaml") || e.eq_ignore_ascii_case("yml"))
        {
            out.push(path);
        }
    }
}

/// Fixtures of semaphore that are invalid on purpose.
fn is_invalid_fixture(name: &str) -> bool {
    name.contains("/invalid")
        || name.contains("invalid.yaml")
        || name.contains("-bad")
        || name.contains("/invalid-")
}

fn markdown_blocks(text: &str) -> Vec<String> {
    let mut blocks = Vec::new();
    let mut current: Option<String> = None;
    for line in text.lines() {
        match (&mut current, line.trim_start()) {
            (None, l) if l == "```yaml" || l == "```yml" => current = Some(String::new()),
            (Some(_), l) if l.starts_with("```") => blocks.extend(current.take()),
            (Some(buf), _) => {
                buf.push_str(line);
                buf.push('\n');
            }
            _ => {}
        }
    }
    blocks
}

enum Kind {
    Bootstrap,
    Segments,
    FlagSetDoc,
    SetFile,
    Flags,
}

fn classify(text: &str) -> Option<Kind> {
    let Ok(Value::Mapping(map)) = yaml_serde::from_str::<Value>(text) else {
        return None;
    };
    let has = |k: &str| map.get(k).is_some();
    if map.get("version") == Some(&Value::Number(2.into())) {
        return Some(Kind::Bootstrap);
    }
    match map.get("kind").and_then(Value::as_str) {
        Some("Segments") => return Some(Kind::Segments),
        Some("FlagSet") => return Some(Kind::FlagSetDoc),
        Some(_) => return None,
        None => {}
    }
    let lists = |k: &str| map.get(k).is_none_or(Value::is_sequence);
    if (has("flags") || has("segments") || has("apiKeys")) && lists("flags") && lists("segments") {
        let known = ["name", "apiKeys", "flags", "segments"];
        if map
            .keys()
            .all(|k| k.as_str().is_some_and(|s| known.contains(&s)))
        {
            return Some(Kind::SetFile);
        }
    }
    let flaggy = !map.is_empty()
        && map.values().all(|v| {
            v.as_mapping()
                .is_some_and(|m| m.get("variations").is_some() || m.get("defaultRule").is_some())
        });
    flaggy.then_some(Kind::Flags)
}

/// The Markdown pages below `top`, outside `node_modules`.
fn markdown_pages(top: PathBuf) -> Vec<PathBuf> {
    let mut pages = Vec::new();
    let mut stack = vec![top];
    while let Some(dir) = stack.pop() {
        let Ok(entries) = std::fs::read_dir(&dir) else {
            continue;
        };
        for entry in entries.flatten() {
            let p = entry.path();
            if p.is_dir() {
                if entry.file_name() != "node_modules" {
                    stack.push(p);
                }
            } else if p.extension().is_some_and(|e| e == "md") {
                pages.push(p);
            }
        }
    }
    pages
}

/// Every YAML file and every yaml block of a Markdown page below the given directories, by path relative to root.
fn collect_documents(root: &Path) -> Vec<(String, String)> {
    let mut files = Vec::new();
    for sub in [
        "flagspec",
        "internal",
        "testdata",
        "examples",
        "openfeature",
        "docs",
        "retriever",
        "cmd",
    ] {
        walk(&root.join(sub), &mut files);
    }
    files.sort();
    let relative = |p: &Path| {
        p.strip_prefix(root)
            .map_or_else(|_| p.display().to_string(), |r| r.display().to_string())
    };
    let mut documents: Vec<(String, String)> = files
        .iter()
        .filter_map(|f| std::fs::read_to_string(f).ok().map(|t| (relative(f), t)))
        .collect();
    let mut pages = markdown_pages(root.join("docs"));
    pages.sort();
    for page in pages {
        let Ok(text) = std::fs::read_to_string(&page) else {
            continue;
        };
        for (i, block) in markdown_blocks(&text).into_iter().enumerate() {
            documents.push((
                format!("{}#{}", relative(&page), i.saturating_add(1)),
                block,
            ));
        }
    }
    documents
}

fn load(kind: &Kind, text: &str) -> Result<(), ConfigError> {
    match kind {
        Kind::Bootstrap => semaffore_testhelpers::bootstrap(text).map(drop),
        Kind::Segments => semaffore_testhelpers::segments_document(text).map(drop),
        Kind::FlagSetDoc => FlagSetDocument::from_yaml(text).map(drop),
        Kind::SetFile => set_file_from_yaml(text).map(drop),
        Kind::Flags => semaffore_testhelpers::flags(text).map(drop),
    }
}

#[rstest]
#[cfg_attr(
    miri,
    ignore = "reads the semaphore tree from disk, which Miri isolation refuses"
)]
fn every_in_scope_semaphore_document_loads() {
    let Ok(root) = std::env::var("SEMAPHORE_SRC") else {
        println!(
            "SKIPPED: SEMAPHORE_SRC is not set; point it at a semaphore checkout to run the tree walk"
        );
        return;
    };
    let documents = collect_documents(&PathBuf::from(root));
    let (mut loaded, mut refused, mut skipped, mut expected_invalid) =
        (0_usize, 0_usize, 0_usize, 0_usize);
    let mut reasons: std::collections::BTreeMap<String, usize> = std::collections::BTreeMap::new();
    let mut failures = Vec::new();
    for (name, text) in &documents {
        let Some(kind) = classify(text) else {
            skipped = skipped.saturating_add(1);
            continue;
        };
        match load(&kind, text) {
            Ok(()) => loaded = loaded.saturating_add(1),
            Err(ConfigError::NotSupported { key }) => {
                refused = refused.saturating_add(1);
                let entry = reasons
                    .entry(key.split(':').next().unwrap_or(&key).to_owned())
                    .or_default();
                *entry = entry.saturating_add(1);
            }
            Err(_) if is_invalid_fixture(name) => {
                expected_invalid = expected_invalid.saturating_add(1);
            }
            Err(other) => failures.push(format!("{name}: {other}")),
        }
    }
    println!(
        "documents seen {}, not in scope or not a document {skipped}",
        documents.len()
    );
    println!("expected invalid (fixtures that must fail): {expected_invalid}");
    println!(
        "loaded {loaded}, refused (not supported) {refused}, failed {}",
        failures.len()
    );
    for (reason, n) in &reasons {
        println!("  refused {n}x: {reason}");
    }
    for f in &failures {
        println!("  FAILED {f}");
    }
    assert!(loaded > 0, "no document loaded");
    assert!(
        failures.is_empty(),
        "{} documents failed to load",
        failures.len()
    );
}
