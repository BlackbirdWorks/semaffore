//! Functions of `crates/*/src` over cognitive complexity 15 by the published definition (`task complexity` prints
//! them). Their number may only fall; at zero this becomes a plain gate. The list is printed when the test fails, or when
//! `SEMAFFORE_COMPLEXITY_LIST` is set, as `task complexity` does.

#![cfg(test)]

use std::io::Write;
use std::path::{Path, PathBuf};

use rstest::rstest;
use semaffore_testhelpers::complexity::complexity_of;

const LIMIT: u32 = 15;
/// Lower this with every split.
const CEILING: usize = 72;

/// The Rust files under `directory`.
fn sources(directory: &Path) -> Vec<PathBuf> {
    std::fs::read_dir(directory)
        .unwrap()
        .map(|entry| entry.unwrap().path())
        .flat_map(|path| match path.extension() {
            _ if path.is_dir() => sources(&path),
            Some(extension) if extension == "rs" => vec![path],
            _ => Vec::new(),
        })
        .collect()
}

/// `score  file  function` of every function over the limit, highest score first.
fn over_the_limit() -> Vec<String> {
    let crates = Path::new(env!("CARGO_MANIFEST_DIR")).join("..");
    let files: Vec<PathBuf> = std::fs::read_dir(&crates)
        .unwrap()
        .map(|entry| entry.unwrap().path().join("src"))
        .flat_map(|src| sources(&src))
        .collect();
    assert!(files.len() > 100, "{files:?}");

    let mut over: Vec<(u32, String)> = files
        .iter()
        .flat_map(|file| {
            let name = file.strip_prefix(&crates).unwrap().display().to_string();
            complexity_of(&std::fs::read_to_string(file).unwrap())
                .unwrap()
                .into_iter()
                .filter(|scored| scored.score > LIMIT)
                .map(move |scored| (scored.score, format!("crates/{name}  {}", scored.name)))
        })
        .collect();
    over.sort_by(|a, b| b.0.cmp(&a.0).then_with(|| a.1.cmp(&b.1)));
    over.into_iter()
        .map(|(score, place)| format!("{score:>3}  {place}"))
        .collect()
}

#[rstest]
fn no_more_functions_are_over_the_limit_than_before() {
    let over = over_the_limit();
    let list = over.join("\n");
    if std::env::var_os("SEMAFFORE_COMPLEXITY_LIST").is_some() {
        let mut out = std::io::stdout().lock();
        writeln!(out, "{list}\n{} functions over {LIMIT}", over.len()).unwrap();
    }

    assert!(
        over.len() <= CEILING,
        "{} functions over {LIMIT}, {CEILING} allowed; split the new one:\n{list}",
        over.len()
    );
}
