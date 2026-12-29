//! `docs/userguide/reference/configuration.md` is held against the bootstrap schema (`semaffore_config::schema`, which `tests/schema.rs` of
//! that crate holds against the reader) and against the `SEMAPHORE_*` variables and the command line flags.

#![cfg(test)]

use std::collections::BTreeSet;
use std::path::Path;

use pulldown_cmark::{Event, Options, Parser, Tag, TagEnd};
use semaffore::cmdline::usage;
use semaffore::environment::ALL_VARIABLES;
use semaffore_config::schema::{BOOTSTRAP, Node};

/// The keys below `node`, in the spelling of the reference. A secret reference has one row for all of them.
fn schema_keys(node: &Node, at: &str, found: &mut BTreeSet<String>) {
    match node {
        Node::Value => {}
        Node::Map(value) => schema_keys(value, &format!("{at}.<name>"), found),
        Node::List(item) => schema_keys(item, &format!("{at}[]"), found),
        Node::Struct { fields, .. } => {
            if fields.iter().any(|(name, _)| *name == "fromEnv") {
                return;
            }
            for (name, below) in *fields {
                let path = if at.is_empty() {
                    (*name).to_owned()
                } else {
                    format!("{at}.{name}")
                };
                schema_keys(below, &path, found);
                found.insert(path);
            }
        }
    }
}

/// The code spans of the first cell of every row of the tables whose first heading is `heading`.
fn first_cells(document: &str, heading: &str) -> BTreeSet<String> {
    cells(document, heading, 0)
}

/// The code spans of the cell in `column` of every row of the tables whose first heading is `heading`.
fn cells(document: &str, heading: &str, column: usize) -> BTreeSet<String> {
    let mut found = BTreeSet::new();
    let (mut head, mut cell, mut wanted) = (false, 0_usize, false);
    for event in Parser::new_ext(document, Options::ENABLE_TABLES) {
        match event {
            Event::Start(Tag::TableHead) => (head, cell) = (true, 0),
            Event::End(TagEnd::TableHead) => head = false,
            Event::Start(Tag::TableRow) => cell = 0,
            Event::End(TagEnd::TableCell) => cell = cell.saturating_add(1),
            Event::End(TagEnd::Table) => wanted = false,
            Event::Text(text) if head && cell == 0 => wanted = &*text == heading,
            Event::Code(code) if wanted && !head && cell == column => {
                found.insert(code.to_string());
            }
            _ => {}
        }
    }
    found
}

fn reference() -> String {
    let path = Path::new(env!("CARGO_MANIFEST_DIR"))
        .join("../../docs/userguide/reference/configuration.md");
    std::fs::read_to_string(path).unwrap()
}

#[test]
fn the_reference_names_the_keys_of_the_schema_and_no_other() {
    let mut schema = BTreeSet::new();
    schema_keys(BOOTSTRAP, "", &mut schema);
    let documented = first_cells(&reference(), "Key");
    let missing: Vec<_> = schema.difference(&documented).collect();
    let unknown: Vec<_> = documented.difference(&schema).collect();
    assert_eq!(
        (missing, unknown),
        (Vec::new(), Vec::new()),
        "(keys that docs/userguide/reference/configuration.md lacks, keys it names that the schema does not have)"
    );
}

#[test]
fn the_reference_names_the_variables_of_the_relay_and_no_other() {
    let documented = first_cells(&reference(), "Variable");
    let read: BTreeSet<String> = ALL_VARIABLES
        .iter()
        .map(|name| (*name).to_owned())
        .collect();
    assert_eq!(documented, read);
}

#[test]
fn the_reference_names_the_flags_of_the_relay_and_no_other() {
    let documented = cells(&reference(), "Variable", 1);
    // every flag with a value, as the help lists it: `--config=FILE`
    let read: BTreeSet<String> = usage()
        .split_whitespace()
        .filter_map(|word| word.split_once('='))
        .filter(|(flag, _)| flag.starts_with("--"))
        .map(|(flag, _)| flag.to_owned())
        .collect();
    assert_eq!(documented, read);
}
