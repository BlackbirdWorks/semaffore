#![no_main]

//! Fuzz target for the keys of the segments and the normalisation of ids: no two segment, layout and member triples
//! share a key, and normalising an id twice is normalising it once.

use arbitrary::Arbitrary;
use libfuzzer_sys::fuzz_target;
use semaffore_config::Layout;
use semaffore_core::segments::{Normalize, default_key, meta_key, normalize_id};

/// The characters of a segment name, as the segments file allows them.
const NAME_CHARS: &[u8] = b"abcdefghijklmnopqrstuvwxyz0123456789_-";
const MAX_NAME: usize = 64;

#[derive(Arbitrary, Debug)]
struct Triple {
    name: Vec<u8>,
    keys_layout: bool,
    member: String,
}

#[derive(Arbitrary, Debug)]
struct Input {
    prefix: String,
    first: Triple,
    second: Triple,
}

fn name(bytes: &[u8]) -> String {
    let name: String = bytes
        .iter()
        .take(MAX_NAME)
        .map(|b| char::from(NAME_CHARS[usize::from(*b) % NAME_CHARS.len()]))
        .collect();
    if name.is_empty() {
        "a".to_owned()
    } else {
        name
    }
}

/// The key a lookup of the triple reads: the set, or the key of the one member.
fn key(prefix: &str, triple: &Triple) -> String {
    let name = name(&triple.name);
    if triple.keys_layout {
        format!(
            "{}{}",
            default_key(prefix, &name, Layout::Keys),
            triple.member
        )
    } else {
        default_key(prefix, &name, Layout::Set)
    }
}

fuzz_target!(|input: Input| {
    let Input {
        prefix,
        first,
        second,
    } = &input;
    let same = name(&first.name) == name(&second.name)
        && first.keys_layout == second.keys_layout
        && (!first.keys_layout || first.member == second.member);
    assert_eq!(key(prefix, first) == key(prefix, second), same);
    assert_ne!(key(prefix, first), meta_key(prefix, &name(&second.name)));

    for norm in [Normalize::None, Normalize::TrimLower] {
        if let Ok(once) = normalize_id(norm, &first.member, 0) {
            assert_eq!(normalize_id(norm, &once, 0), Ok(once.clone()));
        }
    }
});
