#![no_main]

//! Fuzz target for the Valkey reply decoders: scan page, metadata, version, cluster slots and lookup answers over any
//! reply tree. Error replies cannot be built outside the client library; the scripted-server rows cover them.

use arbitrary::{Arbitrary, Unstructured};
use libfuzzer_sys::fuzz_target;
use semaffore_core::segments::{Command, MetaRead};
use semaffore_valkey::ValkeyValue;
use semaffore_valkey::reply::{
    META_FIELDS, Scan, Step, decode_meta, decode_replies, decode_version, slot_ranges,
};

const MAX_DEPTH: u8 = 4;
const MAX_ITEMS: u8 = 8;

/// A reply tree, so the fuzzer chooses every shape and every byte.
fn value(input: &mut Unstructured<'_>, depth: u8) -> arbitrary::Result<ValkeyValue> {
    let kinds = if depth < MAX_DEPTH { 10 } else { 8 };
    Ok(match input.int_in_range(0..=kinds - 1)? {
        0 => ValkeyValue::Nil,
        1 => ValkeyValue::Int(i64::arbitrary(input)?),
        2 => ValkeyValue::BulkString(Vec::<u8>::arbitrary(input)?.into()),
        3 => ValkeyValue::SimpleString(String::arbitrary(input)?),
        4 => ValkeyValue::Okay,
        5 => ValkeyValue::Boolean(bool::arbitrary(input)?),
        6 => ValkeyValue::Double(f64::arbitrary(input)?),
        7 => ValkeyValue::BulkString(input.int_in_range(0..=99_u32)?.to_string().into()),
        8 => ValkeyValue::Array(values(input, depth)?),
        _ => ValkeyValue::Set(values(input, depth)?),
    })
}

fn values(input: &mut Unstructured<'_>, depth: u8) -> arbitrary::Result<Vec<ValkeyValue>> {
    let len = input.int_in_range(0..=MAX_ITEMS)?;
    (0..len).map(|_| value(input, depth + 1)).collect()
}

fn check(input: &mut Unstructured<'_>) -> arbitrary::Result<()> {
    let mut scan = Scan::default();
    for _ in 0..MAX_ITEMS {
        let before = scan.cursor();
        match scan.page(value(input, 0)?) {
            Ok(Step::More(next)) => {
                assert_ne!(next.cursor(), 0);
                assert_ne!(next.cursor(), before);
                scan = next;
            }
            Ok(Step::Done(_)) | Err(_) => break,
        }
    }

    let reply = value(input, 0)?;
    let meta = decode_meta(&reply);
    if !matches!(&reply, ValkeyValue::Array(items) if items.len() == META_FIELDS.len()) {
        assert!(matches!(meta, MetaRead::Bad));
    }
    if let Ok(Some(token)) = decode_version(&reply) {
        let ValkeyValue::BulkString(bytes) = &reply else {
            panic!("a token of a reply that is no string");
        };
        let other = decode_version(&ValkeyValue::BulkString(
            [bytes.as_ref(), b"x"].concat().into(),
        ));
        assert_ne!(other, Ok(Some(token)));
    }
    for (_, _, (host, _)) in slot_ranges(&reply) {
        assert!(!host.is_empty() && host != "?");
    }

    let ids = (0..input.int_in_range(0..=MAX_ITEMS)?)
        .map(|n| n.to_string())
        .collect();
    let commands = [
        Command::Exists {
            key: "e".to_owned(),
        },
        Command::Members {
            key: "m".to_owned(),
            ids,
        },
    ];
    let answers = vec![Ok(value(input, 0)?), Ok(value(input, 0)?)];
    if let Ok(got) = decode_replies(&commands, answers) {
        assert_eq!(got.len(), commands.len());
    }
    Ok(())
}

fuzz_target!(|data: &[u8]| {
    // running out of bytes ends the input, it is not a finding
    let _ = check(&mut Unstructured::new(data));
});
