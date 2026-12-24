#![no_main]

//! Fuzz target for the JSON form of a flag: a flag file is read, each flag is written, read back and written again.

use libfuzzer_sys::fuzz_target;
use semaffore_config::{Flags, gojson};

// Cap input length because unclosed YAML flow nesting is quadratic in the scanner (issue #91).
const MAX_INPUT_LEN: usize = 4096;

/// The flags of a file that holds `json` alone, written again. `None` when the reader refuses the text.
fn rewrite(json: &[u8]) -> Option<Vec<u8>> {
    let text = format!("{{\"f\":{}}}", std::str::from_utf8(json).ok()?);
    let (flags, _) = Flags::from_yaml_noting(&text).ok()?;
    gojson::to_vec(flags.0.get("f")?).ok()
}

fuzz_target!(|data: &[u8]| {
    if data.len() > MAX_INPUT_LEN {
        return;
    }
    let Ok(text) = std::str::from_utf8(data) else {
        return;
    };
    let Ok((flags, _)) = Flags::from_yaml_noting(text) else {
        return;
    };
    for flag in flags.0.values() {
        // a flag with a value that JSON cannot carry is not written
        let Ok(written) = gojson::to_vec(flag) else {
            continue;
        };
        // without the nesting limit of the JSON reader: the YAML reader allows more levels than it does
        let mut reader = serde_json::Deserializer::from_slice(&written);
        reader.disable_recursion_limit();
        let mut read = reader.into_iter::<serde_json::Value>();
        assert!(matches!(read.next(), Some(Ok(_))));
        // and nothing after it
        assert!(read.next().is_none());
        // the first reading back may change a text once (`-0` reads as the integer 0); after that it is stable
        if let Some(second) = rewrite(&written)
            && let Some(third) = rewrite(&second)
        {
            assert_eq!(second, third);
        }
    }
});
