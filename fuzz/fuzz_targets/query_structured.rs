#![no_main]

//! Fuzz target for the query language: rules and contexts from a grammar, with every answer a segment can give.

use libfuzzer_sys::fuzz_target;
use semaffore_testhelpers::rulecase::query;

fuzz_target!(|data: &[u8]| {
    if let Ok(case) = query::Case::from_bytes(data) {
        case.check();
    }
});
