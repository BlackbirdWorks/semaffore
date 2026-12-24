#![no_main]

//! Fuzz target for the query language: rules and contexts from a grammar, with every answer a segment can give.

#[path = "../../crates/semaffore-testhelpers/src/rulecase/context.rs"]
mod context;
#[path = "../../crates/semaffore-testhelpers/src/rulecase/query.rs"]
mod query;

use libfuzzer_sys::fuzz_target;

fuzz_target!(|data: &[u8]| {
    if let Ok(case) = query::Case::from_bytes(data) {
        case.check();
    }
    // the same bytes as two versions, one on each line
    let text = String::from_utf8_lossy(data);
    if let Some((left, right)) = text.split_once('\n') {
        query::check_versions(left, right);
    }
});
