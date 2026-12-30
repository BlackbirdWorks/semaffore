#![no_main]

//! Fuzz target for the evaluation of JSON Logic rules: rules and contexts from a grammar, each inside its budget.

use libfuzzer_sys::fuzz_target;
use semaffore_testhelpers::rulecase::jsonlogic;

fuzz_target!(|data: &[u8]| {
    if let Ok(case) = jsonlogic::Case::from_bytes(data) {
        case.check();
    }
});
