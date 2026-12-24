#![no_main]

//! Fuzz target for the evaluation of JSON Logic rules: rules and contexts from a grammar, each inside its budget.

#[path = "../../crates/semaffore-testhelpers/src/rulecase/context.rs"]
mod context;
#[path = "../../crates/semaffore-testhelpers/src/rulecase/jsonlogic.rs"]
mod jsonlogic;

use libfuzzer_sys::fuzz_target;

fuzz_target!(|data: &[u8]| {
    if let Ok(case) = jsonlogic::Case::from_bytes(data) {
        case.check();
    }
});
