#![no_main]

//! Fuzz target for `Query::parse` and `JsonLogic::compile` alone: any text up to the size limits of the engine, and a
//! compiled size within what the engine states.

use libfuzzer_sys::fuzz_target;
use semaffore_rules::jsonlogic::{MAX_JSONLOGIC_NODES, MAX_WEIGHT_PER_BYTE, WEIGHT_SLACK};
use semaffore_rules::limits::MAX_SEGMENT_TERMS;
use semaffore_rules::{JsonLogic, Query};

fuzz_target!(|data: &[u8]| {
    let text = String::from_utf8_lossy(data);
    if let Ok(query) = Query::parse(&text) {
        assert!(query.terms.len() <= MAX_SEGMENT_TERMS);
    }
    if let Ok((logic, terms)) = JsonLogic::compile(&text) {
        assert!(terms.len() <= MAX_SEGMENT_TERMS);
        assert!(logic.nodes() <= MAX_JSONLOGIC_NODES, "{}", logic.nodes());
        // the text itself is kept beside the compiled form
        let most = text.len() * (MAX_WEIGHT_PER_BYTE + 1) + WEIGHT_SLACK;
        assert!(logic.weight() <= most, "{} of {most}", logic.weight());
    }
});
