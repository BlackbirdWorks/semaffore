#![no_main]

//! Fuzz target for `Query::parse` and `JsonLogic::compile` alone: any text up to the size limits of the engine, and at
//! and past them, with what is accepted inside what the engine states.

use libfuzzer_sys::fuzz_target;
use semaffore_testhelpers::rulecase::compiled;

fuzz_target!(|data: &[u8]| compiled::check(&compiled::text(data)));
