//! The gate: no function, in product code, tests, benches, fuzz targets or test support, is over cognitive complexity
//! 15 by the published definition (`task complexity` prints any that is).

#![cfg(test)]

use std::path::Path;

use rstest::rstest;
use semaffore_testhelpers::complexity::{LIMIT, over_the_limit};

#[rstest]
fn no_function_is_over_the_limit() {
    let (files, over) =
        over_the_limit(&Path::new(env!("CARGO_MANIFEST_DIR")).join("../..")).unwrap();

    assert!(files > 100, "{files}");
    assert!(
        over.is_empty(),
        "{} functions over {LIMIT}; split them:\n{}",
        over.len(),
        over.join("\n")
    );
}
