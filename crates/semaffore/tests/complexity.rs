//! Functions of `crates/*/src` over cognitive complexity 15 by the published definition (`task complexity` prints
//! them). Their number may only fall; at zero this becomes a plain gate. The list is printed when the test fails.

#![cfg(test)]

use std::path::Path;

use rstest::rstest;
use semaffore_testhelpers::complexity::{LIMIT, over_the_limit};

/// Lower this with every split.
const CEILING: usize = 45;

#[rstest]
fn no_more_functions_are_over_the_limit_than_before() {
    let (files, over) = over_the_limit(&Path::new(env!("CARGO_MANIFEST_DIR")).join("..")).unwrap();
    let list = over.join("\n");

    assert!(files > 100, "{files}");
    assert!(
        over.len() <= CEILING,
        "{} functions over {LIMIT}, {CEILING} allowed; split the new one:\n{list}",
        over.len()
    );
}
