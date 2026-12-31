//! Prints the functions of the repository over the cognitive complexity limit (`task complexity`).

use std::io::Write;
use std::path::Path;

use semaffore_testhelpers::complexity::{LIMIT, over_the_limit};

fn main() -> std::io::Result<()> {
    let (_, over) = over_the_limit(&Path::new(env!("CARGO_MANIFEST_DIR")).join("../.."))?;
    let mut out = std::io::stdout().lock();
    for line in &over {
        writeln!(out, "{line}")?;
    }
    writeln!(out, "{} functions over {LIMIT}", over.len())
}
