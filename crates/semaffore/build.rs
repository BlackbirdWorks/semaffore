//! A sanitizer checks the memory the system allocator hands out, so the relay's own allocator is left out of such a
//! build (`system_allocator`). Miri is told apart by its own `cfg(miri)`.

use std::io::Write;

fn main() -> std::io::Result<()> {
    let mut out = std::io::stdout();
    writeln!(out, "cargo::rerun-if-changed=build.rs")?;
    writeln!(out, "cargo::rustc-check-cfg=cfg(system_allocator)")?;
    // set by cargo from `rustc --print cfg`, which names the sanitizer on the nightly toolchain that has one
    if std::env::var_os("CARGO_CFG_SANITIZE").is_some() {
        writeln!(out, "cargo::rustc-cfg=system_allocator")?;
    }
    Ok(())
}
