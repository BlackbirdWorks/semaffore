# AGENTS.md

Working rules of this repository.

- Strict lints from `[workspace.lints]`; each crate has `[lints] workspace = true`. Fix the code. No crate-level or
  module-level `#![allow]`; a single item may carry `#[expect(clippy::x, reason = "...")]` with a specific reason.
- Reading a document: unknown keys are errors where semaphore's reader is strict; a known key that semaffore does not
  implement is `ConfigError::NotSupported`, never ignored.
- UTC everywhere: a zone-less time is UTC, internal times and output are UTC.
- No secrets, not even fake ones, in code, tests or docs. A test keeps a secret-looking value base64-encoded and
  decodes it; logs never carry keys, ids or user data.
- Conventional Commits, signed commits. Every change is a pull request; `ci-ok` must be green; no direct push to `main`.
- Gates before a commit: `cargo fmt --all --check`, `cargo clippy --workspace --all-targets --all-features -- -D
  warnings`, `cargo test --workspace -j 3`.

## Architecture

Hexagonal: the core owns the ports, adapters implement them, only the binary wires them. The direction is enforced by
the crate graph (a core crate does not depend on an adapter, so a wrong import does not compile).

- Core, no store, HTTP or AWS client: `semaffore-config` (documents), `semaffore-rules` (query language),
  `semaffore-eval` (flag evaluation), `semaffore-core` (ports `Source`, `Store`, `Ticker`, `Waiter`; loader, poller,
  segment resolver with LRU, readiness, snapshot swap; tokio only for `sync`, `time`, `fs`, `select!`).
- Adapters, each depends on `semaffore-core` (http also on eval): `semaffore-file`, `semaffore-s3` (AWS SDK),
  `semaffore-valkey` (the official GLIDE client), `semaffore-http` (axum: OFREP routes, probes, key authentication).
- Wiring: the `semaffore` crate (`wire.rs`: bootstrap to adapters, startup modes; `app.rs`: run and shutdown order).
  Its `tests/` hold the end-to-end tests; test doubles of the ports live in the tests of the crate that owns the port.

Add an adapter in five steps:
1. New crate `semaffore-<name>` depending on `semaffore-core` (and `semaffore-config` for its settings), nothing else
   from the workspace; the client library stays inside it.
2. Implement the port trait of the core (`Source` for flags, `Store` for segment membership).
3. Make its errors one `thiserror` enum; logs and errors never carry keys, ids or credentials.
4. Add its connection kind to `semaffore-config`, and one arm in `crates/semaffore/src/wire.rs`.
5. Test the adapter alone against the real service or an emulator (feature `emulator`), and through `wire` end to end.

Public items are `pub` inside private modules where `unreachable_pub` and `clippy::redundant_pub_crate` clash; no allow.

## Rust rules

Each rule: the rule, then how it is checked. Typed structs for known keys; `serde_norway::Value` or maps only for user
data (flag variations, metadata, evaluation context) and free-form `client` blocks.

1. Make invalid states unrepresentable: enums with data, not flag fields or optional pairs; newtypes for identifiers
   (flag key, flag set name, variation, segment, API key, connection name); parse at the edge, pass typed values inward.
   Check: review; `ApiKey` is the first newtype (rows in `semaffore-config/tests/apikey.rs`).
2. Errors are values: `Result` everywhere, one `thiserror` enum per library crate, no `unwrap`/`expect`/`panic` outside
   tests, context where an error crosses a crate, error texts and logs never carry keys, credentials or user data.
   Check: clippy `unwrap_used`, `expect_used`, `panic`; the 401 bodies are fixed texts (replayed fixtures).
3. Borrow by default, own at boundaries: parameters `&str`/`&[T]`/`impl AsRef`, returns owned, no clone to quiet the
   borrow checker. Check: review of `.clone()`/`.to_owned()` on the request path.
4. No `unsafe`. Check: `unsafe_code = "forbid"`.
5. Small traits at the consumer, concrete types on hot paths, `dyn`/generics only where a second implementation exists
   (a test double counts). Check: review of every `trait` and `dyn`.
6. Immutable shared state: an `Arc` of a snapshot swapped whole (`ArcSwap`), no lock around a mutable map on the request
   path. Check: grep for `Mutex`/`RwLock` in `crates/*/src`.
7. Async discipline: no lock across `.await`; no blocking call on the runtime (file and DNS I/O through `tokio::fs` or
   `spawn_blocking`); every spawned task has an owner that awaits or cancels it; bounded channels only; a timeout on every
   outgoing call. Check: grep for `tokio::spawn`, `std::fs`, `thread::sleep`, `unbounded`.
8. Explicit conversions: `From`/`TryFrom`, not `as`; checked or saturating arithmetic. Check: clippy `as_conversions`,
   `arithmetic_side_effects`.
9. Few crates, few dependencies: each dependency justified in one line in the state file; `cargo deny` clean.
   Check: `task deny` (`deny.toml`).
10. Visibility as design: private by default, `pub(crate)` next, `pub` only for the real API, every public item
    documented. Check: `unreachable_pub`, `missing_docs`.
11. Tests go through the public API, table style, time and I/O injected through traits, no sleeps.
    Check: review; tests live in `crates/*/tests`.
12. Tools hold the line: rustfmt, clippy pedantic as errors, no blanket allow. Check: `task lint`.
