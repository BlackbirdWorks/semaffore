# Developer and architecture documentation

For people who work on Semaffore itself. Users of the relay do not need these pages: start at the
[user guide](../userguide/overview.md) (hosted at [semaffore.blackbirdworks.dev](https://semaffore.blackbirdworks.dev/)).

- [Architecture and engineering notes](architecture.md): runtime mechanics, internal bounds and memory/CPU notes,
  `semaffore check` truncation rules, log/metric schemas, and the full engineering parity list against Semaphore v1.16.0.
- [Development](development.md): building, testing, CI task matrix, and release operations.
- [Releasing](releasing.md): cutting, building (PGO), verifying, and troubleshooting releases; updating the toolkit pin.
- [AGENTS.md](../../AGENTS.md): repository rules, crate layout, Rust/async/testing conventions, and documentation rules.
- [fuzz/README.md](../../fuzz/README.md): fuzz targets, seed corpora, and handling crashing inputs.
- [tools/golden/README.md](../../tools/golden/README.md): golden vector recorders and drift checks.
- Differential test harness: `crates/semaffore/tests/differential.rs`.
