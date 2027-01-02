# AGENTS.md

Working rules of this repository.

- Strict lints from `[workspace.lints]`; each crate has `[lints] workspace = true`. Fix the code.
- Functions stay at Clippy cognitive complexity 13 or under (`clippy.toml`); a function over it is split, never excused.
- No function, in product code, tests, benches, fuzz targets or test support, is over cognitive complexity 15 by the
  published definition, which counts nesting (`crates/semaffore/tests/complexity.rs`, `task complexity`); a function
  over it is split by meaning, never excused.
- No `#[allow]` or `#[expect]` anywhere.
- Standard packages before own code. An encoder, writer, parser, scanner, decoder, future, protocol step or data
  structure that `std` or a maintained open-source crate provides is taken from there, with its settings, and never
  written by hand: JSON is written by `serde` (`Serialize` through `serde_json`, with the Go formatter for Go's forms), a
  request span is entered with `tracing`'s `Instrument`. This holds for performance work too: a faster hand-written form
  is not taken. Own code of this kind needs the owner's accept, named in the pull request. Accepted so far, both kept
  for parity with the Go relay: the Go forms of JSON strings and numbers behind `serde_json`'s formatter hook
  (`semaffore-config/src/gojson.rs`) and the flag date reader (`semaffore-config/src/date.rs`).
  Accepted as well, for the model build only and never in a shipped build: the loom stand-ins for `parking_lot`'s
  mutex and `arc-swap` (`semaffore-breaker/src/sync.rs`, under `cfg(loom)`), since neither crate runs under loom.
  Accepted for speed, with its storage from a crate: the step that hands a full `ArrayVec<u8, 512>` of digest parts to
  SHA-256 and sends an oversize part straight through (`semaffore-config/src/framed.rs`); `std::io::BufWriter` does the
  same with one heap allocation per bulk request.
  Accepted for speed as well: the selective single-flag evaluation context decoder
  (`semaffore-http/src/request.rs`: `decode_eval_context_for`, `SelectiveTop`, `SelectiveContext`, `ValidateSkip`),
  built on `serde_json`'s deserializer and falling back to `decode_eval_context` for repeated, escaped, wide, or deep
  objects; and the per-relay cached-answer byte budget (`semaffore-eval/src/written.rs`: `HeldBudget`,
  `HeldReservation`), since `semaffore-eval` is a pure synchronous core crate without `tokio`.
- Reading a document: unknown keys are errors where semaphore's reader is strict. A bootstrap key that semaphore knows
  and semaffore does not implement is ignored, the relay starts, and one `warn` line names it. Refused all the same: what
  the relay cannot run without or what would widen exposure (flags, segments or usage counts through a connection with
  no adapter, Sentinel, a unix socket, `tls.serverName`, an S3 `caBundleFile`); a flag set file or a segment definition
  that names such a connection keeps its flag set from being served, with an `error` line.
- UTC everywhere: a zone-less time is UTC, internal times and output are UTC.
- No secret-shaped literal in code, tests, fixtures or docs, real or fake. A test builds its sample values at run time
  from plain words with `semaffore_testhelpers::word_of` and `joined`; a fixture holds placeholders that the test fills
  with `fill`; docs use obvious placeholders. `crates/semaffore/tests/repository_keys.rs` enforces this. Logs never
  carry keys, ids or user data.
- Conventional Commits, signed commits. Every change is a pull request; `ci-ok` must be green; no direct push to `main`.
- Gates before a commit: see "Tools and before committing" at the end; its `cargo clippy` line is the full one, with
  `--all-targets --all-features`.
- Parity: this relay acts exactly like the Go relay `semaphore` for OFREP, S3 flag sets and Valkey segments. A
  behaviour difference is a defect. Port the Go function and its Go test one to one, do not paraphrase. Streams and
  in-process evaluation are in scope; the Prometheus endpoint and the admin API are out. Correctness and parity come
  first; performance is never a merge gate.
- Pull request text says what is left undone.
- No machine-local paths, hostnames or session links in the repository, commits or pull requests.
- No `println!`, `eprintln!` or `dbg!`; log with `tracing`. No commented-out code, no debug output in a commit.
- Comments say why, never what. No comment that repeats the name or the task, none that restates a prompt.

## Architecture

Hexagonal: the core owns the ports, adapters implement them, only the binary wires them. The direction is enforced by
the crate graph (a core crate does not depend on an adapter, so a wrong import does not compile).

- Core, no store, HTTP or AWS client: `semaffore-config` (documents), `semaffore-rules` (query language),
  `semaffore-eval` (flag evaluation), `semaffore-core` (ports `Source`, `Store`, `Ticker`, `Waiter`;
  segment resolver with LRU, readiness, snapshot swap; tokio only for `sync`, `time`, `fs`, `rt`, `select!`),
  `semaffore-usage` (usage ledger and flush),
  `semaffore-segments` (segment watcher and held-set refresh),
  `semaffore-loader` (loader, lanes, poll loop, config-sync checks),
  `semaffore-stream` (the cap on open change streams, its shares and the drain; no HTTP type),
  `semaffore-breaker` (circuit breaker of a lookup segment, store recovery decisions, the claim of the retry of a
  refused transaction and the count of a stalled client's unanswered calls; no I/O),
  `semaffore-claims` (counters a request adds to and a background pass takes, model-checked; no I/O).
- Adapters, each depends on `semaffore-core` and `semaffore-config` (http also on eval, rules, usage and stream;
  valkey also on breaker; `semaffore-otel` depends on core, config, eval, usage and stream): `semaffore-file`, `semaffore-s3` (AWS SDK), `semaffore-valkey` (the official GLIDE client), `semaffore-http` (axum: OFREP routes, probes, key authentication).
- Wiring: the `semaffore` crate (`wire.rs`: bootstrap to adapters, startup modes; `app.rs` and `app/`: run and shutdown order).
  Its `tests/` hold the end-to-end tests; test doubles of the ports live in the tests of the crate that owns the port.

Add an adapter in five steps (a name such as `foo` stands for the new one):
1. New crate `crates/semaffore-foo`, listed in `members` of the root `Cargo.toml`, depending on `semaffore-core` (and
   `semaffore-config` for its settings), nothing else from the workspace; the client library stays inside it.
2. Implement the port: `Source` (`semaffore-core/src/source.rs`, flags), `Store` (`core/src/store.rs`,
   segment membership) or `UsageSink` (`core/src/usage.rs`, usage exporters).
   `crates/semaffore-loader/tests/segments/new_adapter.rs` is a source and a store written from the public API alone.
3. Make its errors one `thiserror` enum and map them into the port's error at the edge; logs and errors never carry
   keys, ids or credentials. A source answers `SourceError::failed(words)`; a used-up request limit is
   `SourceError::Throttled`, which `Limit::take` returns.
4. Plug it in. These are all the product files outside the new crate that change. A new connection kind edits
   `semaffore-config`, a core crate; no other core, HTTP, evaluation or rules crate changes.
   - New `crates/semaffore-config/src/connection/foo.rs`: the struct, `SERVES`, `check` and the rules it needs
     (`connection/file.rs` is the smallest; a kind with no start-up check reads `startup` with `rules::skip_only`).
   - `semaffore-config/src/connection.rs`: the `mod` and `pub use` lines, the `Connection` variant and its arm in
     `serves`, `check_declared`, `check`, `check_source`, `ignored_keys` and `client_block` (the compiler names each).
   - `semaffore-config/src/lib.rs`: re-export the struct.
   - If semaphore has the type: take its name out of the `serde` aliases of `Connection::Unsupported`
     (`connection.rs`), and out of `NOT_YET_TYPES` and `semaphore_serves` (`connection/unsupported.rs`). The compiler
     does not name these.
   - `crates/semaffore/src/wire.rs`: `build_foo`, which returns `Built`, and its arm in `build`; the arm in
     `exporter_target` (`wire/exporters.rs`) that refuses or takes it as an exporter's connection; a
     `WireError` variant for its build error.
   - The root `Cargo.toml` (`members`, step 1) and `crates/semaffore/Cargo.toml`.
   - An exporter also changes: `semaffore-config/src/bootstrap/exporters.rs` (an `ExporterKind` variant and any new key of
     `Exporter`), `rules.rs` (`exporters` and `exporter_bounds` hold the rules and texts of the valkey kind only),
     `ignored.rs` (take its name out of `UNSERVED_EXPORTERS`), `wire/exporters.rs` (`build_foo_usage_sink`) and `wire.rs` (its arm in
     `usage_exporters`).
5. Test the adapter alone against the real service or an emulator (feature `emulator`), with the port rows of
   `semaffore_testhelpers::conformance` (`source`, `store` or `usage_sink`), and through `wire` end to end.

Clippy's `redundant_pub_crate` is off for the workspace; rustc's `unreachable_pub` decides visibility.

## Rust rules

Each rule: the rule, then how it is checked. Typed structs for known keys; `serde_json::Value` or maps only for user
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
   path. Three exceptions, none held across a wait: the segment answers (held in `moka`'s concurrent cache; no lock
   of ours on a hit), the table of segment lookups in flight (`segments/flight.rs`) and the config-sync check's slot per flag set (`refresh.rs`),
   both a concurrent `DashMap`, which locks its shards inside.
   With tracing on, the `Mutex` of a round of that check (`refresh.rs`) is excepted too: held only to hand over its
   links, never across a wait. One more is the `Mutex` of the log budget of failed rules (`rulefail.rs`): a request takes
   it only when a rule failed to evaluate, never across a wait. One more is the `Mutex` of the store
   recovery (`semaffore-breaker/src/recovery.rs`): a request takes it only after a lookup failed and until
   each node a lookup failed at has served one again, is gone or has aged out, never across a wait.
   Check: grep for `Mutex`/`RwLock` in `crates/*/src`.
7. Async discipline: no lock across `.await`; no blocking call on the runtime (file and DNS I/O through `tokio::fs` or
   `spawn_blocking`); every spawned task has an owner that awaits or cancels it; bounded channels only; a timeout on every
   outgoing call. Check: grep for `tokio::spawn`, `std::fs`, `thread::sleep`, `unbounded`.
   Two async locks are held across a wait on purpose, and no other:
   - `gate` of a segment connection (`segments/meta.rs`): one metadata read of a connection at a time; safe because only
     background work takes it (the watcher waits, the build only tries it), never a request.
   - `Endpoint::rebuild` (`semaffore-valkey`): one client is made again for an endpoint with no primary; safe because a
     request takes it only after its own send found no primary (never on a healthy connection), the client it makes there
     is lazy, and the dial of the background task is bounded by the connect timeout.
8. Explicit conversions: `From`/`TryFrom`, not `as`; checked or saturating arithmetic. Check: clippy `as_conversions`,
   `arithmetic_side_effects`.
9. Few crates, few dependencies: each dependency justified in one line in the state file; `cargo deny` clean.
   Few does not mean own code in place of a crate: see "Standard packages before own code" above.
   Check: `task deny` (`deny.toml`).
10. Visibility as design: private by default, `pub(crate)` next, `pub` only for the real API, every public item
    documented. Check: `unreachable_pub`, `missing_docs`.
11. Tests go through the public API, table style, time and I/O injected through traits, no sleeps.
    Check: review (no sleeps: see Testing); tests live in `crates/*/tests`.
12. Tools hold the line: rustfmt, clippy pedantic as errors, no blanket allow. Check: `task lint`.
13. Doc comments on every public item, with `# Errors` where it returns `Result` (state which error and when).
    Check: `missing_docs = "deny"`; `# Errors` is expected in review (`clippy::missing_errors_doc` comes with pedantic).
14. Functions do one thing, return early, take at most 5 parameters (more: a struct). Check: review; clippy only stops at
    7 (`too_many_arguments`).
15. Types: private fields, derive `Debug`, `Clone`, `PartialEq`, `Default` where they are correct. A type that holds a
    credential or key does not derive a `Debug` that prints it: write `Debug` by hand and redact (see `ApiKey`).
    `Option<T>` over a sentinel value. Check: review.
16. Match exhaustively. No catch-all `_` on an enum of this repository, so a new variant breaks the build where it must be
    handled. `_` is fine for foreign types and integers. Check: review.
17. No wildcard imports, except a prelude. Imports keep the package name, no alias. Check: review.
18. Clones are written out (`.clone()`), never hidden in a closure to quiet the borrow checker. Prefer `&str`, `Cow<'_,
    str>` and `Vec::with_capacity` where the need is plain. No object pools for request data. Check: review.
19. Panics: the HTTP layer catches a handler panic and logs it; every background task catches and logs a panic, so
    the relay keeps serving. A flag source lane keeps its state and carries on; the usage flusher is run again after one
    flush interval, and the counts it had in hand at the panic are counted as dropped and are not sent again
    (`app/tasks.rs`, `flush.rs`). Check: `crates/semaffore-core/src/guard.rs`, and every place where a background task is
    guarded or joined, in `crates/semaffore-core/src/`, `crates/semaffore-file/src/`, `crates/semaffore-http/src/`,
    `crates/semaffore-loader/src/`, `crates/semaffore-segments/src/`, `crates/semaffore-valkey/src/` and
    `crates/semaffore/src/`; `crates/semaffore-http/tests/server/panic_catch.rs`.
20. Axum: handlers are `async` and return a `Result` with one central error type that renders the response; shared state
    is a state struct, not a global; CPU-bound or blocking work goes through `tokio::task::spawn_blocking`; tower layers
    carry timeouts and panic catching. Check: review.
21. Data shapes: typed structs for known keys, `serde_json::Value` or maps only for user metadata and evaluation
    context. Dependencies: AWS access through the official AWS SDK, Valkey through `valkey-glide`; unknown git dependencies
    are denied (`unknown-git = "deny"`); a new crate must pass `cargo deny`. Check: `task deny`.
22. Time: UTC everywhere. Code that waits or compares time takes the injected clock (`Clock`, `Ticker`, `Elapsed`, `Waiter`), not
    `Instant::now()` or `sleep`. Check: grep `std::thread::sleep`, `SystemTime::now`.
23. Secrets and logs: no secret, key, id, targeting key, user data or key fragment in a log line, error text or span. The
    bootstrap names where a secret lives (`Secret`: environment variable, base64 variable or file); the value is not kept
    in a type that prints. No secret-shaped literal, real or fake, in code, tests, fixtures or docs: tests build sample
    values at run time from plain words (`word_of`, `joined`), fixtures hold placeholders that the test fills (`fill`),
    docs use obvious placeholders; `crates/semaffore/tests/repository_keys.rs` enforces it. One opt-in exception on
    spans: `spanAttributes`, see Tracing. Check: review; `task secrets-check`.

## Tracing

The span tree follows the Go relay. A request gets a server span; below it the evaluation handler starts
`flagEvaluation` (one flag) or `AllFlagsState` (the bulk route), below that `segmentLookups` (only when segments are
asked), and below that one client span for each real Valkey send (named after the commands sent, for example `MULTI
SMISMEMBER EXEC`). A check of the flag sources that a client asks for has a root span of its own, `configsync check`, linked to the
requests that wait for it; the pass it asks for links to the check.
Background work (a flag source pass `flagsource poll`, a usage flush `exporter flush`) has its own root span in its own
trace, never under a request; the attribute `semaphore.work` tells the two apart. Each try of the dial that the relay makes for a Valkey connection is a
client span `valkey.dial`, a root of its own without `semaphore.work` (as in Go), with the class of a failure and never its text. Each read of the segment background work is one client span below its
`segments ...` root; the store port takes no `Trace` there, so the Valkey adapter reads the one of the pass from
`PassTrace`. Each S3 operation of a flag source pass is
one client span (`S3.ListObjectsV2`, `S3.GetObject`) below `flagsource poll`; the source port takes no `Trace`, so the
S3 adapter reads the one of the pass from `PassTrace`. A new outgoing call adds a span. A lookup that an open segment breaker refuses fails its `segmentLookups` span with `segment breaker open` and attributes of the breaker, which the Go relay does not do. Spans carry the flag key (`flagEvaluation.flagName`) and the client address (`client.address`), as in Go, and no
evaluation context, targeting key, flag value, credential or error text.

One opt-in exception, `spanAttributes`, as in Go (`pkgs/spanattr`): nothing is added unless it is named. The bootstrap
(`observability.tracing.spanAttributes`) names request headers and flag metadata keys, and a flag's own `spanAttributes`
block in its flag file adds to both. A named header goes on the evaluation span as `http.request.header.<name>`, a named
metadata key on the span of a single evaluation as `flagEvaluation.metadata.<key>`; the bulk span and a failed
evaluation have the bootstrap's headers alone. Headers that carry a credential (`Authorization`, `Cookie`, `X-API-Key`
and the rest of the built-in list) and the names in `refusedHeaders` never go on a span: a bootstrap that asks for one
is refused, and a flag that asks for one is left out. The evaluation context and the targeting key never go on a span
through it. At most 8 values of a header, 256 bytes each.

Logs: `app::log_filter` lets the crates of this repository log at the configured level and holds every other crate at
`warn`, and the AWS SDK and the OpenTelemetry libraries at `error` (the SDK quotes an STS refusal, with the role and
the external id, and the OTLP exporter the text of a collector's partial success, both at `warn`, which only the filter
can keep out of the log). No level opens the wire logs of a client library.

## Differential test

`crates/semaffore/tests/differential.rs` runs the pinned Go relay image and this build over the same S3 emulator bucket
and Valkey and compares status, headers and body. The `KNOWN_DIFFERENCES` table lists every accepted difference with a
reason.
- A change that fixes a listed difference removes its entry (a listed row that starts to match fails the test).
- A new entry needs a reason that names the Go behaviour.
- Never loosen the comparison to make a row pass.

`sdk_data.rs` runs the same two relays over segments that the Go SDK writes (`tools/sdkwriter`, a released semaphore
version). The keys, commands and metadata that the SDK and the relays share are recorded from semaphore's code by
`tools/golden/data_contract` and replayed by `semaffore-valkey/tests/valkey_store/data_contract.rs`: record the rows again, never edit
them. The nightly job `drift` compares them with semaphore `main` (`toolkit golden drift --config tools/golden/golden.yaml --ref main`).

## Benchmarks

Never run two benchmarks at once. Never change a benchmark to meet a target. No `target-cpu=native` and no `RUSTFLAGS`.
Compare against the Go relay like for like, with caches off or stated. Benchmarks report; they do not gate a merge.

## Testing

Rules of this section are facts about the repository unless marked "from now on": that mark means the code does not
meet the rule yet and new and changed code must.

- **Injectable everything a test must control.** Time: `semaffore_eval::Clock` (evaluation time, UTC; `WallClock` in
  `app.rs`, `FixedClock` in the tests), `semaffore_core::Ticker` (`ManualTicker`),
  `semaffore_core::Elapsed` (`Monotonic`), and waiting: `semaffore_core::Waiter` (`TimerWaiter`,
  `ManualWaiter`). The doubles live in `crates/semaffore-testhelpers`. Randomness (`Spread` seed) and the stores are
  passed in. Network: a test listens on port 0 and reads the assigned address; a container on the host network gets a
  port from `semaffore_testhelpers::free_port`. No test calls `std::env::set_var` (none does today). From now on: the
  environment and the roots of the file system are passed in as values and not read as globals (`main.rs` is the edge
  that reads it and hands a `semaffore_core::Lookup` down; `test_timeout` is the edge of the test harness, which
  has no `main`, and `test_timeout_from` takes a lookup). No sleeps: see the next bullet.
- **No sleeps in tests, only waits on the resource.** A test never waits a fixed time for something to happen: machines
  differ in speed, and a sleep tuned to one fails on another. Wait for the event itself: a readiness signal or watch
  channel of the code under test, the bounded wait helpers of `semaffore-testhelpers` (poll the real condition up to a
  far ceiling), or the injected `ManualWaiter`/`ManualTicker`/clock. A short pause inside such a bounded poll of a real
  condition is fine; a virtual-clock advance is not a sleep. If the code gives a test nothing to wait on, add the signal
  to the code. A review finding a sleep replaces it; it is never made longer. A delay that
  is the input of the test (a slow server) is not a wait; assert only a lower bound on the time.
- **Table tests.** One table for each public
  function, method or route, named after it: `#[rstest]` with one `#[case::name(...)]` for each row, so every row is its
  own test and runs in parallel. No loop over rows inside one test. A small literal cross
  product may be `#[values]` cases; only a large or generated sweep, a replay of a recorded golden file, a corpus run and
  a property test stay one test that walks its input. Tests that drive
  the same path with different data are cases of one table; a test stays alone only when its steps differ. Async rows use
  `#[rstest]` with `#[tokio::test]` and build their own rig; no `#[once]` fixture or static parsed cache. Long
  inputs and expected outputs live in fixture files embedded at compile time (`include_str!`, `include_bytes!`,
  `#[files(...)]`), short literals stay inline; shared fixtures live in `crates/semaffore-testhelpers/fixtures/` and
  fixtures of one test file in a `fixtures/` directory beside it. Tests are black box; one test file per public module or
  type; in it one table per public function, method or route, named after it; scenario tests that cross several items
  stay as their own named tests. Cases are independent and order-free. The expected value is written out as a `want` value
  (struct or string) and compared whole. Errors are asserted by variant (`matches!` or `assert_eq!` on the error
  type), not by `is_err()`. The `is_err()` left in the tests is where there is one way to fail (a time bound that
  passed, a closed socket, a refused stream).
- **Black-box first.** Integration tests sit in `tests/` and use the public API. Adapters are tested against the real
  S3 emulator and a real Valkey (`--features emulator`), not mocks of the client. A `#[cfg(test)]` module in `src/` is
  only for a private pure function that cannot be reached otherwise.
- **Fuzz and property tests.** `fuzz/` holds the `cargo-fuzz` targets, and the config, eval, http, otel and rules
  tests hold `proptest` properties. Every parser and decoder of outside
  input (bootstrap YAML, flag set files, segments documents, evaluation context JSON, rule expressions, query parameters,
  `If-None-Match` and date headers) has a fuzz or property target, with a corpus seeded from the Go relay's fuzz corpora
  where they exist (`testdata/fuzz/` next to `FuzzParseConfig`, `FuzzSegmentsDocument`, `FuzzNewEvaluator`,
  `FuzzPercentageRollout`, `FuzzCollectEvalData_Handle`). A crash found by fuzzing becomes a named regression row in
  the table of its test. CI runs a short fuzz smoke; long runs are scheduled.
- **Port the Go test with the Go function**, same rows, the same names where they map.
- **Accept general types, return concrete ones.** Parameters are `&str`, `&[T]` and `impl AsRef<Path>`; results are
  concrete types.
- **Small traits belong to the consumer** (the ports of `semaffore-core`), not to the adapter that implements them.
- **Conversions are `From` and `TryFrom`**, not ad-hoc functions named `to_x`.
- **`#[must_use]`** on a result that must not be dropped and on builders (the repository has it on constructors and
  pure getters; from now on on every such new item). **`#[non_exhaustive]`** goes on a public error enum or config
  struct that no other workspace crate matches or constructs exhaustively, and never on a type that they do: it would
  force a `_` arm there (rule 16). The error enums and config structs of `config`, `rules`, `http`, `otel`, `s3`
  and `valkey` follow this; in `core` `InitError` does, in `loader` `RefreshError` does, and in
  `semaffore` `RunError` and `WireError` do.
- **Errors:** lower-case messages without a trailing full stop; `#[source]` and `#[from]` keep the chain; no stringly
  errors (a `String` as the error type) and no `Box<dyn Error>` in a library crate (none of either today).
- **Context is passed explicitly:** no `lazy_static` or global state. Shared state is a struct handed in (`AppState`).
- **Cancellation by token or `select!`**; every spawned task has an owner that joins it at shutdown (`Ended` in
  `app/shutdown.rs` waits for each task on a bound). No detached task: from now on, review every `tokio::spawn`.
- **Zero values:** `Default` only when the default is safe (a default that turns a protection off is not a default).
- **Features are additive.** The one test feature is `emulator`.
- **Edition and toolchain:** edition 2024 (`Cargo.toml`), toolchain pinned to 1.101.0 (`rust-toolchain.toml`). The
  `rust-version` in `Cargo.toml` is the same: the pinned toolchain is the minimum, and both change together.
- **Public API is documented with runnable examples** that CI tests (`cargo test --doc`). CI runs
  `cargo doc --no-deps --workspace` with `RUSTDOCFLAGS="-D warnings"` (job `doc`, `task doc`). Today many public items
  have prose docs and no example: from now on new public API carries an example.


## Documentation

- **Two audiences, two places**:
  - `README.md` is a concise project landing page (overview, default route table, quick start, links — not an architecture
    or parity spec).
  - **User guide (`docs/userguide/`)**, published to `https://semaffore.blackbirdworks.dev/` via VitePress
    (`.github/workflows/docs.yaml` on `push` to `main`; `task docs-dev` / `task docs-build`), is **strictly for users
    and operators who run or integrate Semaffore — not deep technical internals of the application**. Keep crate/module
    layout, internal locks, allocator/microbenchmark breakdowns, edge-case catalogues, and design reasoning out of user
    pages. Lead with working examples, settings and defaults users change, and actionable operational/security warnings.
  - **Architecture and developer docs (`docs/dev/`)** (index: `docs/dev/README.md`, with `docs/dev/architecture.md`,
    `docs/dev/development.md`, and `docs/dev/releasing.md`, plus `fuzz/README.md` and `tools/golden/README.md`) hold
    architecture notes, internals, full parity/known-differences details, measurements, and maintainer/release
    procedures. They are not built into the VitePress site (`srcDir: 'userguide'`), and user guide pages must not link
    into `docs/dev/` (except an optional single contributing/internals pointer in `docs/userguide/overview.md`).
  - **Crate architecture READMEs (`crates/<pkg>/README.md`)** hold package-scoped architecture decisions, dependency
    boundaries, module maps, Semaphore differences, and Mermaid diagrams (indexed from `docs/dev/README.md` and
    `docs/dev/architecture.md`).
- **Schema and example checks**: `crates/semaffore/tests/describe/reference.rs` holds
  `docs/userguide/reference/configuration.md` against the bootstrap schema and `SEMAPHORE_*` variables, and
  `crates/semaffore/tests/examples.rs` checks every YAML configuration example in `README.md` and `docs/` with
  `semaffore check`.

## Tools and before committing

`rustfmt` and `clippy` follow `rustfmt.toml`, `clippy.toml` and `[workspace.lints]`; warnings are errors in CI
(`-D warnings` on the command line, never `#![deny(warnings)]` in source). Run what CI runs. `task ci` runs the first six
commands below (the last two of them as `task test-emulator`), `cargo deny`, `cargo shear`, `task secrets-check`,
`task docs-build`, and the release-build and workflow checks. It does not run the `valkey_*` target line or the differential test: run
those yourself when your change touches what they cover (shared release helper logic is tested in `BlackbirdWorks/toolkit`):

```sh
cargo fmt --all --check
cargo clippy --locked --workspace --all-targets --all-features -- -D warnings
RUSTDOCFLAGS="-D warnings" cargo doc --locked --no-deps --workspace
cargo test --locked --workspace
cargo test --locked -p semaffore --features emulator --test emulator          # Docker: S3 emulator, Valkey
cargo test --locked -p semaffore-valkey --features emulator --test valkey
cargo test --locked -p semaffore --features emulator --test valkey_cluster --test valkey_read_only --test valkey_usage --test valkey_start_refused --test valkey_fallback_spans
cargo test --locked -p semaffore --features emulator --test differential --test sdk_data  # Docker: pinned Go relay image; Go toolchain
cargo deny --locked check
cargo deny --manifest-path fuzz/Cargo.toml --locked check advisories bans sources
cargo shear --deny-warnings --locked && cargo shear --deny-warnings fuzz   # unused dependencies (1.14.1)
```

- No compiler warning, no commented-out code, no debug output, no secret in the diff.
- Commit messages follow Conventional Commits and say why. Commits are signed.

## Rust guidelines (minimaxir)

Copied word for word from https://gist.github.com/minimaxir/068ef4137a1b6c1dcefa785349c91728. Where a line below differs from the rules above, the rules above win.

## Agent Guidelines for Rust Code Quality

This document provides guidelines for maintaining high-quality Rust code. These rules MUST be followed by all AI coding agents and contributors.

### Your Core Principles

All code you write MUST be fully optimized.

"Fully optimized" includes:

- maximizing algorithmic big-O efficiency for memory and runtime
- using parallelization and SIMD where appropriate
- following proper style conventions for Rust (e.g. maximizing code reuse (DRY))
- no extra code beyond what is absolutely necessary to solve the problem the user provides (i.e. no technical debt)
  - If a crate can be imported to significantly reduce the amount of new code required to implement a function at optimal performance, and the crate itself is small and does not have much overhead, ALWAYS use the crate instead.

If the code is not fully optimized before handing off to the user, you will be fined $100. You have permission to do another pass of the code if you believe it is not fully optimized.

### Preferred Tools

- Use `cargo` for project management, building, and dependency management.
- Use `indicatif` to track long-running operations with progress bars. The message should be contextually sensitive.
- Use `serde` with `serde_json` for JSON serialization/deserialization.
- Use `ratatui` and `crossterm` for terminal applications/TUIs.
  - Include logical and intuitive mouse controls for all TUIs.
  - **ALWAYS** account for interface scrolling offsets when calculating click locations
- Use `axum` for creating any web servers or HTTP APIs.
  - Keep request handlers async, returning `Result<Response, AppError>` to centralize error handling.
  - Use layered extractors and shared state structs instead of global mutable data.
  - Add `tower` middleware (timeouts, tracing, compression) for observability and resilience.
  - Offload CPU-bound work to `tokio::task::spawn_blocking` or background services to avoid blocking the reactor.
- When reporting errors to the console, use `tracing::error!` or `log::error!` instead of `println!`.
- If the project involves the creation of images (e.g. PNG/WEBP), you have permission to use the Read tool to verify the rendered images fit the user and application requirements.
- If designing applications with a web-based front end interface, e.g. compiling to WASM or using `dioxus`:
  - All deep computation **MUST** occur within Rust processes (i.e. the WASM binary or the `dioxus` app Rust process). **NEVER** use JavaScript for deep computation.
  - The front-end **MUST** use Pico CSS and vanilla JavaScript. **NEVER** use jQuery or any component-based frameworks such as React.
  - The front-end should prioritize speed and common HID guidelines.
  - The app should use adaptive light/dark themes by default, with a toggle to switch the themes.
  - The typography/theming of the application **MUST** be modern and unique, similar to that of popular single-page web/mobile. **ALWAYS** add an appropriate font for headers and body text. You may reference fonts from Google Fonts.
  - **NEVER** use the Pico CSS defaults as-is: a separate CSS/SCSS file is encouraged. The design **MUST** logically complement the semantics of the application use case.
  - **ALWAYS** rebuild the WASM binary if any underlying Rust code that affects it is touched.
- For data processing:
  - **ALWAYS** use `polars` instead of other data frame libraries for tabular data manipulation.
  - If a `polars` dataframe will be printed, **NEVER** simultaneously print the number of entries in the dataframe nor the schema as it is redundant.
  - **NEVER** ingest more than 10 rows of a data frame at a time. Only analyze subsets of data to avoid overloading your memory context.
- If using Python to implement Rust code using PyO3/`maturin`:
  - Rebuild the Python package with `maturin` after finishing all Rust code changes.
  - **ALWAYS** use `uv` for Python package management and to create a `.venv` if it is not present. **NEVER** use the base system Python installation.
  - Ensure `.venv` is added to `.gitignore`.
  - Ensure `ipykernel` and `ipywidgets` is installed in `.venv` for Jupyter Notebook compatability. This should not be in package requirements.
  - **MUST** keep functions focused on a single responsibility
  - **NEVER** use mutable objects (lists, dicts) as default argument values
  - Limit function parameters to 5 or fewer
  - Return early to reduce nesting
  - **MUST** use type hints for all function signatures (parameters and return values)
  - **NEVER** use `Any` type unless absolutely necessary
  - **MUST** run mypy and resolve all type errors
  - Use `Optional[T]` or `T | None` for nullable types

### Code Style and Formatting

- **MUST** use meaningful, descriptive variable and function names
- **MUST** follow Rust API Guidelines and idiomatic Rust conventions
- **MUST** use 4 spaces for indentation (never tabs)
- **NEVER** use emoji, or unicode that emulates emoji (e.g. ✓, ✗). The only exception is when writing tests and testing the impact of multibyte characters.
- Use snake_case for functions/variables/modules, PascalCase for types/traits, SCREAMING_SNAKE_CASE for constants
- Limit line length to 100 characters (rustfmt default)
- Assume the user is a Python expert, but a Rust novice. Include additional code comments around Rust-specific nuances that a Python developer may not recognize.
- **MUST** avoid including redundant comments which are tautological or self-demonstating (e.g. cases where it is easily parsable what the code does at a glance or its function name giving sufficient information as to what the code does, so the comment does nothing other than waste user time)
- **MUST** avoid including comments which leak what this file contains, or leak the original user prompt, ESPECIALLY if it's irrelevant to the output code.

### Documentation

- **MUST** include doc comments for all public functions, structs, enums, and methods
- **MUST** document function parameters, return values, and errors
- Keep comments up-to-date with code changes
- Include examples in doc comments for complex functions

Example doc comment:

````rust
/// Calculate the total cost of items including tax.
///
/// # Arguments
///
/// * `items` - Slice of item structs with price fields
/// * `tax_rate` - Tax rate as decimal (e.g., 0.08 for 8%)
///
/// # Returns
///
/// Total cost including tax
///
/// # Errors
///
/// Returns `CalculationError::EmptyItems` if items is empty
/// Returns `CalculationError::InvalidTaxRate` if tax_rate is negative
///
/// # Examples
///
/// ```
/// let items = vec![Item { price: 10.0 }, Item { price: 20.0 }];
/// let total = calculate_total(&items, 0.08)?;
/// assert_eq!(total, 32.40);
/// ```
pub fn calculate_total(items: &[Item], tax_rate: f64) -> Result<f64, CalculationError> {
````

### Type System

- **MUST** leverage Rust's type system to prevent bugs at compile time
- **NEVER** use `.unwrap()` in library code; use `.expect()` only for invariant violations with a descriptive message
- **MUST** use meaningful custom error types with `thiserror`
- Use newtypes to distinguish semantically different values of the same underlying type
- Prefer `Option<T>` over sentinel values

### Error Handling

- **NEVER** use `.unwrap()` in production code paths
- **MUST** use `Result<T, E>` for fallible operations
- **MUST** use `thiserror` for defining error types and `anyhow` for application-level errors
- **MUST** propagate errors with `?` operator where appropriate
- Provide meaningful error messages with context using `.context()` from `anyhow`

### Function Design

- **MUST** keep functions focused on a single responsibility
- **MUST** prefer borrowing (`&T`, `&mut T`) over ownership when possible
- Limit function parameters to 5 or fewer; use a config struct for more
- Return early to reduce nesting
- Use iterators and combinators over explicit loops where clearer

### Struct and Enum Design

- **MUST** keep types focused on a single responsibility
- **MUST** derive common traits: `Debug`, `Clone`, `PartialEq` where appropriate
- Use `#[derive(Default)]` when a sensible default exists
- Prefer composition over inheritance-like patterns
- Use builder pattern for complex struct construction
- Make fields private by default; provide accessor methods when needed

### Testing

- **MUST** write unit tests for all new functions and types
- **MUST** mock external dependencies (APIs, databases, file systems)
- **MUST** use the built-in `#[test]` attribute and `cargo test`
- Follow the Arrange-Act-Assert pattern
- Do not commit commented-out tests
- Use `#[cfg(test)]` modules for test code

### Imports and Dependencies

- **MUST** avoid wildcard imports (`use module::*`) except for preludes, test modules (`use super::*`), and prelude re-exports
- **MUST** document dependencies in `Cargo.toml` with version constraints
- Use `cargo` for dependency management
- Organize imports: standard library, external crates, local modules
- Use `rustfmt` to automate import formatting

### Rust Best Practices

- **NEVER** use `unsafe` unless absolutely necessary; document safety invariants when used
- **MUST** call `.clone()` explicitly on non-`Copy` types; avoid hidden clones in closures and iterators
- **MUST** use pattern matching exhaustively; avoid catch-all `_` patterns when possible
- **MUST** use `format!` macro for string formatting
- Use iterators and iterator adapters over manual loops
- Use `enumerate()` instead of manual counter variables
- Prefer `if let` and `while let` for single-pattern matching

### Memory and Performance

- **MUST** avoid unnecessary allocations; prefer `&str` over `String` when possible
- **MUST** use `Cow<'_, str>` when ownership is conditionally needed
- Use `Vec::with_capacity()` when the size is known
- Prefer stack allocation over heap when appropriate
- Use `Arc` and `Rc` judiciously; prefer borrowing

### Benchmarking and Optimization

- **NEVER** run benchmarks in parallel, as the benchmarks will compete for resources and the results will be invalid
- **NEVER** game the benchmarks. Do not manipulate the benchmarks themselves to satisfy any required performance constraints
- **NEVER** run benchmarks with `target-cpu=native` or any other `RUSTFLAGS`
- If benchmarking against another crate or library, ensure the benchmarks are apples-to-apples comparisons
- Ensure benchmark tests are independent. If the tests are dependent due to a feature (e.g. caching), ensure the feature is disabled

### Concurrency

- **MUST** use `Send` and `Sync` bounds appropriately
- **MUST** prefer `tokio` for async runtime in async applications
- **MUST** use `rayon` for CPU-bound parallelism
- Avoid `Mutex` when `RwLock` or lock-free alternatives are appropriate
- Use channels (`mpsc`, `crossbeam`) for message passing

### Security

- **NEVER** store secrets, API keys, or passwords in code. Only store them in `.env`
  - Ensure `.env` is declared in `.gitignore`
- **MUST** use environment variables for sensitive configuration via `dotenvy` or `std::env`
- **NEVER** log sensitive information (passwords, tokens, PII)
- Use `secrecy` crate for sensitive data types

### Version Control

- **MUST** write clear, descriptive commit messages
- **NEVER** commit commented-out code; delete it
- **NEVER** commit debug `println!` statements or `dbg!` macros
- **NEVER** commit credentials or sensitive data

### Tools

- **MUST** use `rustfmt` for code formatting
- **MUST** use `clippy` for linting and follow its suggestions
- **MUST** ensure code compiles with no warnings (use `-D warnings` flag in CI, not `#![deny(warnings)]` in source)
- Use `cargo` for building, testing, and dependency management
- Use `cargo test` for running tests
- Use `cargo doc` for generating documentation
- For projects which build a Python package, **NEVER** build with `cargo build --features python`: this will always fail. Instead, **ALWAYS** use `maturin`.
- **NEVER** uses the `Explore` tool for `Cargo.lock`: it is large and irrelevant. Read `Cargo.lock` **ONLY** if it's extremely relevant.

### Before Committing

- [ ] All tests pass (`cargo test`)
- [ ] No compiler warnings (`cargo build`)
- [ ] Clippy passes (`cargo clippy -- -D warnings`)
- [ ] Code is formatted (`cargo fmt --check`)
- [ ] If the project creates a Python package and Rust code is touched, rebuild the Python package (`source .venv/bin/activate && maturin develop --release --features python`)
- [ ] If the project creates a WASM package and Rust code is touched, rebuild the WASM package (`wasm-pack build --target web --out-dir web/pkg`)
- [ ] All public items have doc comments
- [ ] No commented-out code or debug statements
- [ ] No hardcoded credentials

---

**Remember:** Prioritize clarity and maintainability over cleverness. This is your core directive.
