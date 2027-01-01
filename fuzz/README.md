# Fuzz targets

`cargo-fuzz` targets for everything that reads outside input. They need the nightly toolchain pinned in
[`nightly-toolchain`](nightly-toolchain), `cargo-fuzz` and [`toolkit`](https://github.com/BlackbirdWorks/toolkit)
v0.3.1. CI and `task fuzz-smoke` read the pin from that file; a shell takes it with the `export` below.

```shell
export RUSTUP_TOOLCHAIN="$(grep -v '^#' fuzz/nightly-toolchain)"
rustup toolchain install "$RUSTUP_TOOLCHAIN" --profile minimal
run='toolkit fuzz run --lang rust --config fuzz/targets.yaml --keep-dir fuzz/kept'
$run --target flag_file                # one target, its weekly time
$run --target flag_file --seconds 60   # one target, 60 seconds
task fuzz-smoke              # every target, 10 seconds each, as a pull request does
```

Bound a local run by `--seconds` (libFuzzer's `-max_total_time`) alone, with no outer `timeout` or signal: libFuzzer
reports an interrupt from inside its signal handler, and a process can then hang there (`run interrupted; exiting`,
seen once with `flag_file`).

| path | holds |
|---|---|
| `fuzz_targets/` | the targets |
| `shared/` | checks that several targets, or a target and a test of a crate, use |
| `corpus/<target>/` | checked-in seeds, one file for each shape of input |
| `dict/<target>.dict` | the keys and tokens of the format, for libFuzzer's `-dict` |
| `kept/<target>/` | inputs found by earlier runs (not checked in) |
| `artifacts/<target>/` | crashing inputs (not checked in) |

## What the targets check

| target | reads | checks besides "no panic, the same answer twice" |
|---|---|---|
| `flag_file` | a flag file | a file that validates is evaluated without a configuration error, before and after its dates (at most 12 instants, the kinds of date in turn); its JSON and YAML spellings give the same flags; no error shows a value |
| `bootstrap_yaml`, `set_file`, `segments_document` | the other documents | a marker word put in the place of a value is in no reading error; in the place of an API key it is in no error and no `Debug` text |
| `bootstrap_yaml` | secret-bearing settings | a marker written in or beside one (also as a map key or in an address) is in no error, `Debug` text or ignored key name |
| `segments_document` | a segments file | a document that validates reads the same from JSON, is built and answers; its poll interval is inside the bounds |
| `document_text` | raw bytes | the text of a document is what the standard library decodes, in UTF-8 and UTF-16 |
| `dates_durations` | dates and durations | the value it was written from; the instant `jiff` reads |
| `flag_json` | a flag file | each flag written as JSON is JSON, and writing what reads back gives the same bytes |
| `progressive_rollout` | a rollout, a user and two times | one of the two variations; a user keeps the end one |
| `eval_context_json` | a request body | what `serde_json` reads, where Go has no rule of its own |
| `evaluation_request` | path, header lines and body of a request | status, reason and error code from the closed lists; JSON; the flag set of the key; no usage for a refused request; no API key in the answer |

## Input size and time

`targets.yaml` sets both for each target. Documents, request bodies and rules are generated up to 64 KiB, the values of a
query, a header or a variable up to 4 KiB. A target itself only skips what the relay would refuse to read: 16 MiB for a
flag file or a segments document, 1 MiB for a set file, 8 MiB for a rule. `rule_compile` alone gets inputs over 1 MiB,
so that it meets the size limit of a JSON Logic rule. The targets with a grammar get few bytes: 4 KiB for
`jsonlogic_structured` and `query_structured`, 512 bytes for `jsonlogic_differential`, 16 bytes for `jsonlogic_recorded`.

The weekly run of `jsonlogic_structured` sets `ASAN_OPTIONS=malloc_context_size=0:quarantine_size_mb=16`: with the
defaults, the memory that AddressSanitizer itself holds grows past libFuzzer's 2 GiB limit during the run. To see where
memory was allocated or freed, reproduce without it.

The one other skip: aliases can make a reader replay millions of events. The relay bounds that (2,000,000) and refuses such a file in
about a second, which the instrumented build makes more than libFuzzer's 10 seconds. The four targets that read
YAML documents leave out a text that replays more than 20,000 events (`shared/aliases.rs`); the bounds themselves
are covered by the tests of `semaffore-config`.

The weekly time is 10 minutes for the four document targets and `rule_expression`, which were still finding new coverage
after 5 minutes. `jsonlogic_differential` has 10 minutes because it was still finding new inputs at the end of 5 minutes.
`rule_compile`, `jsonlogic_structured` and `query_structured` get the same 10 minutes, as the largest
input spaces of the rules engine; how long they keep finding coverage is not measured yet. It is 5 minutes for
`eval_context_json`, `if_none_match`, `jsonlogic_recorded` and `otel_parsers`, 1 minute for
`config_sync_query` and 30 seconds for `percentage_rollout`: those two found no more in 5 minutes than in 10 seconds.
`document_text` (10 minutes), `evaluation_request` (5 minutes), `dates_durations` (1 minute) and `progressive_rollout`
(30 seconds) have the time of the target they are most like; none was measured yet.

## The rules engine

| target | input | what must hold |
|---|---|---|
| `rule_expression` | text and a small context | no panic, the same answer twice; JSON Logic inside its step and node limits, the query language linear in its rule and context |
| `rule_compile` | text up to, at and past the size limits | what is accepted is inside the stated limits, parses and evaluates the same twice |
| `jsonlogic_structured` | a JSON Logic rule and a context from a grammar | every evaluation ends inside its budget, and what it did and made is within a stated multiple of what it was charged |
| `query_structured` | a query and a context from a grammar, with lists at the element limit | the segments of the rule are the ones it asks for, the status of a lookup never changes the answer, a rule and its negation never both match, the steps are linear in the rule and the context, versions order as `semver` does |
| `jsonlogic_recorded` | a row recorded from the Go library, and operations around it | the recorded answer |
| `jsonlogic_differential` | a JSON Logic rule and a context from a grammar, which also makes the cases of `jsonlogic_generated.rs` | the same answer twice, inside the limits; the recorded answer of the Go library, where the case has one |

The grammars and the checks are in `crates/semaffore-testhelpers/src/rulecase/`: the tests of `semaffore-rules` run the
same code on random bytes and on the seeds, with the stable toolchain. A seed of a structured target is JSON text:
`{"rule": .., "context": {..}}`. The `golden-*` seeds are every distinct rule of the golden files of `semaffore-rules`,
one file each; `golden_seeds.rs` fails when they differ and writes them again with `SEMAFFORE_WRITE_SEEDS=1`. An input of `rule_compile` that starts with the
byte `0xFF` is padded to a byte limit of a rule, or one past it.

### Comparing with the Go library

The library does not run inside the fuzz process. Its answers for every seed of `jsonlogic_differential` are in
`crates/semaffore-rules/tests/fixtures/jsonlogic_fuzz_rows.jsonl`, which a test of `semaffore-rules` replays. New cases are
compared by a command that needs `cargo`, Go and `toolkit`:

```shell
# the seeds and what fuzz/kept holds
toolkit golden drift --config tools/golden/differential.yaml --only differential
# record the rows of the seeds again, after the seeds changed
toolkit golden refresh --config tools/golden/differential.yaml --only record
```

Known differences are listed in `crates/semaffore-testhelpers/src/rulecase/differential.rs` (`KNOWN`), each with a row
in `jsonlogic_differential.rs`; their cases are not compared.

## CI

A pull request builds every target, then runs each for 10 seconds, one target on each core of the runner. libFuzzer
first replays the whole corpus of a target, also when that takes longer than the 10 seconds. The workflow
`fuzz-weekly.yaml` runs each for its weekly time (or the time given when it is started by hand), then minimises what it
kept (`-merge=1`, at most 8 MiB for each target) and saves it in the workflow cache. The next weekly run and the pull
request runs start from that cache. GitHub drops a cache that was not used for 7 days; the next run then starts from the
seeds.

The weekly run of `jsonlogic_differential` then compares what it kept with the answers of the Go library.

A failed weekly run opens or updates the issue "Weekly fuzzing failed".

## A crashing input

1. Download the artifact `fuzz-crashers-<target>` (`fuzz-smoke-crashers` for a pull request run) from the failed run.
2. Reproduce it: `cargo fuzz run <target> <file>`, on the pinned nightly (above).
3. Make it as small as it gets: `cargo fuzz tmin <target> <file>`.
4. Add a named row to the table of the parser's test before the fix, and see it fail. For the configuration readers that
   is `REGRESSIONS` in `crates/semaffore-config/tests/*/fuzz_*.rs`: a name that says what the input does, and the text.
   The bootstrap reader has one `#[case]` for each input instead, in
   `crates/semaffore-config/tests/bootstrap/fuzz_bootstrap.rs`.
5. Fix the cause.
6. Commit the input as a seed, `fuzz/corpus/<target>/<the same name>`, so that every later run starts from it.
   A new `rule_expression` seed also needs the seed count of `crates/semaffore-rules/tests/eval/fuzz_props.rs` updated, and
   the seed named there if the parser refuses it.

An input must not hold anything that looks like a secret; replace such a value with a plain word.
