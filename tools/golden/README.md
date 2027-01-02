# Golden evaluation generator

Reference only, not built by cargo. `main.go` loads `crates/semaffore-testhelpers/fixtures/golden/eval/flags.yaml` with semaphore's own
engine (`semaphore.New` with the file retriever, `RawVariation`, the evaluation date in `semaphore.currentDateTime`) and
writes `contexts.jsonl` and `eval.jsonl` next to it. Regenerate (the semaphore tree is only read):

    cd <semaphore> && GOWORK=off go run <semaffore>/tools/golden/main.go <semaffore>/crates/semaffore-testhelpers/fixtures/golden/eval/flags.yaml <ctx-out>.jsonl > <eval-out>.jsonl

Copy both outputs to `crates/semaffore-testhelpers/fixtures/golden/eval/`; `cargo test -p semaffore-eval --test engine golden::` asserts that every
field of every line agrees.

## Segment rules

`segments/main.go` evaluates `crates/semaffore-core/tests/fixtures/golden_segments/flags.yaml` with semaphore's engine and an
in-memory provider fed from `members.json` (healthy client for `seg-*` flags, a client whose store fails every lookup for
`down-*` flags) and prints one line per flag and context (plus `segmentStatus`). Usage:

    cd <semaphore> && GOWORK=off go run <scratch copy>/main.go <flags.yaml> <members.json> <ctx-out>.jsonl > <eval-out>.jsonl

`rows/main.go` also writes the rules with `segment(`: every term takes one membership (`states`), and `want` is
yes/no/unknown/error. `cargo test -p semaffore-core --test segments golden_segments::` and `-p semaffore-rules --test eval go_corpus_rows::`.

The rows of `go_corpus_rows.json` were last recorded at semaphore `2ec9cb502`.

## Number comparisons

`numbers/main.go` compares context numbers with number literals, the context read as the relay reads a request body.
It is its own module, pinned to the semaphore version of the rows in the tree. Usage, from `tools/golden/numbers`:

    GOWORK=off go run . > ../../../crates/semaffore-rules/tests/fixtures/go_number_rows.json

`cargo test -p semaffore-rules --test eval go_number_rows::` asserts every row.

## Rule text with line breaks

`text/main.go` runs rule texts with line breaks through `evalcore.StrTrim` and the parser and prints the one-line form,
whether the text parses as written, whether its one-line form parses, and the answers for a few contexts. Usage (run it
from a scratch module that replaces the semaphore module with the semaphore tree, which is only read):

    GOWORK=off go run . > <semaffore>/crates/semaffore-rules/tests/fixtures/rule_text_rows.json

`cargo test -p semaffore-rules --test parse` and `--test query parse::` assert every field.

## Request bodies

`body/main.go` decodes request bodies as the OFREP routes of semaphore do (`jsonkit.Unmarshal` into the request type) and
prints the context each gives, or an error. Run it like `text/main.go`, into
`crates/semaffore-http/tests/fixtures/request_body_rows.json`; `cargo test -p semaffore-http --test request request_body::` asserts every row.

## Flag file matrix

`live/flag_matrix` builds one flag file for each field of the flag model and each way a YAML value can be written
(plain, quoted, each core tag, YAML 1.1 forms, null forms, a map, a list, an alias), serves each from its own keyed flag
set to a built Go relay of semaphore, and writes one row for each file: its text, whether the relay served it, and the
bulk-route answer for two contexts. Usage, from `tools/golden/live`:

    GOWORK=off go run ./flag_matrix <go-relay-binary> <work-dir> <semaffore>/crates/semaffore-eval/tests/fixtures/golden/flag_matrix_rows.jsonl [port]

`cargo test -p semaffore-eval --test engine flag_matrix::` asserts that this reader and engine serve or refuse each file as Go
does and give the same value, variant, reason, error code and metadata; the rows that differ are in
`flag_matrix_gaps.jsonl` with the reason.

The generator keeps every number as the text the relay wrote, so `-0` stays `-0` and `1e21` stays `1e21`; a rerun
gives the file byte for byte.

## Conditional headers and 401 answers

`live/http` serves flag sets from a built Go relay, writes requests byte for byte on a socket (some header bytes are
refused by client libraries) and writes `if_none_match.jsonl` (`If-None-Match` and date headers: each line as base64,
Go's status, whether it sent an `ETag`), `unauthorized.jsonl` (status, headers and body for each flag set state and way
of sending a key) and `auth_states.jsonl` (the rows of the recorded file, answered again). Usage, from
`tools/golden/live`, into a directory whose files then take the place of those in `crates/semaffore/tests/fixtures`:

    GOWORK=off go run ./http <go-relay-binary> <work-dir> <semaffore>/crates/semaffore/tests/fixtures/auth_states.jsonl <out-dir> [port]

`cargo test -p semaffore --test relay http_parity` replays both files.

## Segments reader

`segments_reader/main.go` builds segments documents (every field in every written form: valid, wrong type, null, absent,
duplicate, tagged, aliased, merged, and whole documents) and writes one row for each: its text, whether semaphore's
reader and validation (`flagspec.UnmarshalSegments`, `ValidateSegments`) accept it, and for an accepted one its
definitions. Run it like `text/main.go`, into `crates/semaffore-config/tests/fixtures/golden/segments_reader.jsonl`.
`cargo test -p semaffore-config --test segments segments_golden::` asserts the same answers; the rows that differ because of the
YAML event parser are listed by name in its `PARSER_LEVEL` table.

## Flag set files

`live/set_file` serves one flag set file for each way an API key, `public` (and a few other fields) can be written, from a
built Go relay of semaphore, and records whether the set is public and which candidate keys open it. Texts and keys are
base64. The recorded file is stored as base64 as a whole (the recorder writes that form for an output name ending in
`.b64`; `base64 -d` shows the rows), and `set_file_golden` pins the SHA-256 of the decoded file. Usage, from
`tools/golden/live`:

    GOWORK=off go run ./set_file <go-relay-binary> <work-dir> <semaffore>/crates/semaffore-config/tests/fixtures/golden/set_file_rows.jsonl.b64

`cargo test -p semaffore-config --test setfile set_file_golden::` asserts that the same keys open each file here.

## Generated JSON Logic expressions

`jsonlogic/` (its own module, pinned to a semaphore version, from which it takes the version of the JSON Logic library)
answers the cases that `crates/semaffore-rules/tests/jsonlogic/generated.rs` draws, from a fixed seed, with the grammar
of `semaffore-testhelpers/src/rulecase/differential.rs`. The first line
of a recorded file names the semaphore version. A recorded file is an input too: its cases are answered again. Usage,
from `tools/golden/jsonlogic`, into another file that then takes the place of the recorded one:

    GOWORK=off go run . < ../../../crates/semaffore-rules/tests/fixtures/jsonlogic_generated_rows.jsonl > <rows>
    GOWORK=off go run . < ../../../crates/semaffore-rules/tests/fixtures/jsonlogic_corpus.jsonl > <rows>

After a change of the generator, run the test once (it writes `jsonlogic_inputs.jsonl` into the target's `tmp` directory
and names it) and take that file as the input. A larger count or another seed, recorded the same way, searches for new
differences.

## Flag JSON

`flag_json/main.go` reads `crates/semaffore-config/tests/fixtures/golden/flag_json.yaml` as the relay of semaphore does
(`dto.ConvertToFlagStruct`, then the engine flag) and prints, for each flag, the JSON that semaphore hashes and serves
(`jsonkit.Wire`). Run it from a scratch copy whose `go.mod` replaces the semaphore module with the semaphore tree, which
is only read:

    cd <scratch copy> && go mod edit -require=github.com/blackbirdworks/semaphore@v0.0.0 \
        -replace=github.com/blackbirdworks/semaphore=<semaphore>
    GOWORK=off GOFLAGS=-mod=mod go run . <semaffore>/crates/semaffore-config/tests/fixtures/golden/flag_json.yaml \
        > <semaffore>/crates/semaffore-config/tests/fixtures/golden/flag_json.jsonl

Recorded from semaphore commit `2ec9cb5020fecb51b1e3546ccf307bb02b3a58c9`; `v1.15.0` records the same rows. `cargo test -p semaffore-config --test
flag_json` compares the bytes.

The `documents` mode records ordinary flag files (anchors, aliases, merge keys, block text, line endings, a byte order
mark). Each line of `fixtures/golden/flag_documents.jsonl` gives a case as `name` and `yaml`; the answer is written again
and a new case is a new line with those two fields:

    GOWORK=off GOFLAGS=-mod=mod go run . documents <semaffore>/crates/semaffore-config/tests/fixtures/golden/flag_documents.jsonl

Write the output to a scratch file and copy it over the fixture. Recorded from semaphore commit
`c67df138a14b71d1078d1e5011021d948f91b083`. `cargo test -p semaffore-config --test flags flag_documents` compares them.

## Change feed

`change_feed/record_test.go` builds the files of `crates/semaffore/tests/fixtures/change_feed/steps.json` one step after
the other, as the relay of semaphore does, and writes `rows.json` beside it: the configuration tags and the changes of
each step. It reads what the package does not export, so copy it into `internal/relay/flagruntime` of a scratch copy of
the semaphore tree and run it there:

    STEPS=<fixtures>/steps.json ROWS=<fixtures>/rows.json GOWORK=off \
        go test -count=1 -run TestRecordChangeFeed ./internal/relay/flagruntime

Recorded from semaphore commit `2ec9cb5020fecb51b1e3546ccf307bb02b3a58c9`. `cargo test -p semaffore --test relay
changes` compares the rows.

## Segment ids

`segment_ids/` (its own module, pinned to a semaphore version) calls `resolver.KeyWithin` and records `ids.jsonl` (raw
id, `normalize`, `maxIdBytes`, the key or the refusal `tooLong` or `empty`), and calls `resolver.NormalizeID` for
`code_points.jsonl` (under `trimLower`, each Unicode code point whose key as an id is not itself; the test takes the rest as unchanged). The first line of each
file names the semaphore version the rows came from. Usage, from `tools/golden/segment_ids`:

    GOWORK=off go run . ../../../crates/semaffore/tests/fixtures/segment_ids

To move to another semaphore commit: `go get github.com/blackbirdworks/semaphore@<commit>`, then run it again.
`cargo test -p semaffore --test app segment_normalize::` asserts every row: the named rows from a bootstrap file, by the id the
store is asked for.

## Segments of the in-process providers

`inprocess_segments/record_test.go` builds the flag set of each row of `inprocess_segments/cases.jsonl` as the relay of
semaphore does and records its flag configuration, the tag, the flag change answer and how many segment connections the
readiness waits for. It uses the test helpers of semaphore, so it runs from a scratch copy of the semaphore tree, as
`internal/relay/flagruntime/zz_record_test.go`:

    CASES=<semaffore>/tools/golden/inprocess_segments/cases.jsonl \
        ROWS=<semaffore>/crates/semaffore-http/tests/fixtures/flag_routes_vectors/inprocess_segments.jsonl \
        GOWORK=off go test ./internal/relay/flagruntime -run TestRecordInProcessSegments -count=1

semaphore v1.17.0 gives these rows, with the fix of BlackbirdWorks/semaphore#851. The second test of the recorder,
`TestRecordFlagRoutes`, also writes `fixtures/flag_routes_vectors/tags.txt` (the tags of the two flag configurations), which the
`flag_routes` test expects of this relay. `cargo test -p semaffore-http --test
inprocess_segments` compares the bytes.

## Data contract with the Go SDK

`data_contract/` (its own module, pinned to a semaphore version) records what the Go SDK, the Go relay and this relay
share on a Valkey server:

- `segments.jsonl`: a segment definition and a key prefix, the member key and the metadata key, and the commands of the Go
  relay for a lookup, a snapshot and the metadata.
- `metadata.jsonl`: the fields of a metadata hash and what the reader makes of them (`absent`, `bad`, `found` or
  `unsupported`, with the number of the format when it is one). The settings of the writer are read from the fields and
  compared with the relay's.

`crates/semaffore-valkey/tests/fixtures/golden/contract/v1/` holds copies of semaphore's own contract vectors
(`sdk/v1/segments/testdata/contract/v1`: `ids`, `keys`, `meta`, `usage`), replayed by the same test; `golden drift` compares them.
- `usage.jsonl`: counts and the commands of the Go usage exporter, the retentions note first. `INSTANCE` stands for the
  random name of an exporter.

Usage, from `tools/golden/data_contract`:

    GOWORK=off go run . ../../../crates/semaffore-valkey/tests/fixtures/golden/data_contract

`cargo test -p semaffore-valkey --test valkey_store data_contract::` compares each row with what this relay puts on the wire.

## URLs

`urls/` (its own module, pinned to a semaphore version) builds about 150 URLs and asks semaphore's bootstrap reader
what it says of each one as `server.streams.sse.publicUrl` and as an entry of `server.streams.allowedOrigins`. The
module path lies under semaphore's so that the reader, an internal package, can be imported. The verdicts come from the
`net/url` of the Go toolchain: the `go` line of its `go.mod` must name the version the Go relay is built with. Usage, from
`tools/golden/urls`:

    GOWORK=off go run . ../../../crates/semaffore-config/tests/fixtures/golden

`cargo test -p semaffore-config --test connection url_golden::` asserts every row. This relay takes the verdict of the `url` library, so
the test lists each row that it judges unlike semaphore under a named reason.

## Drift

`toolkit golden drift --config tools/golden/differential.yaml --only differential` compares the engine with the library on the inputs
of the fuzz target `jsonlogic_differential`, and `toolkit golden refresh --config tools/golden/differential.yaml --only record` writes
`crates/semaffore-rules/tests/fixtures/jsonlogic_fuzz_rows.jsonl` again (see `fuzz/README.md`).

`toolkit golden drift --config tools/golden/golden.yaml`, run from the repository root, records every row that a tool of
this directory makes, and compares the copied answers of semaphore, at the version in `semaphore.pin` or at the one of
`--ref`; the nightly workflow runs it with `--ref main`. It needs Go, `cargo` and `toolkit`, and fetches the version from
GitHub. `toolkit golden refresh` with the same config writes what differs into the tree. When it finds a difference: look
at the change in semaphore, move the pin of the tool, record the rows, and change this relay to match.

`manifest.yaml` names every file under `crates/*/tests` that is no Rust source: the recorder of the directory that
records it from semaphore, or why it is written by hand. `toolkit golden manifest` fails on a file that no entry names,
on an entry that matches no file, and, at the end of `golden drift`, on a recorded file that was not compared. Answers of
semaphore that are written into Rust sources are not files of this kind and are not covered.

`semaphore.pin` is the semaphore commit at which the recorded files are what the recorders give. The pull request job
`vectors` runs `golden drift` at that commit, so a vector that was edited by hand (but for the fields named at the end of
this file), or a recorder that no longer runs, fails there; the nightly job runs it at `main`, so a change of semaphore
shows there. To move the pin: record at the new commit (`golden refresh --ref <commit>`), change this relay to match, and
write the commit into `semaphore.pin`.

`jsonlogic/rows.go` records `go_evaluate_rows.json` and `jsonlogic_rows.json`, `collector/record_test.go` records
`collector_rows.jsonl` from the bodies that semaphore keeps, `info_model` records `info_model.json` (in
`semaffore-testhelpers/fixtures/golden/`) from semaphore's
`openapi.json`, and `live/http` records `auth_states.jsonl`.

## Rows recorded from a running relay or from the readers

The recorders that ask a built Go relay are one module, `live/`, which imports nothing of semaphore. Each is run from
that directory with `GOWORK=off go run ./<name>`.

- `live/flag_rows` (a built Go relay): `flag_file_rows.jsonl`, `variation_rows.jsonl` and
  `flag_file_faults.jsonl`. The recorded file gives the cases; a new case is a new row with any answer.
- `after_document/main.go` (run inside the semaphore tree): `after_document_rows.jsonl`, the same way.
- `live/info_config` (a built Go relay, and Docker for a Valkey server): `info_config/*.json` and
  `info_otel_*.json`.
- `live/cache` (a built Go relay): the cache directories `cache-go` and `cache-go-sets`.

`live/info_config` takes out of what it writes the members that this relay does not show (`live/notshown`).

The last two compare without what changes by run, and keep the recorded bytes when nothing else differs. A hand-edited
vector fails the `vectors` steps of the CI job `build`, except in what the recorders keep as recorded:

- `info_config/*.json` and `info_otel_*.json`: the value (not its type) of `lastConfirmed`,
  `lastSuccessfulReload`, `at`, `lastErrorAt`, `ageSeconds`, `passes`, `passesSeen`, `contentChecksum` and `reason`,
  and, in a `flagSets` document, of `checksum`, `checksumHeld`, `checksumListed` and `size`.
- `cache-go` and `cache-go-sets`: the `generation`, `createdAt` and `modified` lines of the manifest, and the `etag`
  and `digest` values of `snapshot.json`.
- In the files above and in the rows of `flag_rows/`: layout that reads the same (spacing, the
  order of JSON members).
- In every file: a line that starts `{"semaphore":`, which `golden drift` does not compare.

The inputs of a row that a recorder reads from the recorded file (flag texts, request states) are cases, not answers: an
edited one is recorded as a new case and fails only if its answer differs.

## Valkey client block

`valkey_client/main.go` walks the fields of `valkey.ClientOption` and records, for each spelling and each shape of value,
what semaphore says of a connection with that `client` block (`bootstrap.Parse`, then `valkeydial.CheckClient`).
`cargo test -p semaffore-config --test connection valkey_client_golden::` replays the rows. Usage, inside a semaphore tree with the
tool copied to `zz_golden/valkey_client`:

    GOWORK=off go run ./zz_golden/valkey_client <commit of the tree> > <semaffore>/crates/semaffore-config/tests/fixtures/golden/valkey_client.jsonl

## Aliases and dates of documents

`aliases/record_test.go` writes what semaphore's `DecodeSetFile` and `bootstrap.Parse` take from each document of
`crates/semaffore-config/tests/fixtures/golden/aliases.jsonl`; `golden.yaml` copies it into semaphore's tree and runs it.

## Schedule stamps

`stamps/record_test.go` writes what semaphore's `FlagSet.Stamp` gives for a flag set dated at each date of
`crates/semaffore-core/tests/fixtures/golden/stamps.jsonl`; `golden.yaml` copies it into semaphore's tree and runs it.

## Shared scenario files

`toolkit golden copy` (`tools/golden/scenarios.yaml`) copies semaphore's scenario files and the OFREP document into
`provider_tests/`, with the public test API key replaced by a placeholder, and writes `SOURCE.json` (the commit and the
SHA-256 of each file). Usage, from the repository root, with a clean checkout of semaphore at the commit to copy from
(`--check` compares the copies and writes nothing):

    toolkit golden copy --config tools/golden/scenarios.yaml --source <semaphore>

`cargo test -p semaffore --test provider_scenarios` checks the hashes: never edit a copy by hand.

The drift script compares the scenarios and their recorded answers with semaphore's at the pin
(`provider_scenarios` in `golden.yaml`). A compared file outside `crates/*/tests` is also named in `files` of `golden.yaml`
and in `manifest.yaml`, else the full drift run fails.
