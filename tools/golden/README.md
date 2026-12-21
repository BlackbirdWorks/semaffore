# Golden evaluation generator

Reference only, not built by cargo. `main.go` loads `crates/semaffore-eval/tests/golden/flags.yaml` with semaphore's own
engine (`semaphore.New` with the file retriever, `RawVariation`, the evaluation date in `semaphore.currentDateTime`) and
writes `contexts.jsonl` and `eval.jsonl` next to it. Regenerate (the semaphore tree is only read):

    cd <semaphore> && GOWORK=off go run <semaffore>/tools/golden/main.go <semaffore>/crates/semaffore-eval/tests/golden/flags.yaml <ctx-out>.jsonl > <eval-out>.jsonl

Copy both outputs to `crates/semaffore-eval/tests/golden/`; `cargo test -p semaffore-eval --test golden` asserts that every
field of every line agrees.

## Segment rules

`segments/main.go` evaluates `crates/semaffore-relay/tests/golden_segments/flags.yaml` with semaphore's engine and an
in-memory provider fed from `members.json` (healthy client for `seg-*` flags, a client whose store fails every lookup for
`down-*` flags) and prints one line per flag and context (plus `segmentStatus`). Usage:

    cd <semaphore> && GOWORK=off go run <scratch copy>/main.go <flags.yaml> <members.json> <ctx-out>.jsonl > <eval-out>.jsonl

`rows/main.go` also writes the rules with `segment(`: every term takes one membership (`states`), and `want` is
yes/no/unknown/error. `cargo test -p semaffore-relay --test golden_segments` and `-p semaffore-rules --test go_corpus_rows`.

## Rule text with line breaks

`text/main.go` runs rule texts with line breaks through `evalcore.StrTrim` and the parser and prints the one-line form,
whether the text parses as written, whether its one-line form parses, and the answers for a few contexts. Usage (run it
from a scratch module that replaces the semaphore module with the semaphore tree, which is only read):

    GOWORK=off go run . > <semaffore>/crates/semaffore-rules/tests/rule_text_rows.json

`cargo test -p semaffore-rules --test rule_text` asserts every field.

## Request bodies

`body/main.go` decodes request bodies as the OFREP routes of semaphore do (`jsonkit.Unmarshal` into the request type) and
prints the context each gives, or an error. Run it like `text/main.go`, into
`crates/semaffore-http/tests/request_body_rows.json`; `cargo test -p semaffore-http --test request_body` asserts every row.
