# Bootstrap differential

`main.go` runs semaphore's own bootstrap loader (`bootstrap.Parse` plus the flag source check of `Load`) over a corpus
and writes one JSON line for each document: `accept` or `refuse` and the key paths of the errors. The corpus is
literal documents (`literals.json`, stored as `literals.json.b64`: `[{"name","doc"}]`, taken from every document that semaphore's own bootstrap tests
pass to `Parse`) and one-key mutations of `crates/semaffore-config/tests/fixtures/golden/bootstrap_base.json` (each key
deleted, set to 29 values of other types and sizes, and given an unknown sibling).

The loader package is internal to semaphore, so the program runs in a throw-away copy of semaphore (`git archive`;
the repository itself is not touched). `live/bootstrap_refresh` does all of it, from
`tools/golden/live` (the second argument is the path of this repository):

    GOWORK=off go run ./bootstrap_refresh <semaphore> ../../..

It adds a hook to the copy's `Parse` that records every document the bootstrap tests pass to it, writes them sorted
and numbered to `literals.json`, and runs `main.go` over the literals and the mutations to write `bootstrap_rows.jsonl`.
Both are stored as base64 (`literals.json.b64`, `bootstrap_rows.jsonl.b64`; `base64 -d` shows one): their documents
hold fake credentials, and a push scanner reads text and does not decode. `bootstrap_golden` pins the SHA-256 of both
decoded files; `bootstrap_refresh` prints the new values.
The loader runs with the options of the relay (`AllowInlineSecrets` is off: the relay never sets it).
The rows include the documents that use a feature semaffore leaves out by design: the keys of such a feature are
ignored, and the test skips the rows that `semaffore-config` refuses as "not supported". After a refresh, list the rows that disagree in `bootstrap_gaps.txt`
(one row name per line).
The test
`cargo test -p semaffore-config --test bootstrap bootstrap_golden::` needs no Go: it reads the rows and requires every row to agree
with semaphore, except the rows of `bootstrap_gaps.txt` (rules not ported yet); a row that starts to agree must be
removed from that list.

The test `cargo test -p semaffore-config --test bootstrap bootstrap_coverage::` (`task bootstrap-coverage`) holds the keys of
`semaffore_config::schema::BOOTSTRAP` against the ones the base document (and `extra_rows.json`, mutations that need a
place the base cannot hold, such as a second form of a secret) writes: a mutation only reaches a key that is written, so
a missing key is a rule nobody tests. The keys that are not written yet are listed by name in the test.

`bootstrap_gaps.txt` holds the documents that semaphore refuses for a value inside a block this relay ignores
(`server.streams`, `server.inProcessEvaluation`, `spanAttributes` and the like, which are not checked here); every
other row agrees on accept or refuse. A bad `client.retryMode` is refused where
semaphore refuses it, when the S3 client is built (the file loads, the start fails; a row in `refused_config.rs`).

Both sides refusing is also compared by key path: the paths Go names (`paths`) against the paths of the `ConfigError`
(a YAML reading error names none and is skipped). The keys of a connection of a type with no adapter are not checked, so many documents about them differ here. A row where they differ is listed in `bootstrap_path_gaps.txt`
(mostly semaffore naming a parent, such as `connections.c` for `connections.c.addresses`, or `flagSets` where
semaphore names the first broken key); a listed row that starts to agree fails the test.
