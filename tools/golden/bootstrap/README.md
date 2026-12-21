# Bootstrap differential

`main.go` runs semaphore's own bootstrap loader (`bootstrap.Parse` plus the flag source check of `Load`) over a corpus
and writes one JSON line for each document: `accept` or `refuse` and the key paths of the errors. The corpus is
literal documents (`literals.json`: `[{"name","doc"}]`, taken from every document that semaphore's own bootstrap tests
pass to `Parse`) and one-key mutations of `crates/semaffore-config/tests/golden/bootstrap_base.json` (each key
deleted, set to 29 values of other types and sizes, and given an unknown sibling).

The loader package is internal to semaphore, so the program is copied into a throw-away checkout of semaphore and run
there:

    mkdir <semaphore>/internal/relay/bootstrap/diffgen && cp main.go <semaphore>/internal/relay/bootstrap/diffgen/
    cd <semaphore> && GOWORK=off go run ./internal/relay/bootstrap/diffgen \
        <semaffore>/crates/semaffore-config/tests/golden/bootstrap_base.json literals.json extra.json > rows.jsonl

`extra.json` is a list of more mutation rows (`{"name","op":"set|delete|add","path":[...],"value":...}`).
Copy the rows that `semaffore-config` does not refuse as "not supported" to `bootstrap_rows.jsonl`. The test
`cargo test -p semaffore-config --test bootstrap_golden` needs no Go: it reads the rows and requires every row to agree
with semaphore, except the rows of `bootstrap_gaps.txt` (rules not ported yet); a row that starts to agree must be
removed from that list.
