# Provider suites

Run them from the root of this repository with `task provider-tests` (or `provider_tests/run.sh`): it builds the relay,
`RELAY_BIN` names another binary. The files under `ofrep-scenarios/` are copies of semaphore's (see `copy.sh`): what
their README says about building and running is about that repository.

| Suite | Client | What it runs |
|---|---|---|
| `go/` | Go OFREP provider | the scenarios, single |
| `ofrep-js-web/` | OFREP web provider (Node) | the scenarios in bulk, the sequences, context change |
| `ofrep-js-server/` | OFREP server provider (Node) | the scenarios, single |
| `ofrep-python/` | Python OFREP provider | the scenarios, single |

The suites are ports of semaphore's. `js/harness.js` and `ofrep-python/harness.py` start this relay; the lock files and
`requirements.txt` pin every download. This relay serves no flag change stream, so the web suite does not run the
sequences named in its `NOT_SERVED` list (`provider_scenarios.rs` sends their requests without the stream).
