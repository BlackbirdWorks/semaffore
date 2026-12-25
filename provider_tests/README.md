# Provider suites

Run them from the root of this repository with `task provider-tests` (or `provider_tests/run.sh`): it builds the relay,
`RELAY_BIN` names another binary. The files under `ofrep-scenarios/` are copies of semaphore's (see `copy.sh`): what
their README says about building and running is about that repository.

| Suite | Client | What it runs |
|---|---|---|
| `go/` | Go OFREP provider | the scenarios, single |
| `go/` | GO Feature Flag provider for Go, remote mode | `flags.yaml`: types, errors, API keys, semver rules |
| `ofrep-js-web/` | OFREP web provider (Node) | the scenarios in bulk, the sequences, context change |
| `ofrep-js-server/` | OFREP server provider (Node) | the scenarios, single |
| `ofrep-python/` | Python OFREP provider | the scenarios, single |
| `ofrep-java-tests/` | Java OFREP provider (Java 17 or newer, Maven 3.9) | the scenarios, single |
| `ofrep-dotnet-tests/` | .NET OFREP provider (.NET 9) | the scenarios, single |
| `dotnet-integration-tests/` | GO Feature Flag provider for .NET | `flags.yaml`: types, errors, targeting |

The suites are ports of semaphore's. `js/harness.js`, `ofrep-python/harness.py` and the `Relay` classes start this relay;
the lock files, `requirements.txt` and the versions of `pom.xml` pin the downloads. The web suite has one test of its own for `eventStreams`: a provider that
does not poll takes a published change from the stream. The sequences named in its `NOT_SERVED` list have `connect` and
`event` steps that its runner does not have (`provider_scenarios.rs` sends their requests without the stream).
