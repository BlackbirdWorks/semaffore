# Provider suites

Run them from the root of this repository with `task provider-tests` (or `provider_tests/run.sh`): it builds the relay,
`RELAY_BIN` names another binary. The files under `ofrep-scenarios/` are copies of semaphore's (see `copy.sh`): what
their README says about building and running is about that repository.

| Suite | Client | What it runs |
|---|---|---|
| `go/` | Go OFREP provider | the scenarios, single |
| `go/` | GO Feature Flag provider for Go, in process and remote | `flags.yaml`: types, errors, API keys, semver rules |
| `ofrep-js-web/` | OFREP web provider (Node) | the scenarios in bulk, the sequences, context change |
| `ofrep-js-server/` | OFREP server provider (Node) | the scenarios, single |
| `ofrep-python/` | Python OFREP provider | the scenarios, single |
| `js-provider/` | GO Feature Flag provider for JavaScript, in process and remote | `flags.yaml`: types, errors, API keys |
| `ofrep-java-tests/` | Java OFREP provider (Java 17 or newer, Maven 3.9) | the scenarios, single |
| `ofrep-java-tests/` | GO Feature Flag provider for Java, in process and remote | `flags.yaml`: types, errors, API keys |
| `ofrep-dotnet-tests/` | .NET OFREP provider (.NET 9) | the scenarios, single |
| `dotnet-integration-tests/` | GO Feature Flag provider for .NET (remote only) | `flags.yaml`: types, errors, targeting |
| `dotnet-inprocess-tests/` | the .NET provider of GO Feature Flag that evaluates in process | `flags.yaml`: each flag as each type, in process and remote |

The suites are ports of semaphore's. `js/harness.js`, `ofrep-python/harness.py` and the `Relay` classes start this relay;
the lock files, `requirements.txt` and the versions of `pom.xml` pin the downloads. The web suite has one test of its own for `eventStreams`: a provider that
does not poll takes a published change from the stream. The sequences named in its `NOT_SERVED` list have `connect` and
`event` steps that its runner does not have (`provider_scenarios.rs` sends their requests without the stream).

## In process and remote

The suites of the GO Feature Flag providers ask the same flags in both modes. The two modes do not answer all of them
alike. Every difference is listed in its suite, a difference that is not listed fails the suite, and each was seen
against the Go relay of semaphore too (run a suite with `RELAY_BIN` naming a built Go relay to see it):

| Provider | What differs in process | Where it is listed |
|---|---|---|
| Go, JavaScript, Java, .NET | no `gofeatureflag_cacheable` metadata; the provider words its errors itself | the suite |
| Go | `boolean_semver_targeting_match` (`version ge 10.0.0-10`): the provider's rule evaluator matches no version, so the default rule answers (`DEFAULT`, false) | `go/inprocess_test.go` |
| Go, JavaScript, Java | a key that the relay refuses fails the start of the provider, which reads the flags then | `go/inprocess_test.go`, `js-provider/provider.test.js` |
| Java | a disabled flag is `DISABLED` in process and `FLAG_NOT_FOUND` in remote mode; an integer flag asked as a double is answered in process | `EvaluationModesTest.java` |
| .NET | answers of another type and disabled flags | `dotnet-inprocess-tests/differences.txt` |
