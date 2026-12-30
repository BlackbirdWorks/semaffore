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

## Behind a proxy or a private mirror

`run.sh` hands the settings of your environment to every tool it starts. With none of them set, nothing changes. It
prints the names it uses, never a value. `provider_tests/run.sh --print-plan` shows what each tool would be handed and
runs nothing (`task provider-tests-plan` checks that plan).

The scripts run on bash 3.2 (the one of macOS) and newer.

All suites:

- `HTTP_PROXY`, `HTTPS_PROXY`, `NO_PROXY`, or the lower-case forms. With a proxy set, `localhost`, `127.0.0.1` and
  `::1` are added to `NO_PROXY`, so that the suites reach their own relays directly.
- `EXTRA_CA_BUNDLE`, or `SSL_CERT_FILE`: one PEM file with your CA. It is trusted by Go and .NET (`SSL_CERT_FILE`),
  Node (`NODE_EXTRA_CA_CERTS`), pip and Python (`PIP_CERT`, `REQUESTS_CA_BUNDLE`) and Maven (a temporary copy of the
  Java trust store). Some of these replace the system certificates, so put every CA that is needed into the file. A
  variable of one tool that you set yourself stays as it is.
- On macOS, Go (1.27) reads `SSL_CERT_FILE` in place of the system keychain, so the file must hold every CA here
  too. .NET uses the keychain: add the CA to it for the .NET suites.

```sh
export HTTPS_PROXY=http://proxy.example:3128
export EXTRA_CA_BUNDLE=/path/to/ca.pem
```

Go (`GOPROXY`, `GONOSUMDB`, `GONOSUMCHECK`, `GOPRIVATE`, `GOFLAGS`):

```sh
GOPROXY=https://mirror.example/go provider_tests/run.sh
```

JavaScript (`NPM_CONFIG_REGISTRY`, or a file in `NPM_CONFIG_USERCONFIG`):

```sh
NPM_CONFIG_REGISTRY=https://mirror.example/npm/ provider_tests/run.sh
```

Python (`PIP_INDEX_URL`, `PIP_EXTRA_INDEX_URL`, `PIP_TRUSTED_HOST`):

```sh
PIP_INDEX_URL=https://mirror.example/pypi/simple provider_tests/run.sh
```

Java (`MAVEN_SETTINGS`, passed as `-s` in place of `maven-settings.xml`):

```sh
MAVEN_SETTINGS=/path/to/settings.xml provider_tests/run.sh
```

Without `MAVEN_SETTINGS`, a proxy of the environment is written into a temporary copy of `maven-settings.xml`,
removed at the end. That copy holds the port as a number (Maven takes no variable there) and names environment
variables for the host, the user and the password, so no credential is written to disk. Maven speaks plain HTTP to a
proxy: an `https://` proxy URL stops the run before Maven. A URL without a port means 80. A domain of `NO_PROXY` also
covers the hosts below it. In a user or password, `@`, `:`, `/` and `%` are written percent-encoded, and an IPv6
host stands in brackets; a URL that cannot be read stops the run before Maven. With your own file, put the proxy into
that file.

.NET (`NUGET_CONFIG`, passed as `--configfile`):

```sh
NUGET_CONFIG=/path/to/nuget.config provider_tests/run.sh
```

Cargo, which builds the relay, takes `CARGO_HTTP_PROXY` and `CARGO_HTTP_CAINFO`; a registry replacement belongs into
your own cargo configuration.

The suites start no container. The emulator and differential tests (`task test-emulator`, `task coverage`) do:
`IMAGE_REGISTRY` is put in front of the full name of each image (`mirror.example/proxy/ghcr.io/...`); unset, the names
are as written.

```sh
IMAGE_REGISTRY=mirror.example/proxy task test-emulator
```
