# Provider suites

Run them from the root of this repository with `task provider-tests` (or `provider_tests/run.sh`): it builds the relay
(`RELAY_BIN` names another binary), starts it and runs the test images of
[ofrep-providers](https://github.com/BlackbirdWorks/ofrep-providers) against it. It needs Docker, and Node.js for the
web provider tests. The files under `ofrep-scenarios/` are copies of semaphore's (see `copy.sh`): what their README says
about building and running is about that repository.

The images run with `--network host`, so that they reach the relay on `127.0.0.1` (Docker Desktop needs host networking
switched on). One relay serves three flag sets, each under its own key: the scenario flags, `flags.yaml`, and
`segments/`. The scenarios are mounted read-only. The result files go to `target/provider-results/<image>/`
(`PROVIDER_RESULTS_DIR` names another folder). Every suite runs even after one failed, and the run then exits non-zero.

| Image | Client | What it runs |
|---|---|---|
| `go` | Go OFREP provider; GO Feature Flag provider for Go, in process and remote | the scenarios, single; `flags.yaml`: types, errors, API keys, semver rules; a segment rule |
| `js-server` | OFREP server provider (Node) | the scenarios, single |
| `js-web` | OFREP web provider (Node) | the scenarios in bulk |
| `js-goff` | GO Feature Flag provider for JavaScript, in process and remote | `flags.yaml`: types, errors, API keys |
| `python` | Python OFREP provider | the scenarios, single |
| `java` | Java OFREP provider; GO Feature Flag provider for Java, in process and remote | the scenarios, single; `flags.yaml`: types, errors, API keys |
| `dotnet` | .NET OFREP provider | the scenarios, single |
| `dotnet-goff` | GO Feature Flag provider for .NET (remote only) | `flags.yaml`: types, errors, targeting |
| `dotnet-inprocess` | the .NET provider of GO Feature Flag that evaluates in process | `flags.yaml`: each flag as each type, in process and remote |

One suite is code here, because it starts, stops and publishes to relays of its own, which an image cannot do with a
running relay: `ofrep-js-web/` (OFREP web provider) runs the sequences of `sequences.json`, the context change tests and
one test of its own for `eventStreams`: a provider that does not poll takes a published change from the stream. The
sequences named in its `NOT_SERVED` list have `connect` and `event` steps that its runner does not have
(`provider_scenarios.rs` sends their requests without the stream). `js/harness.js` starts its relays.

## Image versions

`compose.yaml` pins each image by tag and by the digest of its multi-platform index; `run.sh` reads the `image:` lines.
Dependabot (`docker-compose`, `.github/dependabot.yml`) moves the pins in its weekly pull request. The tag is `main`
until ofrep-providers has releases.

## In process and remote

The suites of the GO Feature Flag providers ask the same flags in both modes. The two modes do not answer all of them
alike. Every difference is listed in its suite, a difference that is not listed fails the suite, and each was seen
against the Go relay of semaphore too. The files named are those of ofrep-providers:

| Provider | What differs in process | Where it is listed |
|---|---|---|
| Go, JavaScript, Java, .NET | no `gofeatureflag_cacheable` metadata; the provider words its errors itself | the suite |
| Go | `boolean_semver_targeting_match` (`version ge 10.0.0-10`): the provider's rule evaluator matches no version, so the default rule answers (`DEFAULT`, false) | `go/inprocess_test.go` |
| Go, JavaScript, Java | a key that the relay refuses fails the start of the provider, which reads the flags then | `go/inprocess_test.go`, `js-goff/provider.test.js` |
| Java | a disabled flag is `DISABLED` in process and `FLAG_NOT_FOUND` in remote mode; an integer flag asked as a double is answered in process | `EvaluationModesTest.java` |
| .NET | answers of another type and disabled flags | `dotnet-inprocess/differences.txt` |

## Behind a proxy or a private mirror

`run.sh` prints the names of the settings it uses, never a value. With none of them set, nothing changes.
`provider_tests/run.sh --print-plan` shows each command with the settings it would be handed and runs nothing
(`task provider-tests-plan` checks that plan). The script runs on bash 3.2 (the one of macOS) and newer.

The images hold every dependency, so they need no package registry. Behind a registry mirror, name its host (and path)
in place of `ghcr.io`; the digests stay the same:

```sh
PROVIDER_IMAGE_REGISTRY=mirror.example/ghcr provider_tests/run.sh
```

Docker pulls the images, so a proxy or CA for the pull is a setting of the Docker daemon. The images are handed no proxy
and no CA: the relay they test is on this machine, over plain HTTP.

The web provider tests install their packages with npm, and cargo builds the relay:

- `HTTP_PROXY`, `HTTPS_PROXY`, `NO_PROXY`, or the lower-case forms. With a proxy set, `localhost`, `127.0.0.1` and
  `::1` are added to `NO_PROXY`, so that the tests reach their own relays directly.
- `EXTRA_CA_BUNDLE`, or `SSL_CERT_FILE`: one PEM file with your CA, trusted by cargo (`SSL_CERT_FILE`) and Node
  (`NODE_EXTRA_CA_CERTS`). `SSL_CERT_FILE` replaces the system certificates, so put every CA that is needed into the
  file. A variable of one tool that you set yourself stays as it is.
- `NPM_CONFIG_REGISTRY`, or a file in `NPM_CONFIG_USERCONFIG`.
- Cargo takes `CARGO_HTTP_PROXY` and `CARGO_HTTP_CAINFO`; a registry replacement belongs into your own cargo
  configuration.

```sh
export HTTPS_PROXY=http://proxy.example:3128
export EXTRA_CA_BUNDLE=/path/to/ca.pem
NPM_CONFIG_REGISTRY=https://mirror.example/npm/ provider_tests/run.sh
```

The emulator and differential tests (`task test-emulator`, `task coverage`) start containers too: `IMAGE_REGISTRY` is put
in front of the full name of each of their images (`mirror.example/proxy/ghcr.io/...`); unset, the names are as written.

```sh
IMAGE_REGISTRY=mirror.example/proxy task test-emulator
```
