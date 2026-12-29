# semaffore

[![codecov](https://codecov.io/gh/BlackbirdWorks/semaffore/graph/badge.svg)](https://codecov.io/gh/BlackbirdWorks/semaffore)
[![CodeFactor](https://www.codefactor.io/repository/github/blackbirdworks/semaffore/badge)](https://www.codefactor.io/repository/github/blackbirdworks/semaffore)

A fast, self-hosted Rust feature flag **relay proxy**: switch features on and off, or roll them out gradually, without
deploying code. It reads YAML flag sets, flags, and segments from S3 or local files, resolves dynamic segments from
Valkey, and serves applications over HTTP using standard [OpenFeature](https://openfeature.dev) SDKs and OFREP
(OpenFeature Remote Evaluation Protocol). It does the S3 and Valkey relay job of
[Semaphore](https://github.com/BlackbirdWorks/semaphore).

**User guide:** [semaffore.blackbirdworks.dev](https://semaffore.blackbirdworks.dev/)

## Default routes

Semaffore serves OFREP and health probes only by default (disabled routes answer
`404`):

| Setting | Default | Routes on the API listener |
| --- | --- | --- |
| Always on | — | OFREP (`POST /ofrep/v1/evaluate/flags` and `/{flag}`), `/health`, `/livez`, `/readyz`, `/startupz` |
| `server.inProcessEvaluation: true` | off | `POST /v1/data/collector`, `GET /v1/flag/change`, `POST /v1/flag/configuration` |
| `server.streams.sse.enabled: true` | off | `GET /stream/v1/sse/flag/change` |
| `server.streams.websocket.enabled: true` | off | `GET /stream/v1/ws/flag/change` |

## SDK status

Applications evaluate flags in any language using standard OpenFeature SDKs and OFREP providers. For a native
control-plane SDK (writing dynamic Valkey segments and reading Valkey usage counts), **the only native SDK today is the
Go SDK in [Semaphore](https://github.com/BlackbirdWorks/semaphore).** **A Rust SDK will be added later.**

## Highlights

- **Flags in YAML**: keep them in S3 or a local directory; changes are picked up without a restart. Semaphore files
  load for supported settings (see
  [Differences from Semaphore](https://semaffore.blackbirdworks.dev/reference/differences-from-semaphore)).
- **Check before you ship**: `semaffore check` finds mistakes in your files without connecting to any store.
- **Audiences**: list user IDs in a file, or keep large and fast-changing lists in Valkey.
- **Separate teams**: each flag set in `flagSets` has its own API keys, or is explicitly public; `flags.apiKeys`
  restricts the bootstrap `flags`, which need no key without it. Secrets come from environment
  variables or files.
- **Keeps going**: an optional disk copy of the flags (`cacheDir`) helps the relay start when the store is down, and a
  Valkey password read from a file can be changed without a restart.
- **Optional extras, off by default**: change streams that tell apps when to refetch, and in-process evaluation, where
  the application decides flags itself.
- **Operations**: health checks, `/info`, usage counts in Valkey, OpenTelemetry traces and metrics.
- **Signed releases**: container image (`ghcr.io/blackbirdworks/semaffore`) and Linux `x86_64` / `arm64` archives with
  cosign signatures, SBOMs, and provenance attestations.

## Quick start

Run Semaffore locally from a directory of YAML files using either the release binary or Docker. See the full walkthrough
in [Quick start](https://semaffore.blackbirdworks.dev/relay-proxy/getting-started) (or
[Quick start with S3](https://semaffore.blackbirdworks.dev/relay-proxy/getting-started-s3)).

Create a temporary directory with a bootstrap file and one flag file:

```shell
mkdir semaffore-quickstart && cd semaffore-quickstart
mkdir -p store/flags

cat > bootstrap.yaml <<'YAML'
version: 2
connections:
  files:
    type: file
    path: ./store
flags:
  sources:
    - {connection: files, prefix: flags/}
flagSets:
  pollInterval: 2s
server:
  listeners:
    - {name: api, address: "127.0.0.1:1031"}
    - {name: ops, role: ops, address: "127.0.0.1:1032"}
YAML

cat > store/flags/checkout.yaml <<'YAML'
new-checkout:
  variations:
    enabled: true
    disabled: false
  defaultRule:
    variation: enabled
YAML
```

With the `semaffore` binary ([Install](https://semaffore.blackbirdworks.dev/relay-proxy/install)):

```shell
semaffore check bootstrap.yaml ./store
SEMAPHORE_CONFIG=bootstrap.yaml semaffore
```

Or with Docker, using a container bootstrap file pointing `connections.files.path` at `/data` and binding both listeners
inside the container:

```shell
cat > bootstrap-docker.yaml <<'YAML'
version: 2
connections:
  files:
    type: file
    path: /data
flags:
  sources:
    - {connection: files, prefix: flags/}
flagSets:
  pollInterval: 2s
server:
  listeners:
    - {name: api, address: ":1031"}
    - {name: ops, role: ops, address: ":1032"}
YAML

docker run --rm -p 127.0.0.1:1031:1031 -p 127.0.0.1:1032:1032 \
  -v "$PWD/bootstrap-docker.yaml:/etc/semaffore/bootstrap.yaml:ro" \
  -v "$PWD/store:/data:ro" \
  -e SEMAPHORE_CONFIG=/etc/semaffore/bootstrap.yaml \
  ghcr.io/blackbirdworks/semaffore:latest
```

The path can be given as a flag instead of the variable, after the image name:

```shell
docker run --rm -p 127.0.0.1:1031:1031 -p 127.0.0.1:1032:1032 \
  -v "$PWD/bootstrap-docker.yaml:/etc/semaffore/bootstrap.yaml:ro" \
  -v "$PWD/store:/data:ro" \
  ghcr.io/blackbirdworks/semaffore:latest --config=/etc/semaffore/bootstrap.yaml
```

The flag needs an image of `v1.0.1` or later. In Compose it is `command: ["--config=/etc/semaffore/bootstrap.yaml"]`.

Evaluate the flag over OFREP:

```shell
curl -s -X POST http://127.0.0.1:1031/ofrep/v1/evaluate/flags/new-checkout \
  -H 'Content-Type: application/json' \
  -d '{"context": {"targetingKey": "user-123"}}'
```

Next steps: [Install](https://semaffore.blackbirdworks.dev/relay-proxy/install),
[S3 + Valkey setup](https://semaffore.blackbirdworks.dev/relay-proxy/s3-and-valkey), and
[OpenFeature OFREP](https://semaffore.blackbirdworks.dev/openfeature/ofrep).

## Documentation

- **User guide** (for operators and application developers): [semaffore.blackbirdworks.dev](https://semaffore.blackbirdworks.dev/),
  built from [docs/userguide/](docs/userguide/) with VitePress (`task docs-dev` / `task docs-build`), including the
  schema-checked [configuration reference](docs/userguide/reference/configuration.md).
- **Architecture and developer docs** (for contributors and maintainers; not published to the user guide site):
  [docs/dev/README.md](docs/dev/README.md) — [architecture.md](docs/dev/architecture.md),
  [development.md](docs/dev/development.md), [releasing.md](docs/dev/releasing.md), [AGENTS.md](AGENTS.md), and
  [fuzz/README.md](fuzz/README.md).

## Development

Development uses [Task](https://taskfile.dev) (see [Taskfile.yml](Taskfile.yml) and
[docs/dev/development.md](docs/dev/development.md)):

```shell
task build          # build the workspace
task test           # unit, golden, corpus, and replay tests
task test-emulator  # S3 emulator and Valkey tests (Docker)
task lint           # clippy with -D warnings
task fmt-check      # rustfmt check
task secrets-check  # gitleaks, go.sum shape check, and rule self-test
task docs-dev       # local VitePress preview (installs deps if missing)
task docs-build     # install deps and build the VitePress site
task ci             # required CI checks (except coverage floor)
```

With a Semaphore checkout, `SEMAPHORE_SRC=/path/to/semaphore task test` also checks Semaphore's in-scope YAML examples.

## License and attribution

Released under the MIT License; see [LICENSE](LICENSE) and [NOTICE](NOTICE).

Semaffore re-implements the behaviour, tests, and fixtures of [Semaphore](https://github.com/BlackbirdWorks/semaphore),
an independent derivative of [GO Feature Flag](https://github.com/thomaspoignant/go-feature-flag) (Copyright (c) 2020
Thomas Poignant, MIT). This is an independent project: it is not affiliated with, sponsored by, or endorsed by the GO
Feature Flag project or its maintainers. Modifications are Copyright (c) 2026 BlackbirdWorks under the same MIT License.
