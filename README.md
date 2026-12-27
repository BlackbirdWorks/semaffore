# semaffore

[![codecov](https://codecov.io/gh/BlackbirdWorks/semaffore/graph/badge.svg)](https://codecov.io/gh/BlackbirdWorks/semaffore)
[![CodeFactor](https://www.codefactor.io/repository/github/blackbirdworks/semaffore/badge)](https://www.codefactor.io/repository/github/blackbirdworks/semaffore)

A fast, self-hosted Rust feature flag **relay proxy** targeting parity with
[Semaphore](https://github.com/BlackbirdWorks/semaphore) (`v1.16.0` baseline). It reads YAML flag sets, flags, and
segments from S3 or local files, resolves dynamic segments from Valkey, and serves applications over HTTP using standard
[OpenFeature](https://openfeature.dev) SDKs and OFREP (OpenFeature Remote Evaluation Protocol).

**User guide:** [semaffore.blackbirdworks.dev](https://semaffore.blackbirdworks.dev/)

## Default routes

On `main` and releases after `v0.3.0`, Semaffore serves OFREP and health probes only by default (disabled routes answer
`404`):

| Setting | Default | Routes on the API listener |
| --- | --- | --- |
| Always on | — | OFREP (`POST /ofrep/v1/evaluate/flags` and `/{flag}`), `/health`, `/livez`, `/readyz`, `/startupz` |
| `server.inProcessEvaluation: true` | off | `POST /v1/data/collector`, `GET /v1/flag/change`, `POST /v1/flag/configuration` |
| `server.streams.sse.enabled: true` | off | `GET /stream/v1/sse/flag/change` |
| `server.streams.websocket.enabled: true` | off | `GET /stream/v1/ws/flag/change` |

**Running `v0.3.0` (current `:latest` image until the next release):** SSE and WebSocket change streams are **on by
default** (disable them with `server.streams.sse: false` and `server.streams.websocket: false`), `POST /v1/data/collector`
and `GET /v1/flag/change` are **always served** (not gated by `server.inProcessEvaluation`, so public flag sets or a
keyless `flags:` block accept unauthenticated `POST /v1/data/collector` requests), and only
`POST /v1/flag/configuration` is off unless `server.inProcessEvaluation: true`.

## SDK status

Applications evaluate flags in any language using standard OpenFeature SDKs and OFREP providers. For a native
control-plane SDK (writing dynamic Valkey segments and reading Valkey usage counts), **the only native SDK today is the
Go SDK in [Semaphore](https://github.com/BlackbirdWorks/semaphore).** **A Rust SDK will be added later.**

## Highlights

- **YAML configuration**: reads Semaphore bootstrap files, flag set files, flag files, and segments documents for
  supported settings (see schema differences such as `breaker` and stream objects in
  [Differences from Semaphore](https://semaffore.blackbirdworks.dev/reference/differences-from-semaphore)), with offline
  validation via `semaffore check`.
- **S3 and local file flag sources**: polling, `SIGHUP` hot reload for sources and keys, `cacheDir` startup resilience,
  and client-triggered config sync.
- **Static, YAML, and Valkey dynamic segments**: lookup mode (circuit breaker, optional concurrency cap, sharded LRU
  cache) and snapshot mode, shared across flag sets referencing the same definition file.
- **Zero-downtime Valkey password rotation (`main` / after `v0.3.0`)**: `password: {fromFile: /path}` re-reads the file
  whenever a new client is built, without a restart or `SIGHUP` (on `v0.3.0`, restart after changing the password).
- **Opt-in streams and in-process evaluation (`main` / after `v0.3.0`)**: SSE/WebSocket change streams, in-process rule
  delivery, and data collector ingestion stay off (`404`) unless enabled.
- **Multi-tenant isolation**: explicit `apiKeys` or `public: true` per flag set file, separate API and ops listeners,
  and secret references (`fromEnv`, `fromEnvB64`, `fromFile`).
- **Observability and signed releases**: Valkey usage export, OpenTelemetry OTLP traces and metrics, Kubernetes probes,
  `/info`, and signed distroless container images (`ghcr.io/blackbirdworks/semaffore`) and Linux `x86_64` / `arm64`
  archives with cosign signatures, SPDX SBOMs, and provenance attestations.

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
