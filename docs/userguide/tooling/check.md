# Check files (`semaffore check`)

`semaffore check` finds mistakes in your bootstrap and flag files before they reach a running relay.

Run it on your machine or in CI before you upload files to S3. It reads them as the relay would at startup, without connecting to S3 or Valkey, without reading secrets and without writing anything.

## Usage

Check only the bootstrap file:

```shell
semaffore check bootstrap.yaml
```

Check the bootstrap file and a local folder laid out like your S3 bucket or `file` connection root:

```shell
semaffore check bootstrap.yaml ./bucket
```

If the bootstrap file declares **multiple** flag connections, pass `--connection-folder NAME=FOLDER` for each one:

```shell
semaffore check bootstrap.yaml \
  --connection-folder control=./bucket-main \
  --connection-folder partner=./bucket-partner
```

Example output:

```text
error: flags/checkout.yaml: line 1: new-cart.defaultRule: missing default rule (named by flagsets/checkout.yaml)
warning: flags/search.yaml: unknown key ranking.<name not shown> is ignored
```

## Keys and names that are not shown

A key or a name that is unknown or refused is never printed, because an API key or a password can be typed where a name stands. In the bootstrap file it is told by its mapping and its place among the others, such as `flagSets: unknown key 1 of 2` or `connections: name 2 of 3`, and a name that no connection declares as `<name not shown>` after the key path. In flag, flag set and segments files an unknown key is told by the path to its mapping, such as `ranking.<name not shown>`. A key the relay knows at that place, a documented option of the client library and a name the file accepts are shown whole, so do not use a secret as a name. An OTLP header is reported by the environment variable that holds it, and a `--connection-folder` argument by its position.

## Exit codes

| Exit code | Meaning |
| --- | --- |
| `0` | No errors found (warnings and `not checked:` lines are allowed). |
| `1` | At least one error was found. |
| `2` | Invalid CLI arguments. |

## What `semaffore check` verifies

Unlike startup (which stops at the first error), `semaffore check` reports every broken rule of a file that reads. A file that does not read is told in one line, with the line and column of its first fault. The folders of a bootstrap file with a refused connection or exporter name, or one that does not read, are not checked.

- Bootstrap YAML syntax and types (the first fault, with line and column), strict keys, `SEMAPHORE_*` overrides, listener/TLS rules, connection settings (including Valkey `client` block rules), ignored keys, and unsupported `OTEL_*` variables.
- Every flag set file (including `apiKeys` vs. `public: true`, duplicate names, conflicting API keys, conflicting public flag keys, and invalid entries).
- Every flag file referenced by sound entries (variations, targeting queries, JsonLogic syntax, rule limits, progressive/scheduled rollouts, and unknown-key typo warnings).
- Every segments file (duplicate segment names within a flag set, rules referencing undefined segments, and segment definitions pointing to connections that cannot serve them — reported as an error with exit code `1`).

A segments file is read into typed fields. One that does not read is reported with its first fault, with line and column (a second bad value is told on the next run). One that reads has every broken rule reported, each with the line of its definition, and an unknown key is told by the path to its mapping, without a line.

- Folders that hold `.json` or `.toml` files: a warning names the first few, because only YAML is read.

Items that require a live store, secret resolution, or a host-only file are listed with a `not checked:` line. `semaffore check` cannot detect bind-address conflicts or unreachable stores.

## Run in CI

Add a step to your flag-config repository workflow before syncing files to S3:

```shell
semaffore check bootstrap.yaml ./bucket
```

Because `semaffore check` never dials stores or resolves secrets, it runs cleanly in unprivileged CI jobs with no cloud credentials.

Next: [Configuration reference](../reference/configuration.md).
