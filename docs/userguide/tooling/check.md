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
warning: flags/search.yaml: unknown key ranking.defaultRul is ignored
```

## Exit codes

| Exit code | Meaning |
| --- | --- |
| `0` | No errors found (warnings and `not checked:` lines are allowed). |
| `1` | At least one error was found. |
| `2` | Invalid CLI arguments. |

## What `semaffore check` verifies

Unlike startup (which stops at the first error in a file), `semaffore check` keeps reading so you see multiple problems in one run:

- Bootstrap YAML syntax, strict keys, `SEMAPHORE_*` overrides, listener/TLS rules, connection settings (including Valkey `client` block rules), ignored keys, and unsupported `OTEL_*` variables.
- Every flag set file (including `apiKeys` vs. `public: true`, duplicate names, conflicting API keys, conflicting public flag keys, and invalid entries).
- Every flag file referenced by sound entries (variations, targeting queries, JsonLogic syntax, rule limits, progressive/scheduled rollouts, and unknown-key typo warnings).
- Every segments file (duplicate segment names within a flag set, rules referencing undefined segments, and segment definitions pointing to connections that cannot serve them — reported as an error with exit code `1`).

Items that require a live store, secret resolution, or a host-only file are listed with a `not checked:` line. `semaffore check` cannot detect bind-address conflicts or unreachable stores.

## Run in CI

Add a step to your flag-config repository workflow before syncing files to S3:

```shell
semaffore check bootstrap.yaml ./bucket
```

Because `semaffore check` never dials stores or resolves secrets, it runs cleanly in unprivileged CI jobs with no cloud credentials.

Next: [Configuration reference](../reference/configuration.md).
