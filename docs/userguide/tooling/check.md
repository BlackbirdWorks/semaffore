# Check files (`semaffore check`)

Run `semaffore check` before uploading configuration files to S3 or rolling out a new bootstrap file. It reads files with the exact same parsers and validation rules that the relay runs at startup — without dialing S3 or Valkey, without resolving secret references, and without writing anything.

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

## Key names that look like secrets

An unknown or refused key is named in the start log, the refusal and the `check` output. A refused name that looks like a secret (an API key, a password or a URL typed where a name stands) is replaced by its place and length, such as `key 3 of the block (41 characters)`; count the keys of that mapping in the file to find it. Where the place is not known, such as a name written in a flag set file, only the length is shown: `a key (41 characters)`. The same rule holds for a refused flag set name and for a connection a file refers to. A connection with a refused name can still be given its folder: `--connection-folder` takes the name as the bootstrap file writes it. A refused name is shown only if it has at most 32 ASCII letters, digits, `_` or `-`, at least one letter (unless it has at most 4 characters), no run of 16 or more hex digits and no UUID shape; the merge key `<<` and an empty name are shown too.

Names the file accepts are shown whole: the name of a connection or an exporter that matches `^[a-z][a-z0-9-]{0,62}$`, and the name of a flag or a variation. Do not use a secret as a name. An OTLP header name that looks like a secret is shown as `header 2 (41 characters)`, its place in the variable.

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
