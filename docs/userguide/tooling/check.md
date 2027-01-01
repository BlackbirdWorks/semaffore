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
warning: flags/search.yaml: unknown key ranking.<name on line 4 column 3> is ignored
```

## Keys and names that are not shown

A key or a name that is unknown or refused is never printed, because an API key or a password can be typed where a name stands. The start log and `semaffore check` show where it is instead, such as `<name on line 4 column 3>`, in a line that also names the file. A key the relay knows at that place, a documented option of the client library and a name the file accepts are shown whole, so do not use a secret as a name. A line number is given only when it is certain. Where it is not, the line shows `<name not shown>` with the file and the key path: a JSON document has no line numbers, and an unknown key of a connection has none when another key of that connection has the same name. Other lines have no line number too: a few start refusals give only the file and the key path (a listener name, a segments file that names a refused connection, a missing `flags.sources`), an OTLP header is reported by the environment variable that holds it, and a `--connection-folder` argument by its position. A connection with a refused name can still be given its folder: `--connection-folder` takes the name as the bootstrap file writes it.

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
